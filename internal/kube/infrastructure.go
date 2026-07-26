package kube

import (
	"context"
	"fmt"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EnsureNFSResources creates or validates one namespace's stable NFS PV/PVC
// pair, including the legacy stale claimRef recovery needed after PVC deletion.
func (c *Client) EnsureNFSResources(ctx context.Context, expectedPV *corev1.PersistentVolume, expectedPVC *corev1.PersistentVolumeClaim) error {
	if expectedPV == nil || expectedPVC == nil {
		return fmt.Errorf("NFS PV and PVC are required")
	}
	volumes := c.typed.CoreV1().PersistentVolumes()
	existingPV, err := volumes.Get(ctx, expectedPV.Name, metav1.GetOptions{})
	if err == nil && existingPV.DeletionTimestamp != nil {
		if err := poll(ctx, time.Second, func() (bool, error) {
			_, getErr := volumes.Get(ctx, expectedPV.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(getErr) {
				return true, nil
			}
			return false, getErr
		}); err != nil {
			return fmt.Errorf("wait for terminating NFS PV %s: %w", expectedPV.Name, err)
		}
		existingPV = nil
		err = apierrors.NewNotFound(corev1.Resource("persistentvolumes"), expectedPV.Name)
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("get NFS PV %s: %w", expectedPV.Name, err)
	}
	if apierrors.IsNotFound(err) {
		created, createErr := volumes.Create(ctx, expectedPV, metav1.CreateOptions{})
		if createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return fmt.Errorf("create NFS PV %s: %w", expectedPV.Name, createErr)
		}
		if apierrors.IsAlreadyExists(createErr) {
			created, err = volumes.Get(ctx, expectedPV.Name, metav1.GetOptions{})
			if err != nil {
				return fmt.Errorf("get concurrently created NFS PV %s: %w", expectedPV.Name, err)
			}
			if err := validateExpectedMetadata(created, expectedPV); err != nil {
				return fmt.Errorf("validate concurrently created NFS PV %s: %w", expectedPV.Name, err)
			}
			if !compatiblePVSpec(expectedPV.Spec, created.Spec) {
				return fmt.Errorf("concurrently created NFS PV %s has incompatible spec", expectedPV.Name)
			}
		}
		if created == nil {
			return fmt.Errorf("create NFS PV %s returned no object", expectedPV.Name)
		}
		existingPV = created
	} else {
		if err := validateExpectedMetadata(existingPV, expectedPV); err != nil {
			return fmt.Errorf("validate existing NFS PV %s: %w", expectedPV.Name, err)
		}
		if !compatiblePVSpec(expectedPV.Spec, existingPV.Spec) {
			return fmt.Errorf("existing NFS PV %s has incompatible spec", expectedPV.Name)
		}
	}

	claims := c.typed.CoreV1().PersistentVolumeClaims(expectedPVC.Namespace)
	if existingPV.Spec.ClaimRef != nil && existingPV.Spec.ClaimRef.UID != "" {
		existingPVC, pvcErr := claims.Get(ctx, expectedPVC.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(pvcErr) || (pvcErr == nil && existingPVC.UID != existingPV.Spec.ClaimRef.UID) {
			copy := existingPV.DeepCopy()
			copy.Spec.ClaimRef.UID = ""
			copy.Spec.ClaimRef.ResourceVersion = ""
			if _, updateErr := volumes.Update(ctx, copy, metav1.UpdateOptions{}); updateErr != nil {
				return fmt.Errorf("reset stale claimRef on managed NFS PV %s: %w", expectedPV.Name, updateErr)
			}
		} else if pvcErr != nil {
			return fmt.Errorf("get NFS PVC %s/%s for claim validation: %w", expectedPVC.Namespace, expectedPVC.Name, pvcErr)
		}
	}

	existingPVC, err := claims.Get(ctx, expectedPVC.Name, metav1.GetOptions{})
	if err == nil && existingPVC.DeletionTimestamp != nil {
		if err := poll(ctx, time.Second, func() (bool, error) {
			_, getErr := claims.Get(ctx, expectedPVC.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(getErr) {
				return true, nil
			}
			return false, getErr
		}); err != nil {
			return fmt.Errorf("wait for terminating NFS PVC %s/%s: %w", expectedPVC.Namespace, expectedPVC.Name, err)
		}
		err = apierrors.NewNotFound(corev1.Resource("persistentvolumeclaims"), expectedPVC.Name)
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("get NFS PVC %s/%s: %w", expectedPVC.Namespace, expectedPVC.Name, err)
	}
	if err := c.CreateOrValidatePVC(ctx, expectedPVC); err != nil {
		return fmt.Errorf("ensure NFS PVC %s/%s: %w", expectedPVC.Namespace, expectedPVC.Name, err)
	}
	return c.WaitForPVCBound(ctx, expectedPVC.Namespace, expectedPVC.Name, 5*time.Second)
}

func compatiblePVSpec(expected, actual corev1.PersistentVolumeSpec) bool {
	expectedCopy := expected.DeepCopy()
	actualCopy := actual.DeepCopy()
	if expectedCopy.ClaimRef != nil {
		expectedCopy.ClaimRef.UID = ""
		expectedCopy.ClaimRef.ResourceVersion = ""
	}
	if actualCopy.ClaimRef != nil {
		actualCopy.ClaimRef.UID = ""
		actualCopy.ClaimRef.ResourceVersion = ""
	}
	return apiequality.Semantic.DeepDerivative(*expectedCopy, *actualCopy)
}

// CleanupNFSResources fails closed when pod discovery or ownership validation
// fails. It returns the active pod name when the resources must be preserved.
func (c *Client) CleanupNFSResources(ctx context.Context, namespace, pvName, pvcName string) (string, error) {
	pods, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", fmt.Errorf("list pods before NFS cleanup in namespace %s: %w", namespace, err)
	}
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp == nil && podMountsPVC(&pod, pvcName) {
			return pod.Name, nil
		}
	}
	ownership := ManagedOwnership(pipeline.StageNFS)
	if err := c.DeletePVC(ctx, namespace, pvcName, ownership, true); err != nil {
		return "", err
	}
	if err := c.DeletePV(ctx, pvName, ownership, true); err != nil {
		return "", err
	}
	return "", nil
}

func podMountsPVC(pod *corev1.Pod, pvcName string) bool {
	for _, volume := range pod.Spec.Volumes {
		if volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ClaimName == pvcName {
			return true
		}
	}
	return false
}
