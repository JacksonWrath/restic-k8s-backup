package kube

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	NFSClaimName        = "backup-nfs-pvc"
	nfsPVNamePrefix     = "backup-nfs-pv-"
	nfsStorageClassName = "manual"
	nfsCapacity         = "100Ti"
)

type NFSInfrastructureSpec struct {
	Namespace string
	Server    string
	Share     string
	CSIDriver string
}

func NFSPVName(namespace string) string {
	return nfsPVNamePrefix + namespace
}

// BuildNFSResources renders the stable, statically bound NFS infrastructure
// for one target namespace. HostPath remains supported for the minikube smoke
// environment; normal deployments use the configured NFS CSI driver.
func BuildNFSResources(spec NFSInfrastructureSpec) (*corev1.PersistentVolume, *corev1.PersistentVolumeClaim, error) {
	if spec.Namespace == "" {
		return nil, nil, fmt.Errorf("NFS namespace is required")
	}
	if spec.Share == "" {
		return nil, nil, fmt.Errorf("NFS share path is required")
	}
	if spec.CSIDriver == "" {
		return nil, nil, fmt.Errorf("NFS CSI driver is required")
	}

	pvName := NFSPVName(spec.Namespace)
	labels := map[string]string{
		LabelManagedBy:      ManagedByValue,
		LabelOrchestratedBy: SafeLabelValue("restic-backup-orchestrator"),
		LabelStage:          string(pipeline.StageNFS),
		LabelNFSPVName:      SafeLabelValue(pvName),
		LabelNFSPVCName:     SafeLabelValue(NFSClaimName),
	}

	var source corev1.PersistentVolumeSource
	if strings.EqualFold(spec.CSIDriver, "hostPath") {
		dirOrCreate := corev1.HostPathDirectoryOrCreate
		source.HostPath = &corev1.HostPathVolumeSource{Path: spec.Share, Type: &dirOrCreate}
	} else {
		if spec.Server == "" {
			return nil, nil, fmt.Errorf("NFS server is required for CSI driver %q", spec.CSIDriver)
		}
		source.CSI = &corev1.CSIPersistentVolumeSource{
			Driver:       spec.CSIDriver,
			VolumeHandle: pvName,
			VolumeAttributes: map[string]string{
				"server": spec.Server,
				"share":  spec.Share,
			},
		}
	}

	volumeMode := corev1.PersistentVolumeFilesystem
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName, Labels: copyStringMap(labels)},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse(nfsCapacity)},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              nfsStorageClassName,
			VolumeMode:                    &volumeMode,
			ClaimRef: &corev1.ObjectReference{
				Namespace: spec.Namespace,
				Name:      NFSClaimName,
			},
			PersistentVolumeSource: source,
		},
	}

	storageClass := nfsStorageClassName
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: NFSClaimName, Namespace: spec.Namespace, Labels: copyStringMap(labels)},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse(nfsCapacity)}},
			StorageClassName: &storageClass,
			VolumeName:       pvName,
			VolumeMode:       &volumeMode,
		},
		// The API server owns status. This initial value is ignored by a real
		// create and lets the client-go fake model immediate static binding.
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	return pv, pvc, nil
}

// EnsureNFSResources creates or validates one namespace's stable NFS PV/PVC
// pair. Both name-collision checks complete before anything is created or a
// stale, proven-managed claimRef is repaired.
func (c *Client) EnsureNFSResources(ctx context.Context, expectedPV *corev1.PersistentVolume, expectedPVC *corev1.PersistentVolumeClaim) error {
	if expectedPV == nil || expectedPVC == nil {
		return fmt.Errorf("NFS PV and PVC are required")
	}
	if err := validateExpectedNFSPair(expectedPV, expectedPVC); err != nil {
		return err
	}

	volumes := c.typed.CoreV1().PersistentVolumes()
	claims := c.typed.CoreV1().PersistentVolumeClaims(expectedPVC.Namespace)

	existingPV, err := waitForNFSObject(ctx, expectedPV.Name, volumes.Get)
	if err != nil {
		return fmt.Errorf("inspect NFS PV %s: %w", expectedPV.Name, err)
	}
	existingPVC, err := waitForNFSObject(ctx, expectedPVC.Name, claims.Get)
	if err != nil {
		return fmt.Errorf("inspect NFS PVC %s/%s: %w", expectedPVC.Namespace, expectedPVC.Name, err)
	}

	// This is deliberately a read-only preflight across the pair. An
	// incompatible PVC must not cause a valid PV claimRef to be rewritten, and
	// an incompatible PV must not leave behind a newly created PVC.
	if existingPV != nil {
		if err := validateExistingNFSPV(existingPV, expectedPV); err != nil {
			return err
		}
	}
	if existingPVC != nil {
		if err := validateExistingNFSPVC(existingPVC, expectedPVC); err != nil {
			return err
		}
	}
	if err := validateNFSPairLabelGeneration(existingPV, existingPVC); err != nil {
		return err
	}

	if existingPV == nil {
		existingPV, err = volumes.Create(ctx, expectedPV, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create NFS PV %s: %w", expectedPV.Name, err)
		}
		if apierrors.IsAlreadyExists(err) {
			existingPV, err = volumes.Get(ctx, expectedPV.Name, metav1.GetOptions{})
			if err != nil {
				return fmt.Errorf("get concurrently created NFS PV %s: %w", expectedPV.Name, err)
			}
			if err := validateExistingNFSPV(existingPV, expectedPV); err != nil {
				return err
			}
		}
	}

	if staleNFSClaimRef(existingPV, existingPVC) {
		updated := existingPV.DeepCopy()
		updated.Spec.ClaimRef.UID = ""
		updated.Spec.ClaimRef.ResourceVersion = ""
		existingPV, err = volumes.Update(ctx, updated, metav1.UpdateOptions{})
		if err != nil {
			return fmt.Errorf("repair stale claimRef on managed NFS PV %s: %w", expectedPV.Name, err)
		}
	}

	if existingPVC == nil {
		created, createErr := claims.Create(ctx, expectedPVC, metav1.CreateOptions{})
		if createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return fmt.Errorf("create NFS PVC %s/%s: %w", expectedPVC.Namespace, expectedPVC.Name, createErr)
		}
		if apierrors.IsAlreadyExists(createErr) {
			created, err = claims.Get(ctx, expectedPVC.Name, metav1.GetOptions{})
			if err != nil {
				return fmt.Errorf("get concurrently created NFS PVC %s/%s: %w", expectedPVC.Namespace, expectedPVC.Name, err)
			}
			if err := validateExistingNFSPVC(created, expectedPVC); err != nil {
				return err
			}
		}
	}
	return c.WaitForPVCBound(ctx, expectedPVC.Namespace, expectedPVC.Name, 5*time.Second)
}

func compatiblePVSpec(expected, actual corev1.PersistentVolumeSpec) bool {
	expectedCopy := expected.DeepCopy()
	actualCopy := actual.DeepCopy()
	if expectedCopy.ClaimRef != nil {
		expectedCopy.ClaimRef = &corev1.ObjectReference{
			Namespace: expectedCopy.ClaimRef.Namespace,
			Name:      expectedCopy.ClaimRef.Name,
		}
	}
	if actualCopy.ClaimRef != nil {
		actualCopy.ClaimRef = &corev1.ObjectReference{
			Namespace: actualCopy.ClaimRef.Namespace,
			Name:      actualCopy.ClaimRef.Name,
		}
	}
	defaultPVVolumeMode(expectedCopy)
	defaultPVVolumeMode(actualCopy)
	return apiequality.Semantic.DeepEqual(*expectedCopy, *actualCopy)
}

// CleanupNFSResources validates the complete expected pair before mutation and
// fails closed when resource or pod inspection cannot prove deletion is safe.
// It returns the active pod name when the resources must be preserved.
func (c *Client) CleanupNFSResources(ctx context.Context, expectedPV *corev1.PersistentVolume, expectedPVC *corev1.PersistentVolumeClaim) (string, error) {
	activePod, present, err := c.preflightNFSResourceCleanup(ctx, expectedPV, expectedPVC)
	if err != nil || activePod != "" || !present {
		return activePod, err
	}
	ownership := ManagedOwnership(pipeline.StageNFS)
	if err := c.DeletePVC(ctx, expectedPVC.Namespace, expectedPVC.Name, ownership, true); err != nil {
		return "", err
	}
	if err := c.DeletePV(ctx, expectedPV.Name, ownership, true); err != nil {
		return "", err
	}
	return "", nil
}

// PreflightNFSResourceCleanup validates the complete immutable pair and Pod
// usage without mutation. The returned Pod name means the pair is compatible
// but active and must be preserved.
func (c *Client) PreflightNFSResourceCleanup(ctx context.Context, expectedPV *corev1.PersistentVolume, expectedPVC *corev1.PersistentVolumeClaim) (string, error) {
	activePod, _, err := c.preflightNFSResourceCleanup(ctx, expectedPV, expectedPVC)
	return activePod, err
}

func (c *Client) preflightNFSResourceCleanup(ctx context.Context, expectedPV *corev1.PersistentVolume, expectedPVC *corev1.PersistentVolumeClaim) (string, bool, error) {
	if expectedPV == nil || expectedPVC == nil {
		return "", false, fmt.Errorf("expected NFS PV and PVC are required for cleanup")
	}
	if err := validateExpectedNFSPair(expectedPV, expectedPVC); err != nil {
		return "", false, err
	}

	namespace := expectedPVC.Namespace
	pvName := expectedPV.Name
	pvcName := expectedPVC.Name
	pv, err := c.typed.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return "", false, fmt.Errorf("get NFS PV %s before cleanup: %w", pvName, err)
	}
	if err == nil {
		if err := validateExistingNFSPV(pv, expectedPV); err != nil {
			return "", false, fmt.Errorf("refuse NFS cleanup for PV %s: %w", pvName, err)
		}
	}
	pvc, err := c.typed.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return "", false, fmt.Errorf("get NFS PVC %s/%s before cleanup: %w", namespace, pvcName, err)
	}
	if err == nil {
		if err := validateExistingNFSPVC(pvc, expectedPVC); err != nil {
			return "", false, fmt.Errorf("refuse NFS cleanup for PVC %s/%s: %w", namespace, pvcName, err)
		}
	}
	if err := validateNFSPairLabelGeneration(pv, pvc); err != nil {
		return "", false, fmt.Errorf("refuse NFS cleanup for pair %s and %s/%s: %w", pvName, namespace, pvcName, err)
	}
	if pv == nil && pvc == nil {
		return "", false, nil
	}

	pods, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", false, fmt.Errorf("list pods before NFS cleanup in namespace %s: %w", namespace, err)
	}
	for _, pod := range pods.Items {
		if podMayUsePVC(&pod, pvcName) {
			return pod.Name, true, nil
		}
	}
	return "", true, nil
}

func podMayUsePVC(pod *corev1.Pod, pvcName string) bool {
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return false
	}
	for _, volume := range pod.Spec.Volumes {
		if volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ClaimName == pvcName {
			return true
		}
	}
	return false
}

func validateExpectedNFSPair(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) error {
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace != pvc.Namespace || pv.Spec.ClaimRef.Name != pvc.Name {
		return fmt.Errorf("NFS PV %s claimRef must point to PVC %s/%s", pv.Name, pvc.Namespace, pvc.Name)
	}
	if pvc.Spec.VolumeName != pv.Name {
		return fmt.Errorf("NFS PVC %s/%s must bind PV %s", pvc.Namespace, pvc.Name, pv.Name)
	}
	if err := validateOwnership(pv, ManagedOwnership(pipeline.StageNFS)); err != nil {
		return fmt.Errorf("invalid expected NFS PV metadata: %w", err)
	}
	if err := validateOwnership(pvc, ManagedOwnership(pipeline.StageNFS)); err != nil {
		return fmt.Errorf("invalid expected NFS PVC metadata: %w", err)
	}
	return nil
}

func validateExistingNFSPV(actual, expected *corev1.PersistentVolume) error {
	if err := validateExpectedMetadata(actual, expected); err != nil {
		return fmt.Errorf("NFS PV name collision %s is not reusable and was left untouched: %w", expected.Name, err)
	}
	if err := validateNFSPairLabels(actual, expected); err != nil {
		return fmt.Errorf("NFS PV name collision %s is not reusable and was left untouched: %w", expected.Name, err)
	}
	if !compatiblePVSpec(expected.Spec, actual.Spec) {
		return fmt.Errorf("managed NFS PV %s has incompatible immutable configuration and was left untouched: got %s; want %s", expected.Name, describePVSpec(actual.Spec), describePVSpec(expected.Spec))
	}
	return nil
}

func validateExistingNFSPVC(actual, expected *corev1.PersistentVolumeClaim) error {
	if err := validateExpectedMetadata(actual, expected); err != nil {
		return fmt.Errorf("NFS PVC name collision %s/%s is not reusable and was left untouched: %w", expected.Namespace, expected.Name, err)
	}
	if err := validateNFSPairLabels(actual, expected); err != nil {
		return fmt.Errorf("NFS PVC name collision %s/%s is not reusable and was left untouched: %w", expected.Namespace, expected.Name, err)
	}
	expectedSpec := expected.Spec.DeepCopy()
	actualSpec := actual.Spec.DeepCopy()
	defaultPVCVolumeMode(expectedSpec)
	defaultPVCVolumeMode(actualSpec)
	if !apiequality.Semantic.DeepEqual(*expectedSpec, *actualSpec) {
		return fmt.Errorf("managed NFS PVC %s/%s has incompatible immutable configuration and was left untouched: got %s; want %s", expected.Namespace, expected.Name, describePVCSpec(actual.Spec), describePVCSpec(expected.Spec))
	}
	return nil
}

func validateNFSPairLabels(actual, expected metav1.Object) error {
	actualLabels := actual.GetLabels()
	expectedLabels := expected.GetLabels()
	actualPVName := actualLabels[LabelNFSPVName]
	actualPVCName := actualLabels[LabelNFSPVCName]
	if actualPVName == "" && actualPVCName == "" {
		// Phase 8 resources created before pair labels were introduced remain
		// compatible when ownership and immutable specs prove the relationship.
		return nil
	}
	if actualPVName != expectedLabels[LabelNFSPVName] || actualPVCName != expectedLabels[LabelNFSPVCName] {
		return fmt.Errorf(
			"resource %s has incompatible NFS pair labels (%s=%q, %s=%q), expected (%q, %q)",
			actual.GetName(),
			LabelNFSPVName,
			actualPVName,
			LabelNFSPVCName,
			actualPVCName,
			expectedLabels[LabelNFSPVName],
			expectedLabels[LabelNFSPVCName],
		)
	}
	return nil
}

func validateNFSPairLabelGeneration(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) error {
	if pv == nil || pvc == nil {
		return nil
	}
	pvIsLegacy := hasNoNFSPairLabels(pv)
	pvcIsLegacy := hasNoNFSPairLabels(pvc)
	if pvIsLegacy != pvcIsLegacy {
		return fmt.Errorf("managed NFS PV %s and PVC %s/%s have an ambiguous mix of legacy and current pair labels and were left untouched", pv.Name, pvc.Namespace, pvc.Name)
	}
	return nil
}

func hasNoNFSPairLabels(object metav1.Object) bool {
	labels := object.GetLabels()
	return labels[LabelNFSPVName] == "" && labels[LabelNFSPVCName] == ""
}

func waitForNFSObject[T metav1.Object](ctx context.Context, name string, get func(context.Context, string, metav1.GetOptions) (T, error)) (T, error) {
	var zero T
	object, err := get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return zero, nil
	}
	if err != nil {
		return zero, err
	}
	if object.GetDeletionTimestamp() == nil {
		return object, nil
	}
	if err := poll(ctx, time.Second, func() (bool, error) {
		_, getErr := get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(getErr) {
			return true, nil
		}
		return false, getErr
	}); err != nil {
		return zero, fmt.Errorf("wait for terminating resource %s: %w", name, err)
	}
	return zero, nil
}

func staleNFSClaimRef(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) bool {
	if pv == nil || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID == "" {
		return false
	}
	return pvc == nil || pvc.UID != pv.Spec.ClaimRef.UID
}

func defaultPVVolumeMode(spec *corev1.PersistentVolumeSpec) {
	if spec.VolumeMode == nil {
		mode := corev1.PersistentVolumeFilesystem
		spec.VolumeMode = &mode
	}
}

func defaultPVCVolumeMode(spec *corev1.PersistentVolumeClaimSpec) {
	if spec.VolumeMode == nil {
		mode := corev1.PersistentVolumeFilesystem
		spec.VolumeMode = &mode
	}
}

func describePVSpec(spec corev1.PersistentVolumeSpec) string {
	source := "unknown"
	if spec.CSI != nil {
		source = fmt.Sprintf("CSI(driver=%q,handle=%q,server=%q,share=%q)", spec.CSI.Driver, spec.CSI.VolumeHandle, spec.CSI.VolumeAttributes["server"], spec.CSI.VolumeAttributes["share"])
	} else if spec.HostPath != nil {
		source = fmt.Sprintf("hostPath(path=%q,type=%v)", spec.HostPath.Path, spec.HostPath.Type)
	}
	claim := "<nil>"
	if spec.ClaimRef != nil {
		claim = spec.ClaimRef.Namespace + "/" + spec.ClaimRef.Name
	}
	return fmt.Sprintf("storageClass=%q accessModes=%v reclaimPolicy=%q claimRef=%s source=%s", spec.StorageClassName, spec.AccessModes, spec.PersistentVolumeReclaimPolicy, claim, source)
}

func describePVCSpec(spec corev1.PersistentVolumeClaimSpec) string {
	storageClass := "<nil>"
	if spec.StorageClassName != nil {
		storageClass = *spec.StorageClassName
	}
	return fmt.Sprintf("storageClass=%q accessModes=%v volumeName=%q requests=%v", storageClass, spec.AccessModes, spec.VolumeName, spec.Resources.Requests)
}

func copyStringMap(values map[string]string) map[string]string {
	copy := make(map[string]string, len(values))
	for key, value := range values {
		copy[key] = value
	}
	return copy
}
