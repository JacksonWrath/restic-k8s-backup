package main

import (
	"context"
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func (o *Orchestrator) createSnapshot(ctx context.Context, pvc *corev1.PersistentVolumeClaim, settings PVCSettings, snapshotName string) error {
	o.logger.Info("creating VolumeSnapshot", "namespace", pvc.Namespace, "pvc", pvc.Name, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	snapshot := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]any{
				"name":        snapshotName,
				"namespace":   pvc.Namespace,
				"labels":      o.labelsFor(pvc.Name, "snapshot", snapshotName, ""),
				"annotations": map[string]any{timestampAnnotation: strconv.FormatInt(time.Now().Unix(), 10)},
			},
			"spec": map[string]any{
				"source": map[string]any{
					"persistentVolumeClaimName": pvc.Name,
				},
				"volumeSnapshotClassName": settings.SnapshotClass,
			},
		},
	}

	_, err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(pvc.Namespace).Create(ctx, snapshot, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("create VolumeSnapshot %s: %w", snapshotName, err)
	}
	return nil
}

func (o *Orchestrator) waitForSnapshotReady(ctx context.Context, namespace, snapshotName string) error {
	o.logger.Info("waiting for VolumeSnapshot to become ready", "namespace", namespace, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	return pollWithContext(ctx, 5*time.Second, func() (bool, error) {
		snapshot, err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(namespace).Get(ctx, snapshotName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}

		ready, found, err := unstructured.NestedBool(snapshot.Object, "status", "readyToUse")
		if err != nil {
			return false, err
		}
		if found && ready {
			return true, nil
		}

		if errMessage, found, _ := unstructured.NestedString(snapshot.Object, "status", "error", "message"); found && errMessage != "" {
			return false, fmt.Errorf("snapshot reported error: %s", errMessage)
		}

		return false, nil
	})
}

func (o *Orchestrator) createClonePVC(ctx context.Context, sourcePVC *corev1.PersistentVolumeClaim, snapshotName, cloneName string) error {
	o.logger.Info("creating clone PVC from snapshot", "namespace", sourcePVC.Namespace, "pvc", sourcePVC.Name, "clone", cloneName, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	storageClass := sourcePVC.Spec.StorageClassName
	mode := corev1.PersistentVolumeFilesystem
	if sourcePVC.Spec.VolumeMode != nil {
		mode = *sourcePVC.Spec.VolumeMode
	}

	clonePVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        cloneName,
			Namespace:   sourcePVC.Namespace,
			Labels:      o.labelsFor(sourcePVC.Name, "clone", snapshotName, cloneName),
			Annotations: map[string]string{timestampAnnotation: strconv.FormatInt(time.Now().Unix(), 10)},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: sourcePVC.Spec.AccessModes,
			Resources:   sourcePVC.Spec.Resources,
			VolumeMode:  &mode,
			DataSource: &corev1.TypedLocalObjectReference{
				APIGroup: stringPtr("snapshot.storage.k8s.io"),
				Kind:     "VolumeSnapshot",
				Name:     snapshotName,
			},
		},
	}
	if storageClass != nil {
		clonePVC.Spec.StorageClassName = storageClass
	}

	_, err := o.k8sClient.CoreV1().PersistentVolumeClaims(sourcePVC.Namespace).Create(ctx, clonePVC, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("create clone PVC %s: %w", cloneName, err)
	}
	return nil
}

func (o *Orchestrator) waitForPVCBound(ctx context.Context, namespace, pvcName string) error {
	o.logger.Info("waiting for clone PVC to bind", "namespace", namespace, "clonePVC", pvcName)
	if o.config.DryRun {
		return nil
	}

	return pollWithContext(ctx, 5*time.Second, func() (bool, error) {
		pvc, err := o.k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		return pvc.Status.Phase == corev1.ClaimBound, nil
	})
}

func (o *Orchestrator) createVerificationRestorePVC(ctx context.Context, sourcePVC *corev1.PersistentVolumeClaim, snapshotName, cloneName, restorePVCName string) error {
	o.logger.Info("creating verification restore PVC", "namespace", sourcePVC.Namespace, "pvc", sourcePVC.Name, "restorePVC", restorePVCName)
	if o.config.DryRun {
		return nil
	}

	storageClass := sourcePVC.Spec.StorageClassName
	mode := corev1.PersistentVolumeFilesystem
	if sourcePVC.Spec.VolumeMode != nil {
		mode = *sourcePVC.Spec.VolumeMode
	}

	restorePVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        restorePVCName,
			Namespace:   sourcePVC.Namespace,
			Labels:      o.labelsFor(sourcePVC.Name, "verify-restore", snapshotName, cloneName),
			Annotations: map[string]string{timestampAnnotation: strconv.FormatInt(time.Now().Unix(), 10)},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: sourcePVC.Spec.AccessModes,
			Resources:   sourcePVC.Spec.Resources,
			VolumeMode:  &mode,
		},
	}
	if storageClass != nil {
		restorePVC.Spec.StorageClassName = storageClass
	}

	_, err := o.k8sClient.CoreV1().PersistentVolumeClaims(sourcePVC.Namespace).Create(ctx, restorePVC, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("create verification restore PVC %s: %w", restorePVCName, err)
	}
	return nil
}
