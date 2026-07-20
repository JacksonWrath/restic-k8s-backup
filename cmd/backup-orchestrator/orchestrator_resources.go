package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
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

func (o *Orchestrator) ensureNFSVolumesForNamespaces(ctx context.Context, targetNamespaces []string) (map[string]string, error) {
	nfsPvcMap := make(map[string]string)
	if o.config.DryRun {
		for _, ns := range targetNamespaces {
			nfsPvcMap[ns] = "backup-nfs-pvc"
		}
		return nfsPvcMap, nil
	}

	sharePath := o.config.NfsPath
	if o.config.NfsSubpath != "" {
		sharePath = strings.TrimSuffix(sharePath, "/") + "/" + strings.TrimPrefix(o.config.NfsSubpath, "/")
	}

	for _, ns := range targetNamespaces {
		pvName := "backup-nfs-pv-" + ns
		pvcName := "backup-nfs-pvc"

		o.logger.Info("ensuring static NFS PV and PVC", "namespace", ns, "pv", pvName, "pvc", pvcName, "server", o.config.NfsServer, "share", sharePath)

		var pvSource corev1.PersistentVolumeSource
		if strings.EqualFold(o.config.NfsCsiDriver, "hostPath") || strings.EqualFold(o.config.NfsCsiDriver, "hostpath") {
			dirOrCreate := corev1.HostPathDirectoryOrCreate
			pvSource = corev1.PersistentVolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: sharePath,
					Type: &dirOrCreate,
				},
			}
		} else {
			pvSource = corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       o.config.NfsCsiDriver,
					VolumeHandle: pvName,
					VolumeAttributes: map[string]string{
						"server": o.config.NfsServer,
						"share":  sharePath,
					},
				},
			}
		}

		pv := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name: pvName,
				Labels: map[string]string{
					orchestratedByLabel: "restic-backup-orchestrator",
					stageLabel:          "nfs",
				},
			},
			Spec: corev1.PersistentVolumeSpec{
				Capacity: corev1.ResourceList{
					corev1.ResourceStorage: apiresource.MustParse("100Ti"),
				},
				AccessModes: []corev1.PersistentVolumeAccessMode{
					corev1.ReadWriteMany,
				},
				PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
				StorageClassName:              "manual",
				ClaimRef: &corev1.ObjectReference{
					Namespace: ns,
					Name:      pvcName,
				},
				PersistentVolumeSource: pvSource,
			},
		}

		_, err := o.k8sClient.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("create static NFS PV %s: %w", pvName, err)
		}

		storageClass := "manual"
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pvcName,
				Namespace: ns,
				Labels: map[string]string{
					orchestratedByLabel: "restic-backup-orchestrator",
					stageLabel:          "nfs",
				},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{
					corev1.ReadWriteMany,
				},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceStorage: apiresource.MustParse("100Ti"),
					},
				},
				StorageClassName: &storageClass,
				VolumeName:       pvName,
			},
			Status: corev1.PersistentVolumeClaimStatus{
				Phase: corev1.ClaimBound,
			},
		}

		_, err = o.k8sClient.CoreV1().PersistentVolumeClaims(ns).Create(ctx, pvc, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("create static NFS PVC %s in namespace %s: %w", pvcName, ns, err)
		}

		if err := o.waitForPVCBound(ctx, ns, pvcName); err != nil {
			return nil, fmt.Errorf("wait for NFS PVC %s in namespace %s to bind: %w", pvcName, ns, err)
		}

		nfsPvcMap[ns] = pvcName
	}

	return nfsPvcMap, nil
}

func (o *Orchestrator) cleanupAllNFSVolumes(ctx context.Context, targetNamespaces []string) error {
	o.logger.Info("cleaning up static NFS PVs and PVCs across target namespaces", "namespaces", targetNamespaces)
	if o.config.DryRun {
		return nil
	}

	cleanupCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	for _, ns := range targetNamespaces {
		pvName := "backup-nfs-pv-" + ns
		pvcName := "backup-nfs-pvc"

		o.logger.Info("deleting target namespace NFS PVC", "namespace", ns, "pvc", pvcName)
		if err := o.k8sClient.CoreV1().PersistentVolumeClaims(ns).Delete(cleanupCtx, pvcName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			o.logger.Warn("failed to delete target NFS PVC", "namespace", ns, "pvc", pvcName, "error", err)
		}

		o.logger.Info("deleting static cluster-scoped NFS PV", "pv", pvName)
		if err := o.k8sClient.CoreV1().PersistentVolumes().Delete(cleanupCtx, pvName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			o.logger.Warn("failed to delete static NFS PV", "pv", pvName, "error", err)
		}
	}

	return nil
}
