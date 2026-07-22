package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func (o *Orchestrator) createSnapshot(ctx context.Context, pvc *corev1.PersistentVolumeClaim, settings PVCSettings, identity pipeline.Identity, snapshotName string) error {
	o.logger.Info("creating VolumeSnapshot", "namespace", pvc.Namespace, "pvc", pvc.Name, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageSnapshot, kube.Relationships{SnapshotName: snapshotName})
	snapshot := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]any{
				"name":        snapshotName,
				"namespace":   pvc.Namespace,
				"labels":      metadata.Labels,
				"annotations": metadata.Annotations,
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

func (o *Orchestrator) createClonePVC(ctx context.Context, sourcePVC *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotName, cloneName string) error {
	o.logger.Info("creating clone PVC from snapshot", "namespace", sourcePVC.Namespace, "pvc", sourcePVC.Name, "clone", cloneName, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	storageClass := sourcePVC.Spec.StorageClassName
	mode := corev1.PersistentVolumeFilesystem
	if sourcePVC.Spec.VolumeMode != nil {
		mode = *sourcePVC.Spec.VolumeMode
	}

	metadata := o.metadataFor(identity, pipeline.StageClone, kube.Relationships{SnapshotName: snapshotName, ClonePVCName: cloneName})
	clonePVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        cloneName,
			Namespace:   sourcePVC.Namespace,
			Labels:      metadata.Labels,
			Annotations: metadata.Annotations,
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
		if pvc.DeletionTimestamp != nil {
			return false, fmt.Errorf("pvc %s in namespace %s is terminating (DeletionTimestamp is set)", pvcName, namespace)
		}
		return pvc.Status.Phase == corev1.ClaimBound, nil
	})
}

func (o *Orchestrator) createVerificationRestorePVC(ctx context.Context, sourcePVC *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotName, cloneName, restorePVCName string) error {
	o.logger.Info("creating verification restore PVC", "namespace", sourcePVC.Namespace, "pvc", sourcePVC.Name, "restorePVC", restorePVCName)
	if o.config.DryRun {
		return nil
	}

	storageClass := sourcePVC.Spec.StorageClassName
	mode := corev1.PersistentVolumeFilesystem
	if sourcePVC.Spec.VolumeMode != nil {
		mode = *sourcePVC.Spec.VolumeMode
	}

	metadata := o.metadataFor(identity, pipeline.StageVerificationVolume, kube.Relationships{
		SnapshotName:   snapshotName,
		ClonePVCName:   cloneName,
		RestorePVCName: restorePVCName,
	})
	restorePVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        restorePVCName,
			Namespace:   sourcePVC.Namespace,
			Labels:      metadata.Labels,
			Annotations: metadata.Annotations,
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

	sharePath := o.config.NFSPath
	if o.config.NFSSubpath != "" {
		sharePath = strings.TrimSuffix(sharePath, "/") + "/" + strings.TrimPrefix(o.config.NFSSubpath, "/")
	}

	for _, ns := range targetNamespaces {
		pvName := "backup-nfs-pv-" + ns
		pvcName := "backup-nfs-pvc"

		o.logger.Info("ensuring static NFS PV and PVC", "namespace", ns, "pv", pvName, "pvc", pvcName, "server", o.config.NFSServer, "share", sharePath)

		existingPV, getErr := o.k8sClient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
		if getErr == nil {
			if existingPV.DeletionTimestamp != nil {
				o.logger.Info("waiting for terminating static NFS PV to finish deletion", "pv", pvName)
				err := pollWithContext(ctx, 1*time.Second, func() (bool, error) {
					_, err := o.k8sClient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
					return apierrors.IsNotFound(err), nil
				})
				if err != nil {
					return nil, fmt.Errorf("static NFS PV %s is terminating; timed out waiting for Kubernetes finalizer deletion: %w", pvName, err)
				}
			} else if existingPV.Spec.ClaimRef != nil && existingPV.Spec.ClaimRef.UID != "" {
				existingPVC, pvcErr := o.k8sClient.CoreV1().PersistentVolumeClaims(ns).Get(ctx, pvcName, metav1.GetOptions{})
				if apierrors.IsNotFound(pvcErr) || (pvcErr == nil && existingPVC.UID != existingPV.Spec.ClaimRef.UID) {
					o.logger.Info("resetting claimRef UID on static NFS PV to allow binding to new claim", "pv", pvName, "pvc", pvcName)
					pvCopy := existingPV.DeepCopy()
					pvCopy.Spec.ClaimRef.UID = ""
					pvCopy.Spec.ClaimRef.ResourceVersion = ""
					if _, updateErr := o.k8sClient.CoreV1().PersistentVolumes().Update(ctx, pvCopy, metav1.UpdateOptions{}); updateErr != nil {
						o.logger.Warn("failed to reset claimRef UID on PV", "pv", pvName, "error", updateErr)
					}
				}
			}
		}

		var pvSource corev1.PersistentVolumeSource
		if strings.EqualFold(o.config.NFSCSIDriver, "hostPath") || strings.EqualFold(o.config.NFSCSIDriver, "hostpath") {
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
					Driver:       o.config.NFSCSIDriver,
					VolumeHandle: pvName,
					VolumeAttributes: map[string]string{
						"server": o.config.NFSServer,
						"share":  sharePath,
					},
				},
			}
		}

		pv := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name: pvName,
				Labels: map[string]string{
					managedByLabel:      managedByValue,
					orchestratedByLabel: "restic-backup-orchestrator",
					stageLabel:          string(pipeline.StageNFS),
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
		existingPVC, getPvcErr := o.k8sClient.CoreV1().PersistentVolumeClaims(ns).Get(ctx, pvcName, metav1.GetOptions{})
		if getPvcErr == nil && existingPVC.DeletionTimestamp != nil {
			o.logger.Info("waiting for terminating target NFS PVC to finish deletion", "namespace", ns, "pvc", pvcName)
			err := pollWithContext(ctx, 1*time.Second, func() (bool, error) {
				_, err := o.k8sClient.CoreV1().PersistentVolumeClaims(ns).Get(ctx, pvcName, metav1.GetOptions{})
				return apierrors.IsNotFound(err), nil
			})
			if err != nil {
				return nil, fmt.Errorf("target NFS PVC %s in namespace %s is terminating; timed out waiting for Kubernetes deletion: %w", pvcName, ns, err)
			}
		}

		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pvcName,
				Namespace: ns,
				Labels: map[string]string{
					managedByLabel:      managedByValue,
					orchestratedByLabel: "restic-backup-orchestrator",
					stageLabel:          string(pipeline.StageNFS),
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

func podMountsPVC(pod *corev1.Pod, pvcName string) bool {
	for _, vol := range pod.Spec.Volumes {
		if vol.PersistentVolumeClaim != nil && vol.PersistentVolumeClaim.ClaimName == pvcName {
			return true
		}
	}
	return false
}

func (o *Orchestrator) cleanupAllNFSVolumes(ctx context.Context, targetNamespaces []string) error {
	o.logger.Info("cleaning up static NFS PVs and PVCs across target namespaces", "namespaces", targetNamespaces)
	if o.config.DryRun {
		return nil
	}

	cleanupCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	var cleanupErrs error
	for _, ns := range targetNamespaces {
		pvName := "backup-nfs-pv-" + ns
		pvcName := "backup-nfs-pvc"

		pods, listErr := o.k8sClient.CoreV1().Pods(ns).List(cleanupCtx, metav1.ListOptions{})
		hasActiveMount := false
		if listErr == nil {
			for _, pod := range pods.Items {
				if pod.DeletionTimestamp == nil && podMountsPVC(&pod, pvcName) {
					o.logger.Warn("preserving static NFS PVC and PV for inspection because active pod is mounting it", "namespace", ns, "pvc", pvcName, "pod", pod.Name)
					hasActiveMount = true
					break
				}
			}
		}
		if hasActiveMount {
			continue
		}

		o.logger.Info("deleting target namespace NFS PVC", "namespace", ns, "pvc", pvcName)
		if err := o.k8sClient.CoreV1().PersistentVolumeClaims(ns).Delete(cleanupCtx, pvcName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			o.logger.Error("failed to delete target NFS PVC", "namespace", ns, "pvc", pvcName, "error", err)
			cleanupErrs = errors.Join(cleanupErrs, fmt.Errorf("failed to delete target NFS PVC %s in namespace %s: %w", pvcName, ns, err))
		}

		o.logger.Info("deleting static cluster-scoped NFS PV", "pv", pvName)
		if err := o.k8sClient.CoreV1().PersistentVolumes().Delete(cleanupCtx, pvName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			o.logger.Error("failed to delete static NFS PV", "pv", pvName, "error", err)
			cleanupErrs = errors.Join(cleanupErrs, fmt.Errorf("failed to delete static NFS PV %s: %w", pvName, err))
		}

		pvcErrChan := make(chan error, 1)
		pvErrChan := make(chan error, 1)

		go func() {
			err := pollWithContext(cleanupCtx, 1*time.Second, func() (bool, error) {
				_, err := o.k8sClient.CoreV1().PersistentVolumeClaims(ns).Get(cleanupCtx, pvcName, metav1.GetOptions{})
				return apierrors.IsNotFound(err), nil
			})
			if err != nil {
				o.logger.Error("timeout waiting for target NFS PVC deletion", "namespace", ns, "pvc", pvcName, "error", err)
				pvcErrChan <- fmt.Errorf("timeout waiting for NFS PVC %s in namespace %s deletion: %w", pvcName, ns, err)
				return
			}
			pvcErrChan <- nil
		}()

		go func() {
			err := pollWithContext(cleanupCtx, 1*time.Second, func() (bool, error) {
				_, err := o.k8sClient.CoreV1().PersistentVolumes().Get(cleanupCtx, pvName, metav1.GetOptions{})
				return apierrors.IsNotFound(err), nil
			})
			if err != nil {
				o.logger.Error("timeout waiting for static NFS PV deletion", "pv", pvName, "error", err)
				pvErrChan <- fmt.Errorf("timeout waiting for static NFS PV %s deletion: PV protection finalizer did not complete in time: %w", pvName, err)
				return
			}
			pvErrChan <- nil
		}()

		if err := <-pvcErrChan; err != nil {
			cleanupErrs = errors.Join(cleanupErrs, err)
		}
		if err := <-pvErrChan; err != nil {
			cleanupErrs = errors.Join(cleanupErrs, err)
		}
	}

	return cleanupErrs
}

func (o *Orchestrator) cleanupAllManagedResources(ctx context.Context) error {
	o.logger.Info("cleaning up all orchestrator-managed resources across cluster", "labelSelector", managedByLabel+"="+managedByValue)
	if o.config.DryRun {
		return nil
	}

	targetNamespaces, err := o.listTargetNamespaces(ctx)
	if err != nil {
		return fmt.Errorf("list target namespaces for managed resource cleanup: %w", err)
	}

	selector := managedByLabel + "=" + managedByValue
	background := metav1.DeletePropagationBackground

	var cleanupErrs error
	for _, ns := range targetNamespaces {
		jobs, listErr := o.k8sClient.BatchV1().Jobs(ns).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if listErr == nil {
			for _, job := range jobs.Items {
				o.logger.Info("deleting managed Job", "namespace", ns, "job", job.Name)
				_ = o.deleteJobPods(ctx, ns, job.Name)
				if err := o.k8sClient.BatchV1().Jobs(ns).Delete(ctx, job.Name, metav1.DeleteOptions{PropagationPolicy: &background}); err != nil && !apierrors.IsNotFound(err) {
					cleanupErrs = errors.Join(cleanupErrs, fmt.Errorf("delete job %s in %s: %w", job.Name, ns, err))
				}
			}
		}

		pvcs, pvcListErr := o.k8sClient.CoreV1().PersistentVolumeClaims(ns).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if pvcListErr == nil {
			for _, pvc := range pvcs.Items {
				o.logger.Info("deleting managed PVC", "namespace", ns, "pvc", pvc.Name)
				if err := o.k8sClient.CoreV1().PersistentVolumeClaims(ns).Delete(ctx, pvc.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
					cleanupErrs = errors.Join(cleanupErrs, fmt.Errorf("delete pvc %s in %s: %w", pvc.Name, ns, err))
				}
			}
		}

		if o.dynamicClient != nil {
			snapshots, snapListErr := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(ns).List(ctx, metav1.ListOptions{LabelSelector: selector})
			if snapListErr == nil {
				for _, snap := range snapshots.Items {
					o.logger.Info("deleting managed VolumeSnapshot", "namespace", ns, "snapshot", snap.GetName())
					if err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(ns).Delete(ctx, snap.GetName(), metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
						cleanupErrs = errors.Join(cleanupErrs, fmt.Errorf("delete snapshot %s in %s: %w", snap.GetName(), ns, err))
					}
				}
			}
		}
	}

	pvs, pvListErr := o.k8sClient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{LabelSelector: selector})
	if pvListErr == nil {
		for _, pv := range pvs.Items {
			o.logger.Info("deleting managed PV", "pv", pv.Name)
			if err := o.k8sClient.CoreV1().PersistentVolumes().Delete(ctx, pv.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				cleanupErrs = errors.Join(cleanupErrs, fmt.Errorf("delete pv %s: %w", pv.Name, err))
			}
		}
	}

	return cleanupErrs
}
