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
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (o *Orchestrator) createSnapshot(ctx context.Context, pvc *corev1.PersistentVolumeClaim, settings PVCSettings, identity pipeline.Identity, snapshotName string) error {
	o.logger.Info("creating VolumeSnapshot", "namespace", pvc.Namespace, "pvc", pvc.Name, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageSnapshot, kube.Relationships{SnapshotName: snapshotName})
	snapshot := kube.BuildVolumeSnapshot(kube.VolumeSnapshotSpec{
		Name: snapshotName, Namespace: pvc.Namespace, SourcePVCName: pvc.Name,
		SnapshotClass: settings.SnapshotClass, Metadata: metadata,
	})

	if err := o.kubeClient.CreateOrValidateSnapshot(ctx, snapshot); err != nil {
		return fmt.Errorf("create VolumeSnapshot %s: %w", snapshotName, err)
	}
	return nil
}

func (o *Orchestrator) waitForSnapshotReady(ctx context.Context, namespace, snapshotName string) error {
	o.logger.Info("waiting for VolumeSnapshot to become ready", "namespace", namespace, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	return o.kubeClient.WaitForSnapshotReady(ctx, namespace, snapshotName, 5*time.Second)
}

func (o *Orchestrator) createClonePVC(ctx context.Context, sourcePVC *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotName, cloneName string) error {
	o.logger.Info("creating clone PVC from snapshot", "namespace", sourcePVC.Namespace, "pvc", sourcePVC.Name, "clone", cloneName, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageClone, kube.Relationships{SnapshotName: snapshotName, ClonePVCName: cloneName})
	clonePVC, err := kube.BuildDerivedPVC(kube.DerivedPVCSpec{
		Name: cloneName, SourcePVC: sourcePVC, Purpose: kube.DerivedPVCClone,
		SnapshotName: snapshotName, Metadata: metadata,
	})
	if err != nil {
		return fmt.Errorf("build clone PVC %s: %w", cloneName, err)
	}

	if err := o.kubeClient.CreateOrValidatePVC(ctx, clonePVC); err != nil {
		return fmt.Errorf("create clone PVC %s: %w", cloneName, err)
	}
	return nil
}

func (o *Orchestrator) waitForPVCBound(ctx context.Context, namespace, pvcName string) error {
	o.logger.Info("waiting for clone PVC to bind", "namespace", namespace, "clonePVC", pvcName)
	if o.config.DryRun {
		return nil
	}

	return o.kubeClient.WaitForPVCBound(ctx, namespace, pvcName, 5*time.Second)
}

func (o *Orchestrator) createVerificationRestorePVC(ctx context.Context, sourcePVC *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotName, cloneName, resticSnapshotID, restorePVCName string) error {
	o.logger.Info("creating verification restore PVC", "namespace", sourcePVC.Namespace, "pvc", sourcePVC.Name, "restorePVC", restorePVCName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageVerificationVolume, kube.Relationships{
		SnapshotName:     snapshotName,
		ClonePVCName:     cloneName,
		RestorePVCName:   restorePVCName,
		ResticSnapshotID: resticSnapshotID,
	})
	restorePVC, err := kube.BuildDerivedPVC(kube.DerivedPVCSpec{
		Name: restorePVCName, SourcePVC: sourcePVC, Purpose: kube.DerivedPVCVerificationTarget,
		Metadata: metadata,
	})
	if err != nil {
		return fmt.Errorf("build verification restore PVC %s: %w", restorePVCName, err)
	}

	if err := o.kubeClient.CreateOrValidatePVC(ctx, restorePVC); err != nil {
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

		storageClass := "manual"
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

		if err := o.kubeClient.EnsureNFSResources(ctx, pv, pvc); err != nil {
			return nil, fmt.Errorf("ensure static NFS PV/PVC for namespace %s: %w", ns, err)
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

	var cleanupErrs error
	for _, ns := range targetNamespaces {
		pvName := "backup-nfs-pv-" + ns
		pvcName := "backup-nfs-pvc"
		activePod, err := o.kubeClient.CleanupNFSResources(cleanupCtx, ns, pvName, pvcName)
		if err != nil {
			cleanupErrs = errors.Join(cleanupErrs, err)
			continue
		}
		if activePod != "" {
			o.logger.Warn("preserving static NFS PVC and PV because an active pod mounts it", "namespace", ns, "pvc", pvcName, "pod", activePod)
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
	ownership := kube.ManagedOwnership()

	var cleanupErrs error
	for _, ns := range targetNamespaces {
		jobs, listErr := o.kubeClient.ListJobs(ctx, ns, selector)
		if listErr != nil {
			return errors.Join(cleanupErrs, fmt.Errorf("list managed Jobs in %s: %w", ns, listErr))
		}
		for _, job := range jobs.Items {
			o.logger.Info("deleting managed Job", "namespace", ns, "job", job.Name)
			if err := o.kubeClient.DeleteJobAndPods(ctx, ns, job.Name, ownership); err != nil {
				cleanupErrs = errors.Join(cleanupErrs, err)
			}
		}

		pvcs, pvcListErr := o.kubeClient.ListPVCs(ctx, ns, selector)
		if pvcListErr != nil {
			return errors.Join(cleanupErrs, fmt.Errorf("list managed PVCs in %s: %w", ns, pvcListErr))
		}
		for _, pvc := range pvcs.Items {
			if pvc.Labels[stageLabel] == string(pipeline.StageNFS) {
				continue
			}
			o.logger.Info("deleting managed PVC", "namespace", ns, "pvc", pvc.Name)
			if err := o.kubeClient.DeletePVC(ctx, ns, pvc.Name, ownership, false); err != nil {
				cleanupErrs = errors.Join(cleanupErrs, err)
			}
		}

		snapshots, snapListErr := o.kubeClient.ListSnapshots(ctx, ns, selector)
		if snapListErr != nil {
			return errors.Join(cleanupErrs, fmt.Errorf("list managed VolumeSnapshots in %s: %w", ns, snapListErr))
		}
		for _, snapshot := range snapshots {
			o.logger.Info("deleting managed VolumeSnapshot", "namespace", ns, "snapshot", snapshot.Name)
			if err := o.kubeClient.DeleteSnapshot(ctx, ns, snapshot.Name, ownership, false); err != nil {
				cleanupErrs = errors.Join(cleanupErrs, err)
			}
		}
	}

	pvs, pvListErr := o.kubeClient.ListPVs(ctx, selector)
	if pvListErr != nil {
		return errors.Join(cleanupErrs, fmt.Errorf("list managed PVs: %w", pvListErr))
	}
	for _, pv := range pvs.Items {
		if pv.Labels[stageLabel] == string(pipeline.StageNFS) {
			continue
		}
		o.logger.Info("deleting managed PV", "pv", pv.Name)
		if err := o.kubeClient.DeletePV(ctx, pv.Name, ownership, false); err != nil {
			cleanupErrs = errors.Join(cleanupErrs, err)
		}
	}
	if err := o.cleanupAllNFSVolumes(ctx, targetNamespaces); err != nil {
		cleanupErrs = errors.Join(cleanupErrs, err)
	}

	return cleanupErrs
}
