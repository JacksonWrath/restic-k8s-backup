package main

import (
	"context"
	"fmt"
	"sort"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (o *Orchestrator) detectPipelineState(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (*PipelineState, error) {
	hasRestoreTrigger := pvc.Annotations != nil && pvc.Annotations[restoreTriggerAnnotation] != ""
	if !o.config.RestoreOnly && !hasRestoreTrigger && o.config.CurrentJobName != "" && pvc.Annotations != nil && pvc.Annotations[lastBackupRunAnnotation] == o.config.CurrentJobName {
		return &PipelineState{State: StateSkipped}, nil
	}

	selector := sourcePVCLabel + "=" + pvc.Name

	restoreJobs, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=restore",
	})
	if err != nil {
		return nil, fmt.Errorf("list restore Jobs: %w", err)
	}
	if len(restoreJobs.Items) > 0 {
		sort.Slice(restoreJobs.Items, func(i, j int) bool {
			return restoreJobs.Items[i].CreationTimestamp.Time.After(restoreJobs.Items[j].CreationTimestamp.Time)
		})
		job := restoreJobs.Items[0]
		completed, succeeded := jobCompletion(job.Status)
		state := StateRestoreJobActive
		if completed {
			state = StateRestoreJobCompleted
		}
		return &PipelineState{
			State:              state,
			SnapshotName:       job.Labels[snapshotNameLabel],
			BackupJobName:      job.Name,
			BackupJobSucceeded: succeeded,
		}, nil
	}

	verifyJobs, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=verify",
	})
	if err != nil {
		return nil, fmt.Errorf("list Jobs: %w", err)
	}
	if len(verifyJobs.Items) > 0 {
		sort.Slice(verifyJobs.Items, func(i, j int) bool {
			return verifyJobs.Items[i].CreationTimestamp.Time.After(verifyJobs.Items[j].CreationTimestamp.Time)
		})
		job := verifyJobs.Items[0]
		completed, succeeded := jobCompletion(job.Status)
		state := StateVerificationJobActive
		if completed {
			state = StateVerificationJobCompleted
		}
		return &PipelineState{
			State:                      state,
			SnapshotName:               job.Labels[snapshotNameLabel],
			ClonePvcName:               job.Labels[clonePVCNameLabel],
			VerificationRestorePvcName: job.Labels[restorePVCNameLabel],
			VerificationJobName:        job.Name,
			VerificationJobSucceeded:   succeeded,
		}, nil
	}

	restorePVCs, err := o.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=verify-restore",
	})
	if err != nil {
		return nil, fmt.Errorf("list verification restore PVCs: %w", err)
	}
	if len(restorePVCs.Items) > 0 {
		sort.Slice(restorePVCs.Items, func(i, j int) bool {
			return restorePVCs.Items[i].CreationTimestamp.Time.After(restorePVCs.Items[j].CreationTimestamp.Time)
		})
		restorePVC := restorePVCs.Items[0]
		return &PipelineState{
			State:                      StateVerificationRestoreOnly,
			SnapshotName:               restorePVC.Labels[snapshotNameLabel],
			ClonePvcName:               restorePVC.Labels[clonePVCNameLabel],
			VerificationRestorePvcName: restorePVC.Name,
		}, nil
	}

	jobs, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=backup",
	})
	if err != nil {
		return nil, fmt.Errorf("list backup Jobs: %w", err)
	}
	if len(jobs.Items) > 0 {
		sort.Slice(jobs.Items, func(i, j int) bool {
			return jobs.Items[i].CreationTimestamp.Time.After(jobs.Items[j].CreationTimestamp.Time)
		})
		job := jobs.Items[0]
		completed, succeeded := jobCompletion(job.Status)
		state := StateBackupJobActive
		if completed {
			state = StateBackupJobCompleted
		}
		return &PipelineState{
			State:              state,
			SnapshotName:       job.Labels[snapshotNameLabel],
			ClonePvcName:       job.Labels[clonePVCNameLabel],
			BackupJobName:      job.Name,
			BackupJobSucceeded: succeeded,
		}, nil
	}

	clones, err := o.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=clone",
	})
	if err != nil {
		return nil, fmt.Errorf("list clone PVCs: %w", err)
	}
	if len(clones.Items) > 0 {
		sort.Slice(clones.Items, func(i, j int) bool {
			return clones.Items[i].CreationTimestamp.Time.After(clones.Items[j].CreationTimestamp.Time)
		})
		clone := clones.Items[0]
		return &PipelineState{
			State:        StateCloneOnly,
			SnapshotName: clone.Labels[snapshotNameLabel],
			ClonePvcName: clone.Name,
		}, nil
	}

	snapshots, err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=snapshot",
	})
	if err != nil {
		return nil, fmt.Errorf("list VolumeSnapshots: %w", err)
	}
	if len(snapshots.Items) > 0 {
		sort.Slice(snapshots.Items, func(i, j int) bool {
			return snapshots.Items[i].GetCreationTimestamp().Time.After(snapshots.Items[j].GetCreationTimestamp().Time)
		})
		snap := snapshots.Items[0]
		return &PipelineState{
			State:        StateSnapshotOnly,
			SnapshotName: snap.GetName(),
		}, nil
	}

	return &PipelineState{State: StateNoResources}, nil
}
