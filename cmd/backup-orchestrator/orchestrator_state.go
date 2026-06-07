package main

import (
	"context"
	"fmt"
	"sort"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (o *Orchestrator) detectPipelineState(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (*PipelineState, error) {
	if o.config.CurrentJobName != "" && pvc.Annotations != nil && pvc.Annotations[lastBackupRunAnnotation] == o.config.CurrentJobName {
		return &PipelineState{State: StateSkipped}, nil
	}

	selector := sourcePVCLabel + "=" + pvc.Name

	jobs, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("list Jobs: %w", err)
	}
	if len(jobs.Items) > 0 {
		sort.Slice(jobs.Items, func(i, j int) bool {
			return jobs.Items[i].CreationTimestamp.Time.After(jobs.Items[j].CreationTimestamp.Time)
		})
		job := jobs.Items[0]
		completed, succeeded := jobCompletion(job.Status)
		state := StateJobActive
		if completed {
			state = StateJobCompleted
		}
		return &PipelineState{
			State:        state,
			SnapshotName: job.Labels[snapshotNameLabel],
			ClonePvcName: job.Labels[clonePVCNameLabel],
			JobName:      job.Name,
			JobSucceeded: succeeded,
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
