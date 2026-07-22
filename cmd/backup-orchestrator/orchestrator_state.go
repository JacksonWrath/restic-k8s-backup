package main

import (
	"context"
	"fmt"
	"sort"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func (o *Orchestrator) detectPipelineState(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (*PipelineState, error) {
	hasRestoreTrigger := pvc.Annotations != nil && pvc.Annotations[restoreTriggerAnnotation] != ""
	if !o.config.RestoreOnly && !hasRestoreTrigger && o.config.CurrentJobName != "" && pvc.Annotations != nil && pvc.Annotations[lastBackupRunAnnotation] == o.config.CurrentJobName {
		return &PipelineState{State: StateSkipped}, nil
	}

	selector := sourcePVCLabel + "=" + kube.SafeLabelValue(pvc.Name)

	restoreJobs, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=" + string(pipeline.StageRestore),
	})
	if err != nil {
		return nil, fmt.Errorf("list restore Jobs: %w", err)
	}
	var activeRestoreJobs []batchv1.Job
	for _, job := range restoreJobs.Items {
		if job.DeletionTimestamp == nil {
			activeRestoreJobs = append(activeRestoreJobs, job)
		}
	}
	if len(activeRestoreJobs) > 0 {
		sort.Slice(activeRestoreJobs, func(i, j int) bool {
			return activeRestoreJobs[i].CreationTimestamp.Time.After(activeRestoreJobs[j].CreationTimestamp.Time)
		})
		job := activeRestoreJobs[0]
		completed, succeeded := jobCompletion(job.Status)
		state := StateRestoreJobActive
		if completed {
			state = StateRestoreJobCompleted
		}
		return &PipelineState{
			Identity:           identityFromLabels(job.Labels, pvc.Name, pipeline.OperationRestore),
			State:              state,
			SnapshotName:       relationshipValue(job.Labels, job.Annotations, snapshotNameLabel, kube.AnnotationSnapshotName),
			BackupJobName:      job.Name,
			BackupJobSucceeded: succeeded,
		}, nil
	}

	verifyJobs, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=" + string(pipeline.StageVerification),
	})
	if err != nil {
		return nil, fmt.Errorf("list Jobs: %w", err)
	}
	var activeVerifyJobs []batchv1.Job
	for _, job := range verifyJobs.Items {
		if job.DeletionTimestamp == nil {
			activeVerifyJobs = append(activeVerifyJobs, job)
		}
	}
	if len(activeVerifyJobs) > 0 {
		sort.Slice(activeVerifyJobs, func(i, j int) bool {
			return activeVerifyJobs[i].CreationTimestamp.Time.After(activeVerifyJobs[j].CreationTimestamp.Time)
		})
		job := activeVerifyJobs[0]
		completed, succeeded := jobCompletion(job.Status)
		state := StateVerificationJobActive
		if completed {
			state = StateVerificationJobCompleted
		}
		return &PipelineState{
			Identity:                   identityFromLabels(job.Labels, pvc.Name, pipeline.OperationBackup),
			State:                      state,
			SnapshotName:               relationshipValue(job.Labels, job.Annotations, snapshotNameLabel, kube.AnnotationSnapshotName),
			ClonePVCName:               relationshipValue(job.Labels, job.Annotations, clonePVCNameLabel, kube.AnnotationClonePVCName),
			VerificationRestorePVCName: relationshipValue(job.Labels, job.Annotations, restorePVCNameLabel, kube.AnnotationRestorePVCName),
			VerificationJobName:        job.Name,
			VerificationJobSucceeded:   succeeded,
		}, nil
	}

	restorePVCs, err := o.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=" + string(pipeline.StageVerificationVolume),
	})
	if err != nil {
		return nil, fmt.Errorf("list verification restore PVCs: %w", err)
	}
	var activeRestorePVCs []corev1.PersistentVolumeClaim
	for _, p := range restorePVCs.Items {
		if p.DeletionTimestamp == nil {
			activeRestorePVCs = append(activeRestorePVCs, p)
		}
	}
	if len(activeRestorePVCs) > 0 {
		sort.Slice(activeRestorePVCs, func(i, j int) bool {
			return activeRestorePVCs[i].CreationTimestamp.Time.After(activeRestorePVCs[j].CreationTimestamp.Time)
		})
		restorePVC := activeRestorePVCs[0]
		return &PipelineState{
			Identity:                   identityFromLabels(restorePVC.Labels, pvc.Name, pipeline.OperationBackup),
			State:                      StateVerificationRestoreOnly,
			SnapshotName:               relationshipValue(restorePVC.Labels, restorePVC.Annotations, snapshotNameLabel, kube.AnnotationSnapshotName),
			ClonePVCName:               relationshipValue(restorePVC.Labels, restorePVC.Annotations, clonePVCNameLabel, kube.AnnotationClonePVCName),
			VerificationRestorePVCName: restorePVC.Name,
		}, nil
	}

	jobs, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=" + string(pipeline.StageBackup),
	})
	if err != nil {
		return nil, fmt.Errorf("list backup Jobs: %w", err)
	}
	var activeJobs []batchv1.Job
	for _, job := range jobs.Items {
		if job.DeletionTimestamp == nil {
			activeJobs = append(activeJobs, job)
		}
	}
	if len(activeJobs) > 0 {
		sort.Slice(activeJobs, func(i, j int) bool {
			return activeJobs[i].CreationTimestamp.Time.After(activeJobs[j].CreationTimestamp.Time)
		})
		job := activeJobs[0]
		completed, succeeded := jobCompletion(job.Status)
		state := StateBackupJobActive
		if completed {
			state = StateBackupJobCompleted
		}
		return &PipelineState{
			Identity:           identityFromLabels(job.Labels, pvc.Name, pipeline.OperationBackup),
			State:              state,
			SnapshotName:       relationshipValue(job.Labels, job.Annotations, snapshotNameLabel, kube.AnnotationSnapshotName),
			ClonePVCName:       relationshipValue(job.Labels, job.Annotations, clonePVCNameLabel, kube.AnnotationClonePVCName),
			BackupJobName:      job.Name,
			BackupJobSucceeded: succeeded,
		}, nil
	}

	clones, err := o.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=" + string(pipeline.StageClone),
	})
	if err != nil {
		return nil, fmt.Errorf("list clone PVCs: %w", err)
	}
	var activeClones []corev1.PersistentVolumeClaim
	for _, clone := range clones.Items {
		if clone.DeletionTimestamp == nil {
			activeClones = append(activeClones, clone)
		}
	}
	if len(activeClones) > 0 {
		sort.Slice(activeClones, func(i, j int) bool {
			return activeClones[i].CreationTimestamp.Time.After(activeClones[j].CreationTimestamp.Time)
		})
		clone := activeClones[0]
		return &PipelineState{
			Identity:     identityFromLabels(clone.Labels, pvc.Name, pipeline.OperationBackup),
			State:        StateCloneOnly,
			SnapshotName: relationshipValue(clone.Labels, clone.Annotations, snapshotNameLabel, kube.AnnotationSnapshotName),
			ClonePVCName: clone.Name,
		}, nil
	}

	snapshots, err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(pvc.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: selector + "," + stageLabel + "=" + string(pipeline.StageSnapshot),
	})
	if err != nil {
		return nil, fmt.Errorf("list VolumeSnapshots: %w", err)
	}
	var activeSnapshots []unstructured.Unstructured
	for _, snap := range snapshots.Items {
		if snap.GetDeletionTimestamp() == nil {
			activeSnapshots = append(activeSnapshots, snap)
		}
	}
	if len(activeSnapshots) > 0 {
		sort.Slice(activeSnapshots, func(i, j int) bool {
			return activeSnapshots[i].GetCreationTimestamp().Time.After(activeSnapshots[j].GetCreationTimestamp().Time)
		})
		snap := activeSnapshots[0]
		return &PipelineState{
			Identity:     identityFromLabels(snap.GetLabels(), pvc.Name, pipeline.OperationBackup),
			State:        StateSnapshotOnly,
			SnapshotName: snap.GetName(),
		}, nil
	}

	return &PipelineState{State: StateNoResources}, nil
}

func identityFromLabels(labels map[string]string, sourcePVC string, fallbackOperation pipeline.Operation) pipeline.Identity {
	operation := pipeline.Operation(labels[operationLabel])
	if operation == "" {
		operation = fallbackOperation
	}
	return pipeline.Identity{
		PipelineID: labels[pipelineIDLabel],
		SourcePVC:  sourcePVC,
		Operation:  operation,
	}
}

func relationshipValue(labels, annotations map[string]string, labelKey, annotationKey string) string {
	if value := annotations[annotationKey]; value != "" {
		return value
	}
	return labels[labelKey]
}
