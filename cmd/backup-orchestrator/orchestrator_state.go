package main

import (
	"context"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
)

func (o *Orchestrator) detectPipelineState(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (pipeline.State, error) {
	hasRestoreTrigger := pvc.Annotations != nil && pvc.Annotations[restoreTriggerAnnotation] != ""
	skip := !o.config.RestoreOnly && !hasRestoreTrigger && o.config.CurrentJobName != "" && pvc.Annotations != nil && pvc.Annotations[lastBackupRunAnnotation] == o.config.CurrentJobName
	selector := managedByLabel + "=" + managedByValue + "," + sourcePVCLabel + "=" + kube.SafeLabelValue(pvc.Name)

	jobs, err := o.kubeClient.ListJobs(ctx, pvc.Namespace, selector)
	if err != nil {
		return nil, fmt.Errorf("list pipeline Jobs: %w", err)
	}
	pvcs, err := o.kubeClient.ListPVCs(ctx, pvc.Namespace, selector)
	if err != nil {
		return nil, fmt.Errorf("list pipeline PVCs: %w", err)
	}
	snapshots, err := o.kubeClient.ListSnapshots(ctx, pvc.Namespace, selector)
	if err != nil {
		return nil, fmt.Errorf("list pipeline VolumeSnapshots: %w", err)
	}

	resources := make([]pipeline.ObservedResource, 0, len(jobs.Items)+len(pvcs.Items)+len(snapshots))
	for _, job := range jobs.Items {
		if job.DeletionTimestamp != nil {
			continue
		}
		completed, succeeded := kube.JobCompletion(job.Status)
		resource := observedResource(pipeline.ResourceJob, job.Name, job.Labels, job.Annotations)
		resource.JobComplete = completed
		resource.JobSucceeded = succeeded
		resources = append(resources, resource)
	}
	for _, pvc := range pvcs.Items {
		if pvc.DeletionTimestamp == nil {
			resources = append(resources, observedResource(pipeline.ResourcePVC, pvc.Name, pvc.Labels, pvc.Annotations))
		}
	}
	for _, snapshot := range snapshots {
		if snapshot.DeletionTimestamp == nil {
			resources = append(resources, observedResource(pipeline.ResourceSnapshot, snapshot.Name, snapshot.Labels, snapshot.Annotations))
		}
	}

	state := pipeline.Reconstruct(pvc.Name, skip, resources)
	if hasRestoreTrigger && state.Identity().Operation == pipeline.OperationBackup {
		return pipeline.NeedsAttention(pvc.Name, fmt.Sprintf("restore requested while backup pipeline %s is in phase %s", state.Identity().PipelineID, state.Phase())), nil
	}
	return state, nil
}

func observedResource(kind pipeline.ResourceKind, name string, labels, annotations map[string]string) pipeline.ObservedResource {
	return pipeline.ObservedResource{
		Kind:             kind,
		Name:             name,
		SourcePVC:        relationshipValue(labels, annotations, sourcePVCLabel, kube.AnnotationSourcePVC),
		PipelineID:       labels[pipelineIDLabel],
		Operation:        pipeline.Operation(labels[operationLabel]),
		Stage:            pipeline.Stage(labels[stageLabel]),
		SnapshotName:     relationshipValue(labels, annotations, snapshotNameLabel, kube.AnnotationSnapshotName),
		ClonePVCName:     relationshipValue(labels, annotations, clonePVCNameLabel, kube.AnnotationClonePVCName),
		RestorePVCName:   relationshipValue(labels, annotations, restorePVCNameLabel, kube.AnnotationRestorePVCName),
		ResticSnapshotID: relationshipValue(labels, annotations, kube.LabelResticSnapshotID, kube.AnnotationResticSnapshotID),
	}
}

func relationshipValue(labels, annotations map[string]string, labelKey, annotationKey string) string {
	if value := annotations[annotationKey]; value != "" {
		return value
	}
	return labels[labelKey]
}
