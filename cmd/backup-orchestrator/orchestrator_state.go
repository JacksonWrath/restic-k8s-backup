package main

import (
	"context"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
)

func (o *Orchestrator) detectPipelineState(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (pipeline.State, error) {
	hasRestoreTrigger := pvc.Annotations != nil && pvc.Annotations[restoreTriggerAnnotation] != ""
	skip := !o.config.RestoreOnly && !hasRestoreTrigger && o.config.CurrentJobName != "" && pvc.Annotations != nil && pvc.Annotations[lastBackupRunAnnotation] == o.config.CurrentJobName
	selector := managedByLabel + "=" + managedByValue + "," + sourcePVCLabel + "=" + kube.SafeLabelValue(pvc.Name)

	descriptions, err := o.kubeClient.DiscoverPipelineResources(ctx, pvc.Namespace, selector)
	if err != nil {
		return nil, err
	}
	resources := make([]pipeline.ObservedResource, 0, len(descriptions))
	for _, description := range descriptions {
		if description.Deleting {
			continue
		}
		resources = append(resources, observedResource(description, pvc.Namespace))
	}

	state := pipeline.Reconstruct(pvc.Name, skip, resources)
	if hasRestoreTrigger && state.Identity().Operation == pipeline.OperationBackup {
		return pipeline.NeedsAttention(pvc.Name, fmt.Sprintf("restore requested while backup pipeline %s is in phase %s", state.Identity().PipelineID, state.Phase())), nil
	}
	return state, nil
}

func observedResource(description kube.PipelineResourceDescription, namespace string) pipeline.ObservedResource {
	metadata := description.Metadata
	resource := pipeline.ObservedResource{
		Kind:             description.Kind,
		Name:             description.Name,
		SourcePVC:        metadata.SourcePVC,
		PipelineID:       metadata.PipelineID,
		Operation:        metadata.Operation,
		Stage:            metadata.Stage,
		SnapshotName:     metadata.SnapshotName,
		ClonePVCName:     metadata.ClonePVCName,
		RestorePVCName:   metadata.RestorePVCName,
		ResticSnapshotID: metadata.ResticSnapshotID,
		ValidationIssues: append([]string(nil), description.ValidationIssues...),
	}

	switch description.Kind {
	case pipeline.ResourceSnapshot:
		if description.SnapshotSourcePVC != metadata.SourcePVC {
			resource.ValidationIssues = append(resource.ValidationIssues, fmt.Sprintf("VolumeSnapshot source PVC is %q, expected metadata source %q", description.SnapshotSourcePVC, metadata.SourcePVC))
		}
	case pipeline.ResourcePVC:
		resource.ValidationIssues = append(resource.ValidationIssues, validateDiscoveredPVC(description)...)
	case pipeline.ResourceJob:
		if description.Runner != nil {
			resource.JobComplete = description.Runner.Complete
			resource.JobSucceeded = description.Runner.Succeeded
		}
		resource.ValidationIssues = append(resource.ValidationIssues, restic.ValidateDiscoveredRunner(description.Runner, restic.DiscoveredRunnerContract{
			Stage: metadata.Stage, Namespace: namespace, SourcePVCName: metadata.SourcePVC,
			ClonePVCName: metadata.ClonePVCName, VerificationPVCName: metadata.RestorePVCName,
			ResticSnapshotID: runnerSnapshotSelector(metadata),
		})...)
		if metadata.Stage == pipeline.StageRestore {
			if err := config.ValidateRestoreSelector(metadata.SnapshotName); err != nil {
				resource.ValidationIssues = append(resource.ValidationIssues, fmt.Sprintf("restore selector %q is invalid: %v", metadata.SnapshotName, err))
			}
		}
	}
	return resource
}

func validateDiscoveredPVC(description kube.PipelineResourceDescription) []string {
	metadata := description.Metadata
	switch metadata.Stage {
	case pipeline.StageClone:
		issues := validateSnapshotDataSource(description.PVCDataSource, metadata.SnapshotName)
		if description.PVCDataSourceRef != nil {
			issues = append(issues, validateSnapshotDataSource(description.PVCDataSourceRef, metadata.SnapshotName)...)
			if description.PVCDataSourceRef.NamespaceSet && description.PVCDataSourceRef.Namespace != "" && description.PVCDataSourceRef.Namespace != description.Namespace {
				issues = append(issues, fmt.Sprintf("clone PVC dataSourceRef namespace is %q, expected %q", description.PVCDataSourceRef.Namespace, description.Namespace))
			}
		}
		return issues
	case pipeline.StageVerificationVolume:
		var issues []string
		if description.PVCDataSource != nil {
			issues = append(issues, "verification target PVC has an unexpected dataSource")
		}
		if description.PVCDataSourceRef != nil {
			issues = append(issues, "verification target PVC has an unexpected dataSourceRef")
		}
		return issues
	default:
		return nil
	}
}

func validateSnapshotDataSource(reference *kube.ObjectReferenceDescription, expectedSnapshot string) []string {
	if reference == nil {
		return []string{"clone PVC is missing its VolumeSnapshot dataSource"}
	}
	issues := make([]string, 0)
	if !reference.APIGroupSet || reference.APIGroup != "snapshot.storage.k8s.io" {
		issues = append(issues, fmt.Sprintf("clone PVC dataSource API group is %q, expected %q", reference.APIGroup, "snapshot.storage.k8s.io"))
	}
	if reference.Kind != "VolumeSnapshot" {
		issues = append(issues, fmt.Sprintf("clone PVC dataSource kind is %q, expected %q", reference.Kind, "VolumeSnapshot"))
	}
	if reference.Name != expectedSnapshot {
		issues = append(issues, fmt.Sprintf("clone PVC dataSource name is %q, expected %q", reference.Name, expectedSnapshot))
	}
	return issues
}

func runnerSnapshotSelector(metadata kube.PipelineMetadataDescription) string {
	if metadata.Stage == pipeline.StageRestore {
		return metadata.SnapshotName
	}
	return metadata.ResticSnapshotID
}
