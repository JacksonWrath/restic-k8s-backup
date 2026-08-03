package orchestrator

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
)

func (o *Orchestrator) detectPipelineState(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (pipeline.State, error) {
	hasRestoreTrigger := pvc.Annotations != nil && pvc.Annotations[restoreTriggerAnnotation] != ""
	skip := !o.config.RestoreOnly && !hasRestoreTrigger && o.config.CurrentJobName != "" && pvc.Annotations != nil && pvc.Annotations[lastBackupRunAnnotation] == o.config.CurrentJobName
	selector := managedByLabel + "=" + managedByValue + "," + sourcePVCLabel + "=" + kube.SafeLabelValue(pvc.Name)

	descriptions, err := o.kubeClient.DiscoverPipelineResources(ctx, pvc.Namespace, selector)
	if err != nil {
		return pipeline.State{}, err
	}
	resources := make([]pipeline.ObservedResource, 0, len(descriptions))
	for _, description := range descriptions {
		resources = append(resources, observedResource(description, pvc.Namespace))
	}

	state := pipeline.ReconstructWithFinalization(pvc.Name, skip, resources, durableFinalizationRecord(pvc))
	if hasRestoreTrigger && state.Identity().Operation == pipeline.OperationBackup && state.Phase() != pipeline.PhaseCleanupOnly {
		return pipeline.NeedsAttention(pvc.Name, fmt.Sprintf("restore requested while backup pipeline %s is in phase %s", state.Identity().PipelineID, state.Phase())), nil
	}
	return state, nil
}

func durableFinalizationRecord(pvc *corev1.PersistentVolumeClaim) *pipeline.FinalizationRecord {
	if pvc == nil || pvc.Annotations == nil {
		return nil
	}
	annotations := pvc.Annotations
	keys := []string{
		lastAttemptAtAnnotation,
		lastAttemptStatusAnnotation,
		lastAttemptOperationAnnotation,
		lastAttemptPipelineAnnotation,
	}
	hasAttemptRecord := false
	for _, key := range keys {
		if strings.TrimSpace(annotations[key]) != "" {
			hasAttemptRecord = true
			break
		}
	}
	if !hasAttemptRecord {
		return nil
	}

	record := &pipeline.FinalizationRecord{
		PipelineID: strings.TrimSpace(annotations[lastAttemptPipelineAnnotation]),
		Operation:  pipeline.Operation(strings.TrimSpace(annotations[lastAttemptOperationAnnotation])),
		Status:     pipeline.FinalizationStatus(strings.TrimSpace(annotations[lastAttemptStatusAnnotation])),
	}
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: lastAttemptPipelineAnnotation, value: record.PipelineID},
		{name: lastAttemptOperationAnnotation, value: string(record.Operation)},
		{name: lastAttemptStatusAnnotation, value: string(record.Status)},
		{name: lastAttemptAtAnnotation, value: strings.TrimSpace(annotations[lastAttemptAtAnnotation])},
	} {
		if field.value == "" {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("missing %s", field.name))
		}
	}
	if raw := strings.TrimSpace(annotations[lastAttemptAtAnnotation]); raw != "" {
		if _, err := time.Parse(time.RFC3339, raw); err != nil {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is not RFC3339: %v", lastAttemptAtAnnotation, err))
		}
	}

	switch {
	case record.Operation == pipeline.OperationBackup:
		if record.Status == pipeline.FinalizationSucceeded {
			record.BackupStatus = strings.TrimSpace(annotations[lastBackupStatusAnnotation])
			record.ResticSnapshotID = strings.TrimSpace(annotations[lastBackupSnapshotAnnotation])
			record.RepositoryScope = strings.TrimSpace(annotations[lastBackupRepositoryScopeAnnotation])
			record.CommitID = strings.TrimSpace(annotations[lastBackupCommitAnnotation])
			record.AcceptanceMode = strings.TrimSpace(annotations[lastBackupAcceptanceModeAnnotation])
			record.SnapshotIdentityVersion = strings.TrimSpace(annotations[lastBackupSnapshotIdentityVersionAnnotation])
			record.VerificationStatus = strings.TrimSpace(annotations[lastBackupVerificationStatusAnnotation])
			record.LatestSuccessfulVerificationCompletedAt = strings.TrimSpace(annotations[lastRestoreValidationAt])
			if record.VerificationStatus == string(repository.VerificationSucceeded) {
				record.VerificationCompletedAt = record.LatestSuccessfulVerificationCompletedAt
			}
			if annotations[lastBackupStatusAnnotation] != attemptSucceeded {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is %q, expected %q", lastBackupStatusAnnotation, annotations[lastBackupStatusAnnotation], attemptSucceeded))
			}
			if err := repository.ValidateFullResticID("finalized Restic snapshot ID", record.ResticSnapshotID); err != nil {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %v", lastBackupSnapshotAnnotation, err))
			}
			if strings.TrimSpace(annotations[lastBackupAtAnnotation]) == "" {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("missing %s", lastBackupAtAnnotation))
			} else if annotations[lastBackupAtAnnotation] != annotations[lastAttemptAtAnnotation] {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s does not match %s", lastBackupAtAnnotation, lastAttemptAtAnnotation))
			}
			if strings.TrimSpace(annotations[lastBackupRunAnnotation]) == "" {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("missing %s", lastBackupRunAnnotation))
			}
			if _, err := repository.ParseScope(record.RepositoryScope); err != nil {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %v", lastBackupRepositoryScopeAnnotation, err))
			}
			if err := repository.ValidateCommitID(record.CommitID); err != nil {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %v", lastBackupCommitAnnotation, err))
			}
			if record.CommitID != record.PipelineID {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s does not match %s", lastBackupCommitAnnotation, lastAttemptPipelineAnnotation))
			}
			if record.AcceptanceMode != string(repository.AcceptancePipelinePolicy) {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is %q, expected %q", lastBackupAcceptanceModeAnnotation, record.AcceptanceMode, repository.AcceptancePipelinePolicy))
			}
			if record.SnapshotIdentityVersion != string(repository.SnapshotIdentityTypedV1) {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is %q, expected %q", lastBackupSnapshotIdentityVersionAnnotation, record.SnapshotIdentityVersion, repository.SnapshotIdentityTypedV1))
			}
			if record.VerificationStatus != string(repository.VerificationSucceeded) && record.VerificationStatus != string(repository.VerificationNotRequired) {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %q", lastBackupVerificationStatusAnnotation, record.VerificationStatus))
			}
			if record.VerificationStatus == string(repository.VerificationSucceeded) {
				if err := repository.Timestamp(record.VerificationCompletedAt).Validate(); err != nil {
					record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %v", lastRestoreValidationAt, err))
				}
			} else if record.LatestSuccessfulVerificationCompletedAt != "" {
				if err := repository.Timestamp(record.LatestSuccessfulVerificationCompletedAt).Validate(); err != nil {
					record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %v", lastRestoreValidationAt, err))
				}
			}
		}
	case pipeline.IsRestoreOperation(record.Operation) && (record.Status == pipeline.FinalizationSucceeded || record.Status == pipeline.FinalizationFailed):
		if annotations[lastRestoreStatusAnnotation] != string(record.Status) {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is %q, expected %q", lastRestoreStatusAnnotation, annotations[lastRestoreStatusAnnotation], record.Status))
		}
		if pipeline.Operation(annotations[lastRestoreOperationAnnotation]) != record.Operation {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is %q, expected %q", lastRestoreOperationAnnotation, annotations[lastRestoreOperationAnnotation], record.Operation))
		}
		if strings.TrimSpace(annotations[lastRestoreTimestampAnnotation]) == "" {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("missing %s", lastRestoreTimestampAnnotation))
		} else if annotations[lastRestoreTimestampAnnotation] != annotations[lastAttemptAtAnnotation] {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s does not match %s", lastRestoreTimestampAnnotation, lastAttemptAtAnnotation))
		}
		record.RestoreRequestID = strings.TrimSpace(annotations[lastRestoreRequestIDAnnotation])
		record.RestoreSelectionKind = strings.TrimSpace(annotations[lastRestoreSelectionKindAnnotation])
		record.RepositoryScope = strings.TrimSpace(annotations[lastRestoreRepositoryScopeAnnotation])
		record.RestoreRepositoryID = strings.TrimSpace(annotations[lastRestoreRepositoryIDAnnotation])
		record.RestoreHEADGeneration = strings.TrimSpace(annotations[lastRestoreHEADGenerationAnnotation])
		record.CommitID = strings.TrimSpace(annotations[lastRestoreCommitAnnotation])
		record.RestoreCommitSHA256 = strings.TrimSpace(annotations[lastRestoreCommitSHA256Annotation])
		record.RestoreHEADSnapshotID = strings.TrimSpace(annotations[lastRestoreHEADSnapshotAnnotation])
		record.ResticSnapshotID = strings.TrimSpace(annotations[lastRestoreSnapshotAnnotation])
		if record.RestoreRequestID != record.PipelineID {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s does not match %s", lastRestoreRequestIDAnnotation, lastAttemptPipelineAnnotation))
		}
		if record.RestoreSelectionKind != string(repositorystate.RestoreSelectorHEAD) && record.RestoreSelectionKind != string(repositorystate.RestoreSelectorExplicitSnapshot) {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %q", lastRestoreSelectionKindAnnotation, record.RestoreSelectionKind))
		}
		if record.Operation == pipeline.OperationBootstrapRestore && record.RestoreSelectionKind != string(repositorystate.RestoreSelectorHEAD) {
			record.ValidationIssues = append(record.ValidationIssues, "bootstrap restore finalization must select HEAD")
		}
		if _, err := repository.ParseScope(record.RepositoryScope); err != nil {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %v", lastRestoreRepositoryScopeAnnotation, err))
		}
		for field, value := range map[string]string{
			lastRestoreRepositoryIDAnnotation: record.RestoreRepositoryID,
			lastRestoreCommitSHA256Annotation: record.RestoreCommitSHA256,
			lastRestoreHEADSnapshotAnnotation: record.RestoreHEADSnapshotID,
			lastRestoreSnapshotAnnotation:     record.ResticSnapshotID,
		} {
			if err := repository.ValidateFullResticID(field, value); err != nil {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %v", field, err))
			}
		}
		if generation, err := strconv.ParseUint(record.RestoreHEADGeneration, 10, 64); err != nil || generation == 0 || strconv.FormatUint(generation, 10) != record.RestoreHEADGeneration {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is not a canonical positive integer", lastRestoreHEADGenerationAnnotation))
		}
		if err := repository.ValidateCommitID(record.CommitID); err != nil {
			record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %v", lastRestoreCommitAnnotation, err))
		}
		if record.RestoreSelectionKind == string(repositorystate.RestoreSelectorHEAD) && record.RestoreHEADSnapshotID != record.ResticSnapshotID {
			record.ValidationIssues = append(record.ValidationIssues, "HEAD restore finalization selected a non-HEAD snapshot")
		}
		if record.Status == pipeline.FinalizationSucceeded {
			if _, found := annotations[lastRestoreErrorAnnotation]; found {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("successful restore retains %s", lastRestoreErrorAnnotation))
			}
		} else if record.Status == pipeline.FinalizationFailed {
			if err := repository.ValidateBoundedError("restore error", strings.TrimSpace(annotations[lastRestoreErrorAnnotation])); err != nil {
				record.ValidationIssues = append(record.ValidationIssues, fmt.Sprintf("%s is invalid: %v", lastRestoreErrorAnnotation, err))
			}
		}
	}
	if record.Status == pipeline.FinalizationSucceeded && record.ResticSnapshotID == "" && (record.Operation == pipeline.OperationBackup || pipeline.IsRestoreOperation(record.Operation)) {
		record.ValidationIssues = append(record.ValidationIssues, "successful attempt is missing its exact Restic snapshot ID")
	}
	return record
}

func observedResource(description kube.PipelineResourceDescription, namespace string) pipeline.ObservedResource {
	metadata := description.Metadata
	resource := pipeline.ObservedResource{
		Kind:              description.Kind,
		Name:              description.Name,
		SourcePVC:         metadata.SourcePVC,
		PipelineID:        metadata.PipelineID,
		Operation:         metadata.Operation,
		Stage:             metadata.Stage,
		SnapshotName:      metadata.SnapshotName,
		ClonePVCName:      metadata.ClonePVCName,
		RestorePVCName:    metadata.RestorePVCName,
		ResticSnapshotID:  metadata.ResticSnapshotID,
		RestoreRequest:    metadata.RestoreRequest,
		RepositoryRequest: metadata.RepositoryRequest,
		Deleting:          description.Deleting,
		ValidationIssues:  append([]string(nil), description.ValidationIssues...),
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
			Image:            metadata.RepositoryImage, RepositoryRequest: metadata.RepositoryRequest,
			JobName: description.Name, PipelineID: metadata.PipelineID,
			RepositoryScope: metadata.RepositoryScope,
		})...)
		if metadata.Stage == pipeline.StageRestore {
			if err := repository.ValidateFullResticID("restore snapshot ID", metadata.SnapshotName); err != nil {
				resource.ValidationIssues = append(resource.ValidationIssues, fmt.Sprintf("restore snapshot %q is invalid: %v", metadata.SnapshotName, err))
			}
			request, err := repositorystate.ParseRestoreRequest([]byte(metadata.RestoreRequest))
			if err != nil {
				resource.ValidationIssues = append(resource.ValidationIssues, fmt.Sprintf("parse canonical restore request: %v", err))
			} else {
				expectedSource := repository.Source{Scope: repository.Scope(metadata.RepositoryScope), Namespace: namespace, PVC: metadata.SourcePVC}
				if request.RequestID != metadata.PipelineID || request.Operation != metadata.Operation || request.Source() != expectedSource || request.SnapshotID != metadata.SnapshotName {
					resource.ValidationIssues = append(resource.ValidationIssues, "canonical restore request disagrees with Job workflow metadata")
				}
			}
		}
		if metadata.Stage == pipeline.StageRepositoryCommit && metadata.RepositoryRequest != "" {
			request, err := repositorystate.ParseRequest([]byte(metadata.RepositoryRequest))
			if err != nil {
				resource.ValidationIssues = append(resource.ValidationIssues, fmt.Sprintf("parse repository commit request: %v", err))
			} else if request.Commit == nil {
				resource.ValidationIssues = append(resource.ValidationIssues, "repository commit request is missing commit")
			} else {
				resource.RepositoryScope = string(request.Commit.RepositoryScope)
				resource.RepositoryCommitID = request.Commit.CommitID
				resource.RepositoryVerificationStatus = string(request.Commit.Verification.Status)
				if request.Commit.Verification.CompletedAt != nil {
					resource.RepositoryVerificationCompletedAt = string(*request.Commit.Verification.CompletedAt)
				}
				if resource.ResticSnapshotID != request.Commit.SnapshotID {
					resource.ValidationIssues = append(resource.ValidationIssues, "repository commit metadata snapshot does not match canonical request")
				}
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
