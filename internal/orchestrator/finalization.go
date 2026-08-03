package orchestrator

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
)

const (
	attemptSucceeded              = string(pipeline.FinalizationSucceeded)
	attemptFailed                 = string(pipeline.FinalizationFailed)
	attemptVerificationFailed     = string(pipeline.FinalizationVerificationFailed)
	attemptBootstrapRequired      = string(pipeline.FinalizationBootstrapRequired)
	attemptSafetyLockRejected     = string(pipeline.FinalizationSafetyLockRejected)
	attemptRepositoryMissing      = string(pipeline.FinalizationRepositoryMissing)
	attemptRepositoryStateMissing = string(pipeline.FinalizationRepositoryStateMissing)
	attemptNeedsAttention         = string(pipeline.FinalizationNeedsAttention)
)

func (o *Orchestrator) persistBackupAttempt(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, result restic.RunnerResult, status string, verified bool) error {
	if o.config.DryRun {
		return nil
	}
	now := o.now().Format(time.RFC3339)
	annotations := map[string]string{
		lastAttemptAtAnnotation:        now,
		lastAttemptStatusAnnotation:    status,
		lastAttemptOperationAnnotation: string(pipeline.OperationBackup),
		lastAttemptPipelineAnnotation:  state.Identity().PipelineID,
	}
	if status == attemptSucceeded {
		if result.SnapshotID == "" {
			return fmt.Errorf("refuse to finalize backup without an exact Restic snapshot ID")
		}
		runID := o.config.CurrentJobName
		if runID == "" {
			runID = state.Identity().PipelineID
		}
		annotations[lastBackupRunAnnotation] = runID
		annotations[lastBackupAtAnnotation] = now
		annotations[lastBackupStatusAnnotation] = attemptSucceeded
		annotations[lastBackupSnapshotAnnotation] = result.SnapshotID
		if verified {
			annotations[lastRestoreValidationAt] = now
		}
	}
	if err := o.kubeClient.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, annotations); err != nil {
		return fmt.Errorf("patch source PVC %s: %w", pvc.Name, err)
	}
	return nil
}

func (o *Orchestrator) persistValidatedRestoreAttempt(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, request repositorystate.RestoreRequest) error {
	if o.config.DryRun {
		return nil
	}
	now := o.now().UTC().Format(time.RFC3339Nano)
	canonical, err := repositorystate.MarshalRestoreRequest(request)
	if err != nil {
		return err
	}
	if state.Identity().PipelineID != request.RequestID || state.Identity().Operation != request.Operation {
		return fmt.Errorf("restore state does not match canonical request")
	}
	if err := o.validatePendingRestoreRequest(pvc, state.Identity(), request); err != nil {
		return err
	}
	expected := map[string]*string{restoreRequestAnnotation: ptr(string(canonical)), restoreRequestIDAnnotation: ptr(request.RequestID)}
	if request.Operation == pipeline.OperationRestore {
		expected[restoreTriggerAnnotation] = ptr(request.RequestedSelector)
	}
	set := map[string]string{
		lastAttemptAtAnnotation: now, lastAttemptStatusAnnotation: attemptSucceeded,
		lastAttemptOperationAnnotation: string(request.Operation), lastAttemptPipelineAnnotation: request.RequestID,
		lastRestoreRequestIDAnnotation: request.RequestID, lastRestoreOperationAnnotation: string(request.Operation),
		lastRestoreSelectionKindAnnotation: string(request.SelectorKind), lastRestoreRepositoryScopeAnnotation: string(request.RepositoryScope),
		lastRestoreRepositoryIDAnnotation: request.RepositoryID, lastRestoreHEADGenerationAnnotation: strconv.FormatUint(request.HEADGeneration, 10),
		lastRestoreCommitAnnotation: request.CommitID, lastRestoreCommitSHA256Annotation: request.CommitSHA256,
		lastRestoreHEADSnapshotAnnotation: request.HEADSnapshotID, lastRestoreSnapshotAnnotation: request.SnapshotID,
		lastRestoreStatusAnnotation: attemptSucceeded, lastRestoreTimestampAnnotation: now,
	}
	_, err = o.kubeClient.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, expected, set,
		restoreRequestAnnotation, restoreRequestIDAnnotation, restoreTriggerAnnotation, lastRestoreErrorAnnotation)
	if err != nil {
		return fmt.Errorf("exactly finalize successful restore: %w", err)
	}
	return nil
}

func (o *Orchestrator) persistRestoreSelectionAttempt(ctx context.Context, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, status string) error {
	if o.config.DryRun {
		return nil
	}
	if !pipeline.IsRestoreOperation(identity.Operation) || identity.PipelineID == "" {
		return fmt.Errorf("restore selection outcome requires an exact restore pipeline identity")
	}
	set := map[string]string{
		lastAttemptAtAnnotation: o.now().UTC().Format(time.RFC3339Nano), lastAttemptStatusAnnotation: status,
		lastAttemptOperationAnnotation: string(identity.Operation), lastAttemptPipelineAnnotation: identity.PipelineID,
	}
	expected := map[string]*string{restoreRequestAnnotation: nil, restoreRequestIDAnnotation: annotationExpectation(pvc.Annotations, restoreRequestIDAnnotation)}
	if identity.Operation == pipeline.OperationRestore {
		expected[restoreTriggerAnnotation] = annotationExpectation(pvc.Annotations, restoreTriggerAnnotation)
	} else {
		expected[restoreTriggerAnnotation] = nil
	}
	if _, err := o.kubeClient.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, expected, set); err != nil {
		return fmt.Errorf("exactly project restore selection outcome: %w", err)
	}
	return nil
}

func (o *Orchestrator) persistRestoreFailure(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, result restic.RunnerResult, detail string) error {
	if o.config.DryRun {
		return nil
	}
	request, err := repositorystate.ParseRestoreRequest([]byte(pvc.Annotations[restoreRequestAnnotation]))
	if err != nil {
		return fmt.Errorf("parse pending restore request: %w", err)
	}
	if request.RequestID != state.Identity().PipelineID || request.Operation != state.Identity().Operation {
		return fmt.Errorf("pending restore request does not match failed restore pipeline")
	}
	if err := o.validatePendingRestoreRequest(pvc, state.Identity(), request); err != nil {
		return err
	}
	if result.SnapshotID != "" && result.SnapshotID != request.SnapshotID {
		return fmt.Errorf("failed restore result snapshot %q disagrees with pending request %q", result.SnapshotID, request.SnapshotID)
	}
	now := o.now().UTC().Format(time.RFC3339Nano)
	detail = printableRestoreError(detail)
	set := map[string]string{
		lastAttemptAtAnnotation: now, lastAttemptStatusAnnotation: attemptFailed,
		lastAttemptOperationAnnotation: string(request.Operation), lastAttemptPipelineAnnotation: request.RequestID,
		lastRestoreRequestIDAnnotation: request.RequestID, lastRestoreOperationAnnotation: string(request.Operation),
		lastRestoreSelectionKindAnnotation: string(request.SelectorKind), lastRestoreRepositoryScopeAnnotation: string(request.RepositoryScope),
		lastRestoreRepositoryIDAnnotation: request.RepositoryID, lastRestoreHEADGenerationAnnotation: strconv.FormatUint(request.HEADGeneration, 10),
		lastRestoreCommitAnnotation: request.CommitID, lastRestoreCommitSHA256Annotation: request.CommitSHA256,
		lastRestoreHEADSnapshotAnnotation: request.HEADSnapshotID, lastRestoreSnapshotAnnotation: request.SnapshotID,
		lastRestoreStatusAnnotation: attemptFailed, lastRestoreTimestampAnnotation: now, lastRestoreErrorAnnotation: detail,
	}
	expected := map[string]*string{
		restoreRequestAnnotation:   ptr(pvc.Annotations[restoreRequestAnnotation]),
		restoreRequestIDAnnotation: ptr(request.RequestID),
	}
	if request.Operation == pipeline.OperationRestore {
		expected[restoreTriggerAnnotation] = ptr(request.RequestedSelector)
	} else {
		expected[restoreTriggerAnnotation] = nil
	}
	if _, err := o.kubeClient.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, expected, set); err != nil {
		return fmt.Errorf("exactly project failed restore: %w", err)
	}
	return nil
}

func printableRestoreError(detail string) string {
	detail = strings.TrimSpace(detail)
	var builder strings.Builder
	for _, character := range detail {
		if unicode.IsControl(character) {
			character = ' '
		}
		if builder.Len()+len(string(character)) > 1024 {
			break
		}
		builder.WriteRune(character)
	}
	detail = strings.TrimSpace(builder.String())
	if detail == "" {
		return "restore runner failed without an inspectable error"
	}
	return detail
}

func (o *Orchestrator) persistCommittedBackup(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, result restic.RunnerResult, commit repository.Commit) error {
	if o.config.DryRun {
		return nil
	}
	if err := commit.Validate(); err != nil {
		return fmt.Errorf("refuse PVC finalization with invalid repository commit: %w", err)
	}
	if err := repository.ValidateFullResticID("repository commit result repository ID", result.RepositoryID); err != nil {
		return err
	}
	if err := repository.ValidateFullResticID("repository commit result SHA-256", result.CommitSHA256); err != nil {
		return err
	}
	commitHash, err := repository.HashCommit(commit)
	if err != nil {
		return fmt.Errorf("hash repository commit before PVC finalization: %w", err)
	}
	if result.CommitSHA256 != commitHash {
		return fmt.Errorf("refuse PVC finalization because repository commit hash does not match canonical request")
	}
	if result.HEADGeneration == 0 {
		return fmt.Errorf("refuse PVC finalization without a positive repository HEAD generation")
	}
	verificationCompletedAt := ""
	if commit.Verification.CompletedAt != nil {
		verificationCompletedAt = string(*commit.Verification.CompletedAt)
	}
	if commit.AcceptanceMode != repository.AcceptancePipelinePolicy || commit.SnapshotIdentityVersion != repository.SnapshotIdentityTypedV1 ||
		commit.BackupPipelineID == nil || *commit.BackupPipelineID != state.Identity().PipelineID || commit.CommitID != state.Identity().PipelineID ||
		commit.SnapshotID != result.SnapshotID || result.CommitID != commit.CommitID || string(commit.RepositoryScope) != o.config.RepositoryScope ||
		commit.Namespace != pvc.Namespace || commit.PVC != pvc.Name || result.RepositoryScope != string(commit.RepositoryScope) ||
		result.Namespace != commit.Namespace || result.PVC != commit.PVC || result.BackupPipelineID != state.Identity().PipelineID ||
		result.AcceptanceMode != commit.AcceptanceMode || result.SnapshotIdentityVersion != commit.SnapshotIdentityVersion ||
		result.VerificationStatus != commit.Verification.Status || result.VerificationCompletedAt != verificationCompletedAt {
		return fmt.Errorf("refuse PVC finalization because repository commit proof does not match the pipeline and source")
	}
	if commit.Verification.Status == repository.VerificationSucceeded &&
		(result.LatestSuccessfulVerificationCommitID != commit.CommitID || result.LatestSuccessfulVerificationCompletedAt != verificationCompletedAt) {
		return fmt.Errorf("refuse PVC finalization because repository HEAD verification proof does not match the verified commit")
	}
	now := o.now().UTC().Format(time.RFC3339Nano)
	runID := o.config.CurrentJobName
	if runID == "" {
		runID = state.Identity().PipelineID
	}
	annotations := map[string]string{
		lastAttemptAtAnnotation: now, lastAttemptStatusAnnotation: attemptSucceeded,
		lastAttemptOperationAnnotation: string(pipeline.OperationBackup), lastAttemptPipelineAnnotation: state.Identity().PipelineID,
		lastBackupRunAnnotation: runID, lastBackupAtAnnotation: now, lastBackupStatusAnnotation: attemptSucceeded,
		lastBackupRepositoryScopeAnnotation: string(commit.RepositoryScope), lastBackupCommitAnnotation: commit.CommitID,
		lastBackupSnapshotAnnotation: commit.SnapshotID, lastBackupAcceptanceModeAnnotation: string(commit.AcceptanceMode),
		lastBackupSnapshotIdentityVersionAnnotation: string(commit.SnapshotIdentityVersion),
		lastBackupVerificationStatusAnnotation:      string(commit.Verification.Status),
	}
	remove := []string(nil)
	if result.LatestSuccessfulVerificationCompletedAt != "" {
		annotations[lastRestoreValidationAt] = result.LatestSuccessfulVerificationCompletedAt
	} else {
		remove = append(remove, lastRestoreValidationAt)
	}
	if err := o.kubeClient.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, annotations, remove...); err != nil {
		return fmt.Errorf("patch source PVC %s: %w", pvc.Name, err)
	}
	return nil
}

func (o *Orchestrator) persistBootstrapProbeAttempt(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, status string) error {
	if o.config.DryRun {
		return nil
	}
	if state.Identity().Operation != pipeline.OperationBootstrapProbe {
		return fmt.Errorf("refuse to finalize bootstrap probe for operation %q", state.Identity().Operation)
	}
	annotations := map[string]string{
		lastAttemptAtAnnotation:        o.now().Format(time.RFC3339),
		lastAttemptStatusAnnotation:    status,
		lastAttemptOperationAnnotation: string(pipeline.OperationBootstrapProbe),
		lastAttemptPipelineAnnotation:  state.Identity().PipelineID,
	}
	if err := o.kubeClient.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, annotations); err != nil {
		return fmt.Errorf("patch source PVC %s: %w", pvc.Name, err)
	}
	return nil
}
