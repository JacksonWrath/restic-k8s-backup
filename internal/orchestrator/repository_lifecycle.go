package orchestrator

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
)

func (o *Orchestrator) reconcileBackupRepository(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) (pipeline.State, restic.RunnerResult, error) {
	if o.config.DryRun {
		inspectRequest := o.repositoryRequest(state.Identity(), pvc.Namespace, repositorystate.OperationInspect)
		if err := o.runRepositoryStateJob(ctx, pvc, state.Identity(), inspectRequest, "", o.resourceName("repository-inspect", state.Identity())); err != nil {
			return state, restic.RunnerResult{}, err
		}
		initializeRequest := o.repositoryRequest(state.Identity(), pvc.Namespace, repositorystate.OperationInitialize)
		createdAt := repository.Timestamp(o.now().UTC().Format(time.RFC3339Nano))
		initializeRequest.CreatedAt = &createdAt
		if err := o.runRepositoryStateJob(ctx, pvc, state.Identity(), initializeRequest, "", o.resourceName("repository-initialize", state.Identity())); err != nil {
			return state, restic.RunnerResult{}, err
		}
		return state, restic.RunnerResult{RepositoryStatus: repositorystate.StatusRepositoryMissing, Outcome: pipeline.OutcomeNoOp}, nil
	}
	if state.Artifacts().RepositoryInspectJob == "" {
		request := o.repositoryRequest(state.Identity(), pvc.Namespace, repositorystate.OperationInspect)
		requestData, err := repositorystate.MarshalRequest(request)
		if err != nil {
			return state, restic.RunnerResult{}, err
		}
		jobName := o.resourceName("repository-inspect", state.Identity())
		if err := o.runRepositoryStateJob(ctx, pvc, state.Identity(), request, "", jobName); err != nil {
			return state, restic.RunnerResult{}, err
		}
		state = state.RepositoryJobCreated(pipeline.StageRepositoryInspect, jobName, string(requestData))
	}

	if state.Phase() == pipeline.PhaseRepositoryInspectActive {
		succeeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, state.Artifacts().RepositoryInspectJob)
		if err != nil {
			return state, restic.RunnerResult{}, err
		}
		state = state.RunnerCompleted(succeeded)
	}
	inspect, err := o.readRunnerResult(ctx, pvc.Namespace, state.Artifacts().RepositoryInspectJob, "repository-state", pipeline.StageRepositoryInspect)
	if err != nil {
		return state, restic.RunnerResult{}, err
	}
	if inspect.Outcome == pipeline.OutcomeNeedsAttention || inspect.Outcome == pipeline.OutcomeFailed {
		return state, inspect, fmt.Errorf("repository inspection for PVC %s needs attention: %s", pvc.Name, inspect.RepositoryStatus)
	}

	if inspect.RepositoryStatus != repositorystate.StatusRepositoryMissing {
		if inspect.RepositoryStatus != repositorystate.StatusInitialized && inspect.RepositoryStatus != repositorystate.StatusCommitted {
			return state, inspect, fmt.Errorf("repository inspection returned unsupported status %q", inspect.RepositoryStatus)
		}
		return state, inspect, nil
	}

	if state.Artifacts().RepositoryInitJob == "" {
		request := o.repositoryRequest(state.Identity(), pvc.Namespace, repositorystate.OperationInitialize)
		createdAt := repository.Timestamp(o.now().UTC().Format(time.RFC3339Nano))
		request.CreatedAt = &createdAt
		requestData, err := repositorystate.MarshalRequest(request)
		if err != nil {
			return state, inspect, err
		}
		jobName := o.resourceName("repository-initialize", state.Identity())
		if err := o.runRepositoryStateJob(ctx, pvc, state.Identity(), request, "", jobName); err != nil {
			return state, inspect, err
		}
		state = state.RepositoryJobCreated(pipeline.StageRepositoryInit, jobName, string(requestData))
	}
	if state.Phase() == pipeline.PhaseRepositoryInitActive {
		succeeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, state.Artifacts().RepositoryInitJob)
		if err != nil {
			return state, inspect, err
		}
		state = state.RunnerCompleted(succeeded)
	}
	initialized, err := o.readRunnerResult(ctx, pvc.Namespace, state.Artifacts().RepositoryInitJob, "repository-state", pipeline.StageRepositoryInit)
	if err != nil {
		return state, inspect, err
	}
	if initialized.Outcome != pipeline.OutcomeSucceeded || initialized.RepositoryStatus != repositorystate.StatusInitialized {
		return state, inspect, fmt.Errorf("repository initialization Job %s did not establish repository identity", state.Artifacts().RepositoryInitJob)
	}
	return state, inspect, nil
}

func validateCandidateIdentity(result restic.RunnerResult, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, scope string) error {
	if err := repository.ValidateFullResticID("candidate Restic snapshot ID", result.SnapshotID); err != nil {
		return err
	}
	if result.RepositoryScope != scope || result.Namespace != pvc.Namespace || result.PVC != pvc.Name || result.PipelineID != identity.PipelineID {
		return fmt.Errorf("candidate result identity scope=%q source=%s/%s pipeline=%q does not match expected scope=%q source=%s/%s pipeline=%q",
			result.RepositoryScope, result.Namespace, result.PVC, result.PipelineID,
			scope, pvc.Namespace, pvc.Name, identity.PipelineID)
	}
	return nil
}

func expectedHEADFromInspection(result restic.RunnerResult) (repositorystate.ExpectedHEAD, error) {
	switch result.RepositoryStatus {
	case repositorystate.StatusRepositoryMissing, repositorystate.StatusInitialized:
		return repositorystate.ExpectedHEAD{}, nil
	case repositorystate.StatusCommitted:
		commitID, hash := result.CommitID, result.CommitSHA256
		expected := repositorystate.ExpectedHEAD{Generation: result.HEADGeneration, CommitID: &commitID, CommitSHA256: &hash}
		return expected, expected.Validate()
	default:
		return repositorystate.ExpectedHEAD{}, fmt.Errorf("cannot derive expected HEAD from repository status %q", result.RepositoryStatus)
	}
}

func validateCommittedHistoryAgreement(pvc *corev1.PersistentVolumeClaim, result restic.RunnerResult, expectedScope string) []string {
	var mismatches []string
	record := durableFinalizationRecord(pvc)
	if record == nil {
		return []string{"source PVC has no durable finalization record"}
	}
	mismatches = append(mismatches, record.ValidationIssues...)
	compare := func(field, got, want string) {
		if got != want {
			mismatches = append(mismatches, fmt.Sprintf("%s is %q, expected %q", field, got, want))
		}
	}
	compare(lastAttemptOperationAnnotation, string(record.Operation), string(pipeline.OperationBackup))
	compare(lastAttemptStatusAnnotation, string(record.Status), attemptSucceeded)
	compare(lastAttemptPipelineAnnotation, record.PipelineID, result.BackupPipelineID)
	compare("repository commit backup pipeline", result.BackupPipelineID, result.CommitID)
	compare(lastBackupStatusAnnotation, record.BackupStatus, attemptSucceeded)
	compare(lastBackupRepositoryScopeAnnotation, record.RepositoryScope, expectedScope)
	compare("repository HEAD scope", result.RepositoryScope, expectedScope)
	compare("repository HEAD namespace", result.Namespace, pvc.Namespace)
	compare("repository HEAD PVC", result.PVC, pvc.Name)
	compare(lastBackupCommitAnnotation, record.CommitID, result.CommitID)
	compare(lastBackupSnapshotAnnotation, record.ResticSnapshotID, result.SnapshotID)
	compare(lastBackupAcceptanceModeAnnotation, record.AcceptanceMode, string(result.AcceptanceMode))
	compare(lastBackupSnapshotIdentityVersionAnnotation, record.SnapshotIdentityVersion, string(result.SnapshotIdentityVersion))
	compare(lastBackupVerificationStatusAnnotation, record.VerificationStatus, string(result.VerificationStatus))
	compare(lastRestoreValidationAt, record.LatestSuccessfulVerificationCompletedAt, result.LatestSuccessfulVerificationCompletedAt)
	if result.VerificationStatus == repository.VerificationSucceeded {
		compare("current commit verification completion", record.VerificationCompletedAt, result.VerificationCompletedAt)
	}
	return uniqueStrings(mismatches)
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, found := seen[value]; found {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

func (o *Orchestrator) reconcileRepositoryCommit(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, inspect, candidate restic.RunnerResult, verificationCompletedAt string) error {
	if err := validateCandidateIdentity(candidate, pvc, state.Identity(), o.config.RepositoryScope); err != nil {
		return err
	}

	if state.Artifacts().RepositoryCommitJob == "" {
		request, err := o.newCommitRequest(pvc, state, inspect, candidate, verificationCompletedAt)
		if err != nil {
			return err
		}
		requestData, err := repositorystate.MarshalRequest(request)
		if err != nil {
			return err
		}
		jobName := o.resourceName("repository-commit", state.Identity())
		if err := o.runRepositoryStateJob(ctx, pvc, state.Identity(), request, candidate.SnapshotID, jobName); err != nil {
			return err
		}
		if o.config.DryRun {
			return nil
		}
		state = state.RepositoryJobCreated(pipeline.StageRepositoryCommit, jobName, string(requestData))
	}

	if state.Phase() == pipeline.PhaseRepositoryCommitActive {
		succeeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, state.Artifacts().RepositoryCommitJob)
		if err != nil {
			return err
		}
		state = state.RunnerCompleted(succeeded)
	}
	result, err := o.readRunnerResult(ctx, pvc.Namespace, state.Artifacts().RepositoryCommitJob, "repository-state", pipeline.StageRepositoryCommit)
	if err != nil {
		return err
	}
	if state.Outcome() != pipeline.OutcomeSucceeded || result.RepositoryStatus != repositorystate.StatusCommitted {
		if persistErr := o.persistBackupAttempt(ctx, pvc, state, result, attemptNeedsAttention, false); persistErr != nil {
			return fmt.Errorf("repository commit Job %s failed and NeedsAttention could not be persisted: %w", state.Artifacts().RepositoryCommitJob, persistErr)
		}
		return fmt.Errorf("repository commit Job %s did not accept candidate %s: %s", state.Artifacts().RepositoryCommitJob, candidate.SnapshotID, result.Detail)
	}
	request, err := repositorystate.ParseRequest([]byte(state.Artifacts().RepositoryCommitRequest))
	if err != nil {
		return fmt.Errorf("parse durable repository commit request: %w", err)
	}
	if request.Commit == nil || request.Commit.SnapshotID != candidate.SnapshotID || request.Commit.CommitID != state.Identity().PipelineID ||
		result.SnapshotID != candidate.SnapshotID || result.CommitID != request.Commit.CommitID {
		return fmt.Errorf("repository commit outcome contradicts candidate, pipeline, or canonical commit request")
	}
	if err := o.persistCommittedBackup(ctx, pvc, state, result, *request.Commit); err != nil {
		return fmt.Errorf("persist repository-accepted backup before cleanup: %w", err)
	}
	if err := o.cleanupCompletedResources(ctx, pvc.Namespace, state, cleanupOptions{}); err != nil {
		return err
	}
	settings, err := o.settingsFromPVC(pvc)
	if err != nil {
		return fmt.Errorf("resolve retention policy after accepted backup: %w", err)
	}
	_, err = o.reconcileAutomaticRetention(ctx, pvc, result, settings)
	return err
}

func (o *Orchestrator) newCommitRequest(pvc *corev1.PersistentVolumeClaim, state pipeline.State, inspect, candidate restic.RunnerResult, verificationCompletedAt string) (repositorystate.Request, error) {
	expectedHEAD, err := expectedHEADFromInspection(inspect)
	if err != nil {
		return repositorystate.Request{}, err
	}
	now := repository.Timestamp(o.now().UTC().Format(time.RFC3339Nano))
	backupCompletedAt := repository.Timestamp(candidate.CompletedAt)
	if err := backupCompletedAt.Validate(); err != nil {
		return repositorystate.Request{}, fmt.Errorf("candidate backup completion time is invalid: %w", err)
	}
	if accepted, _ := time.Parse(time.RFC3339Nano, string(now)); accepted.Before(mustParseRepositoryTimestamp(backupCompletedAt)) {
		now = backupCompletedAt
	}
	verification := repository.CommitVerification{Status: repository.VerificationNotRequired}
	if verificationCompletedAt != "" {
		verification.Status = repository.VerificationSucceeded
		completedAt := repository.Timestamp(verificationCompletedAt)
		if err := completedAt.Validate(); err != nil {
			return repositorystate.Request{}, fmt.Errorf("verification completion time is invalid: %w", err)
		}
		if mustParseRepositoryTimestamp(completedAt).Before(mustParseRepositoryTimestamp(backupCompletedAt)) {
			return repositorystate.Request{}, fmt.Errorf("verification completion precedes candidate backup completion")
		}
		if mustParseRepositoryTimestamp(completedAt).After(mustParseRepositoryTimestamp(now)) {
			now = completedAt
		}
		verification.CompletedAt = &completedAt
	}
	pipelineID := state.Identity().PipelineID
	commit := repository.Commit{
		Version: repository.RecordVersion, RepositoryScope: repository.Scope(o.config.RepositoryScope),
		Namespace: pvc.Namespace, PVC: pvc.Name, CommitID: pipelineID, BackupPipelineID: &pipelineID,
		AcceptanceMode: repository.AcceptancePipelinePolicy, SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1,
		SnapshotID: candidate.SnapshotID, BackupCompletedAt: backupCompletedAt, AcceptedAt: now,
		Verification: verification,
	}
	request := o.repositoryRequest(state.Identity(), pvc.Namespace, repositorystate.OperationCommit)
	request.Commit, request.ExpectedHEAD = &commit, &expectedHEAD
	if err := request.Validate(); err != nil {
		return repositorystate.Request{}, err
	}
	return request, nil
}

func mustParseRepositoryTimestamp(value repository.Timestamp) time.Time {
	parsed, _ := time.Parse(time.RFC3339Nano, string(value))
	return parsed
}
