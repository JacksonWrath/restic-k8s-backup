package restic

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
)

const ProtocolVersion = 1

type ExitCode int32

const (
	ExitCodeUnknown                  ExitCode = -1
	ExitCodeSuccess                  ExitCode = 0
	ExitCodeFailure                  ExitCode = 1
	ExitCodeRepositoryExistsEmpty    ExitCode = 10
	ExitCodeRepositoryExistsNotEmpty ExitCode = 11
	ExitCodeVerificationMismatch     ExitCode = 42
)

type RunnerResult struct {
	Version                                 int                                 `json:"version"`
	Stage                                   pipeline.Stage                      `json:"stage"`
	Outcome                                 pipeline.Outcome                    `json:"outcome"`
	ExitCode                                ExitCode                            `json:"-"`
	SnapshotID                              string                              `json:"snapshotId,omitempty"`
	HEADSnapshotID                          string                              `json:"headSnapshotId,omitempty"`
	RestoreSelectorKind                     repositorystate.RestoreSelectorKind `json:"restoreSelectorKind,omitempty"`
	RequestedSelector                       string                              `json:"requestedSelector,omitempty"`
	RepositoryScope                         string                              `json:"repositoryScope,omitempty"`
	Namespace                               string                              `json:"namespace,omitempty"`
	PVC                                     string                              `json:"pvc,omitempty"`
	PipelineID                              string                              `json:"pipelineId,omitempty"`
	CompletedAt                             string                              `json:"completedAt,omitempty"`
	ProbeStatus                             BootstrapProbeStatus                `json:"probeStatus,omitempty"`
	Detail                                  string                              `json:"detail,omitempty"`
	RepositoryStatus                        repositorystate.Status              `json:"repositoryStatus,omitempty"`
	RepositoryID                            string                              `json:"repositoryId,omitempty"`
	CommitID                                string                              `json:"commitId,omitempty"`
	HEADGeneration                          uint64                              `json:"headGeneration,omitempty"`
	CommitSHA256                            string                              `json:"commitSha256,omitempty"`
	BackupPipelineID                        string                              `json:"backupPipelineId,omitempty"`
	AcceptanceMode                          repository.AcceptanceMode           `json:"acceptanceMode,omitempty"`
	SnapshotIdentityVersion                 repository.SnapshotIdentityVersion  `json:"snapshotIdentityVersion,omitempty"`
	VerificationStatus                      repository.VerificationStatus       `json:"verificationStatus,omitempty"`
	VerificationCompletedAt                 string                              `json:"verificationCompletedAt,omitempty"`
	LatestSuccessfulVerificationCommitID    string                              `json:"latestSuccessfulVerificationCommitId,omitempty"`
	LatestSuccessfulVerificationCompletedAt string                              `json:"latestSuccessfulVerificationCompletedAt,omitempty"`
	MaintenanceState                        repositorystate.MaintenanceState    `json:"maintenanceState,omitempty"`
	MaintenanceID                           repository.MaintenanceID            `json:"maintenanceId,omitempty"`
	MaintenanceAttempt                      int                                 `json:"maintenanceAttempt,omitempty"`
	RetentionStartedAt                      string                              `json:"retentionStartedAt,omitempty"`
	RetentionPolicy                         *repository.RetentionPolicy         `json:"retentionPolicy,omitempty"`
	IntentSHA256                            string                              `json:"intentSha256,omitempty"`
	RetentionResultSHA256                   string                              `json:"retentionResultSha256,omitempty"`
	PriorAttemptResultSHA256                string                              `json:"priorAttemptResultSha256,omitempty"`
	RetentionStatus                         repository.RetentionResultStatus    `json:"retentionStatus,omitempty"`
	RetentionCompletedAt                    string                              `json:"retentionCompletedAt,omitempty"`
	RetentionError                          string                              `json:"retentionError,omitempty"`
	PostHEADGeneration                      uint64                              `json:"postHeadGeneration,omitempty"`
	PostCommitSHA256                        string                              `json:"postCommitSha256,omitempty"`
	PostSnapshotID                          string                              `json:"postSnapshotId,omitempty"`
	HEADSnapshotRediscovered                *bool                               `json:"headSnapshotRediscovered,omitempty"`
}

type BootstrapProbeStatus string

const (
	BootstrapProbeUnknown            BootstrapProbeStatus = ""
	BootstrapProbeRepositoryMissing  BootstrapProbeStatus = "repository-missing"
	BootstrapProbeEligible           BootstrapProbeStatus = "eligible"
	BootstrapProbeSafetyLockRejected BootstrapProbeStatus = "safety-lock-rejected"
	BootstrapProbeFailed             BootstrapProbeStatus = "failed"
)

func ResultFromExitCode(code ExitCode) RunnerResult {
	result := RunnerResult{ExitCode: code, Outcome: pipeline.OutcomeFailed}
	switch code {
	case ExitCodeSuccess:
		result.Outcome = pipeline.OutcomeSucceeded
	case ExitCodeRepositoryExistsEmpty, ExitCodeRepositoryExistsNotEmpty:
		result.Outcome = pipeline.OutcomeNeedsAttention
	case ExitCodeUnknown:
		result.Outcome = pipeline.OutcomeUnknown
	}
	return result
}

func ResultFromTermination(stage pipeline.Stage, code ExitCode, message string) (RunnerResult, error) {
	contract, supported := contractForStage(stage)
	if !supported {
		return RunnerResult{}, fmt.Errorf("unsupported runner result stage %q", stage)
	}
	result := ResultFromExitCode(code)
	result.Stage = stage
	message = strings.TrimSpace(message)
	if message == "" {
		if code == ExitCodeSuccess {
			return result, fmt.Errorf("runner succeeded without a structured termination result")
		}
		if contract.repositoryState {
			return RunnerResult{}, fmt.Errorf("repository-state runner failed without a structured termination result")
		}
		return result, nil
	}

	decoded, err := decodeStrictRunnerResult([]byte(message))
	if err != nil {
		if code != ExitCodeSuccess && stage != pipeline.StageBootstrapProbe && !contract.repositoryState {
			fallback := ResultFromExitCode(code)
			fallback.Stage = stage
			return fallback, nil
		}
		return RunnerResult{}, err
	}
	result = decoded
	result.ExitCode = code
	if result.Version != ProtocolVersion {
		return RunnerResult{}, fmt.Errorf("unsupported runner result protocol version %d", result.Version)
	}
	if result.Stage != stage {
		return RunnerResult{}, fmt.Errorf("runner result stage %q does not match expected stage %q", result.Stage, stage)
	}
	if stage == pipeline.StageBootstrapProbe {
		if err := validateBootstrapProbeResult(code, result); err != nil {
			return RunnerResult{}, err
		}
		return result, nil
	}
	if contract.repositoryState {
		if err := validateRepositoryStateResult(code, result); err != nil {
			return RunnerResult{}, err
		}
		return result, nil
	}
	if stage == pipeline.StageRestore {
		if code == ExitCodeSuccess {
			if result.Outcome != pipeline.OutcomeSucceeded {
				return RunnerResult{}, fmt.Errorf("restore runner success conflicts with outcome %q", result.Outcome)
			}
		} else if result.Outcome != pipeline.OutcomeFailed && result.Outcome != pipeline.OutcomeNeedsAttention {
			return RunnerResult{}, fmt.Errorf("restore runner failure conflicts with outcome %q", result.Outcome)
		}
		if result.SnapshotID == "" {
			return RunnerResult{}, fmt.Errorf("runner result for stage %q is missing the exact Restic snapshot ID", stage)
		}
		if err := repository.ValidateFullResticID("restore result snapshot ID", result.SnapshotID); err != nil {
			return RunnerResult{}, err
		}
		return result, nil
	}
	if code != ExitCodeSuccess || result.Outcome != pipeline.OutcomeSucceeded {
		return RunnerResult{}, fmt.Errorf("structured runner success conflicts with exit code %d and outcome %q", code, result.Outcome)
	}
	if contract.requiresSnapshotResult && result.SnapshotID == "" {
		return RunnerResult{}, fmt.Errorf("runner result for stage %q is missing the exact Restic snapshot ID", stage)
	}
	if stage == pipeline.StageBackup || stage == pipeline.StageVerification {
		if err := repository.ValidateFullResticID("candidate Restic snapshot ID", result.SnapshotID); err != nil {
			return RunnerResult{}, err
		}
		if err := (repository.Source{Scope: repository.Scope(result.RepositoryScope), Namespace: result.Namespace, PVC: result.PVC}).Validate(); err != nil {
			return RunnerResult{}, fmt.Errorf("invalid candidate snapshot identity: %w", err)
		}
		if err := repository.ValidatePipelineID(result.PipelineID); err != nil {
			return RunnerResult{}, fmt.Errorf("invalid candidate snapshot pipeline identity: %w", err)
		}
		if err := repository.Timestamp(result.CompletedAt).Validate(); err != nil {
			return RunnerResult{}, fmt.Errorf("invalid candidate stage completion time: %w", err)
		}
	}
	return result, nil
}

func decodeStrictRunnerResult(data []byte) (RunnerResult, error) {
	if err := rejectDuplicateResultFields(data); err != nil {
		return RunnerResult{}, err
	}
	var result RunnerResult
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil {
		return RunnerResult{}, fmt.Errorf("decode runner termination result: %w", err)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return RunnerResult{}, fmt.Errorf("runner termination result contains trailing JSON")
		}
		return RunnerResult{}, fmt.Errorf("decode trailing runner termination data: %w", err)
	}
	return result, nil
}

func rejectDuplicateResultFields(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	token, err := decoder.Token()
	if err != nil {
		return fmt.Errorf("decode runner termination result: %w", err)
	}
	if delimiter, ok := token.(json.Delim); !ok || delimiter != '{' {
		return fmt.Errorf("runner termination result must be a JSON object")
	}
	seen := make(map[string]struct{})
	for decoder.More() {
		fieldToken, err := decoder.Token()
		if err != nil {
			return fmt.Errorf("decode runner termination result field: %w", err)
		}
		field, ok := fieldToken.(string)
		if !ok {
			return fmt.Errorf("runner termination result field name is not a string")
		}
		if _, found := seen[field]; found {
			return fmt.Errorf("runner termination result contains duplicate field %q", field)
		}
		seen[field] = struct{}{}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return fmt.Errorf("decode runner termination result field %q: %w", field, err)
		}
	}
	if _, err := decoder.Token(); err != nil {
		return fmt.Errorf("decode runner termination result object: %w", err)
	}
	return nil
}

func validateRepositoryStateResult(code ExitCode, result RunnerResult) error {
	if result.ProbeStatus != "" {
		return fmt.Errorf("repository-state result must not contain bootstrap probe status")
	}
	success := code == ExitCodeSuccess
	switch result.RepositoryStatus {
	case repositorystate.StatusRepositoryMissing:
		if (result.Stage != pipeline.StageRepositoryInspect && result.Stage != pipeline.StageRepositoryRestoreResolve && result.Stage != pipeline.StageRepositoryRestoreValidate) || !success || result.Outcome != pipeline.OutcomeNoOp {
			return fmt.Errorf("repository-missing result conflicts with stage, exit code, or outcome")
		}
		if hasRepositoryProof(result) || result.Detail != "" {
			return fmt.Errorf("repository-missing result contains unexpected repository proof")
		}
	case repositorystate.StatusInitialized:
		if !success || result.Outcome != pipeline.OutcomeSucceeded || (result.Stage != pipeline.StageRepositoryInspect && result.Stage != pipeline.StageRepositoryInit) {
			return fmt.Errorf("initialized result conflicts with stage, exit code, or outcome")
		}
		if err := repository.ValidateFullResticID("Restic repository ID", result.RepositoryID); err != nil {
			return err
		}
		if result.CommitID != "" || result.SnapshotID != "" || result.HEADGeneration != 0 || result.CommitSHA256 != "" || hasMaintenanceProof(result) || result.Detail != "" {
			return fmt.Errorf("initialized result contains unexpected commit or maintenance proof")
		}
	case repositorystate.StatusCommitted:
		if !success || result.Outcome != pipeline.OutcomeSucceeded || (result.Stage != pipeline.StageRepositoryInspect && result.Stage != pipeline.StageRepositoryCommit && result.Stage != pipeline.StageRetention) {
			return fmt.Errorf("committed result conflicts with stage, exit code, or outcome")
		}
		if err := validateCommittedRepositoryResult(result); err != nil {
			return err
		}
		if result.Stage == pipeline.StageRepositoryCommit && hasMaintenanceProof(result) {
			return fmt.Errorf("repository commit result contains unexpected maintenance status")
		}
		if result.Stage == pipeline.StageRepositoryInspect || result.Stage == pipeline.StageRetention {
			if err := validateInspectedMaintenance(result); err != nil {
				return err
			}
		}
		if result.Detail != "" {
			return fmt.Errorf("committed result contains unexpected detail")
		}
	case repositorystate.StatusRetentionIncomplete:
		if !success || result.Outcome != pipeline.OutcomeNoOp || result.Stage != pipeline.StageRetention || result.RetentionStatus != "" || result.Detail != "" {
			return fmt.Errorf("retention-incomplete result conflicts with stage, exit code, outcome, or terminal fields")
		}
		if err := validateCommittedRepositoryResult(result); err != nil {
			return err
		}
		return validateRetentionIdentity(result, true)
	case repositorystate.StatusRetentionSucceeded:
		if !success || result.Outcome != pipeline.OutcomeSucceeded || result.Stage != pipeline.StageRetention || result.RetentionStatus != repository.RetentionSucceeded || result.RetentionError != "" || result.Detail != "" {
			return fmt.Errorf("retention-succeeded result conflicts with terminal proof")
		}
		if err := validateCommittedRepositoryResult(result); err != nil {
			return err
		}
		if err := validateRetentionIdentity(result, true); err != nil {
			return err
		}
		if err := validateRetentionExecutionInput(result); err != nil {
			return err
		}
		if err := repository.Timestamp(result.RetentionCompletedAt).Validate(); err != nil || result.PostHEADGeneration != result.HEADGeneration || result.PostCommitSHA256 != result.CommitSHA256 || result.PostSnapshotID != result.SnapshotID || result.HEADSnapshotRediscovered == nil || !*result.HEADSnapshotRediscovered {
			return fmt.Errorf("retention-succeeded result requires exact completion and rediscovered HEAD proof")
		}
	case repositorystate.StatusRetentionFailed:
		if success || result.Outcome != pipeline.OutcomeFailed || result.Stage != pipeline.StageRetention || result.RetentionStatus != repository.RetentionFailed || strings.TrimSpace(result.RetentionError) == "" || result.Detail != "" {
			return fmt.Errorf("retention-failed result conflicts with terminal proof")
		}
		if err := validateCommittedRepositoryResult(result); err != nil {
			return err
		}
		if err := validateRetentionIdentity(result, true); err != nil {
			return err
		}
		if err := validateRetentionExecutionInput(result); err != nil {
			return err
		}
		if err := repository.Timestamp(result.RetentionCompletedAt).Validate(); err != nil {
			return fmt.Errorf("retention-failed result requires canonical completion time")
		}
	case repositorystate.StatusRetentionPlanRejected:
		if success || result.Outcome != pipeline.OutcomeNeedsAttention || result.Stage != pipeline.StageRetention || strings.TrimSpace(result.Detail) == "" {
			return fmt.Errorf("retention-plan-rejected result conflicts with exit code, outcome, or detail")
		}
		if err := validateRetentionIdentity(result, false); err != nil {
			return err
		}
	case repositorystate.StatusRepositoryStateMissing:
		if (result.Stage != pipeline.StageRepositoryInspect && result.Stage != pipeline.StageRepositoryRestoreResolve && result.Stage != pipeline.StageRepositoryRestoreValidate) || success || result.Outcome != pipeline.OutcomeNeedsAttention {
			return fmt.Errorf("repository attention result conflicts with stage, exit code, or outcome")
		}
		if hasRepositoryProof(result) || result.Detail != "" {
			return fmt.Errorf("repository attention result contains unexpected repository proof")
		}
	case repositorystate.StatusRestoreResolved, repositorystate.StatusRestoreValidated:
		wantStage := pipeline.StageRepositoryRestoreResolve
		if result.RepositoryStatus == repositorystate.StatusRestoreValidated {
			wantStage = pipeline.StageRepositoryRestoreValidate
		}
		if !success || result.Outcome != pipeline.OutcomeSucceeded || result.Stage != wantStage || result.Detail != "" {
			return fmt.Errorf("restore proof result conflicts with stage, exit code, outcome, or detail")
		}
		if err := validateRestoreRepositoryProof(result); err != nil {
			return err
		}
	case repositorystate.StatusRestoreSnapshotMissing, repositorystate.StatusRestoreSelectorAmbiguous, repositorystate.StatusRestoreValidationFailed:
		if success || result.Outcome != pipeline.OutcomeNeedsAttention || strings.TrimSpace(result.Detail) == "" ||
			(result.RepositoryStatus == repositorystate.StatusRestoreValidationFailed && result.Stage != pipeline.StageRepositoryRestoreValidate) ||
			(result.RepositoryStatus != repositorystate.StatusRestoreValidationFailed && result.Stage != pipeline.StageRepositoryRestoreResolve) {
			return fmt.Errorf("restore attention result conflicts with stage, exit code, outcome, or detail")
		}
		if err := validateRestoreSelectorKind(result.RestoreSelectorKind, result.RequestedSelector); err != nil {
			return err
		}
		if hasRepositoryProof(result) {
			return fmt.Errorf("restore attention result contains unexpected repository proof")
		}
	case repositorystate.StatusContradictory, repositorystate.StatusRetentionContradictory:
		if success || result.Outcome != pipeline.OutcomeNeedsAttention || strings.TrimSpace(result.Detail) == "" {
			return fmt.Errorf("contradictory repository result conflicts with exit code, outcome, or detail")
		}
		if hasRepositoryProof(result) {
			return fmt.Errorf("contradictory repository result contains unexpected repository proof")
		}
	default:
		return fmt.Errorf("unsupported repository-state result status %q", result.RepositoryStatus)
	}
	return nil
}

func validateRestoreRepositoryProof(result RunnerResult) error {
	if err := (repository.Source{Scope: repository.Scope(result.RepositoryScope), Namespace: result.Namespace, PVC: result.PVC}).Validate(); err != nil {
		return fmt.Errorf("invalid restore repository source: %w", err)
	}
	if err := repository.ValidateFullResticID("restore repository ID", result.RepositoryID); err != nil {
		return err
	}
	if result.HEADGeneration == 0 || !lowerHex64(result.CommitSHA256) {
		return fmt.Errorf("restore proof requires HEAD generation and canonical commit SHA-256")
	}
	if err := repository.ValidateCommitID(result.CommitID); err != nil {
		return err
	}
	if err := repository.ValidateFullResticID("restore HEAD snapshot ID", result.HEADSnapshotID); err != nil {
		return err
	}
	if err := repository.ValidateFullResticID("restore selected snapshot ID", result.SnapshotID); err != nil {
		return err
	}
	if err := validateRestoreSelectorKind(result.RestoreSelectorKind, result.RequestedSelector); err != nil {
		return err
	}
	if result.RestoreSelectorKind == repositorystate.RestoreSelectorHEAD && result.HEADSnapshotID != result.SnapshotID {
		return fmt.Errorf("HEAD restore proof must select the HEAD snapshot")
	}
	if result.RestoreSelectorKind == repositorystate.RestoreSelectorExplicitSnapshot && !strings.HasPrefix(result.SnapshotID, result.RequestedSelector) {
		return fmt.Errorf("explicit restore proof does not match the original hexadecimal selector")
	}
	if result.PipelineID != "" || result.CompletedAt != "" || result.BackupPipelineID != "" || result.AcceptanceMode != "" || result.SnapshotIdentityVersion != "" ||
		result.VerificationStatus != "" || result.VerificationCompletedAt != "" || result.LatestSuccessfulVerificationCommitID != "" ||
		result.LatestSuccessfulVerificationCompletedAt != "" || hasMaintenanceProof(result) {
		return fmt.Errorf("restore proof contains unrelated backup or maintenance fields")
	}
	return nil
}

func validateRestoreSelectorKind(kind repositorystate.RestoreSelectorKind, selector string) error {
	if kind == repositorystate.RestoreSelectorHEAD && selector == "latest" {
		return nil
	}
	if kind == repositorystate.RestoreSelectorExplicitSnapshot && selector != "" && len(selector) <= 64 {
		for _, character := range selector {
			if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
				return fmt.Errorf("restore selector is not lowercase hexadecimal")
			}
		}
		return nil
	}
	return fmt.Errorf("restore selector kind and original selector are invalid")
}

func validateRetentionExecutionInput(result RunnerResult) error {
	if err := repository.Timestamp(result.RetentionStartedAt).Validate(); err != nil {
		return fmt.Errorf("terminal retention result requires canonical start time: %w", err)
	}
	if result.RetentionPolicy == nil {
		return fmt.Errorf("terminal retention result requires resolved policy")
	}
	if err := result.RetentionPolicy.Validate(); err != nil {
		return fmt.Errorf("terminal retention result has invalid resolved policy: %w", err)
	}
	if result.MaintenanceState != "" || result.RetentionResultSHA256 != "" || result.PriorAttemptResultSHA256 != "" {
		return fmt.Errorf("terminal retention result contains discovery-only fields")
	}
	return nil
}

func validateCommittedRepositoryResult(result RunnerResult) error {
	if err := (repository.Source{Scope: repository.Scope(result.RepositoryScope), Namespace: result.Namespace, PVC: result.PVC}).Validate(); err != nil {
		return fmt.Errorf("invalid committed repository source: %w", err)
	}
	if err := repository.ValidateFullResticID("Restic repository ID", result.RepositoryID); err != nil {
		return err
	}
	if err := repository.ValidateCommitID(result.CommitID); err != nil {
		return err
	}
	if err := repository.ValidateFullResticID("Restic snapshot ID", result.SnapshotID); err != nil {
		return err
	}
	if result.HEADGeneration == 0 || !lowerHex64(result.CommitSHA256) {
		return fmt.Errorf("committed repository result requires HEAD generation and canonical commit SHA-256")
	}
	if result.BackupPipelineID != result.CommitID {
		return fmt.Errorf("normal committed repository result backup pipeline ID %q must equal commit ID %q", result.BackupPipelineID, result.CommitID)
	}
	if err := repository.ValidatePipelineID(result.BackupPipelineID); err != nil {
		return fmt.Errorf("invalid normal commit backup pipeline ID: %w", err)
	}
	if result.AcceptanceMode != repository.AcceptancePipelinePolicy {
		return fmt.Errorf("committed repository result requires acceptance mode %q", repository.AcceptancePipelinePolicy)
	}
	if result.SnapshotIdentityVersion != repository.SnapshotIdentityTypedV1 {
		return fmt.Errorf("committed repository result requires snapshot identity version %q", repository.SnapshotIdentityTypedV1)
	}
	switch result.VerificationStatus {
	case repository.VerificationSucceeded:
		if err := repository.Timestamp(result.VerificationCompletedAt).Validate(); err != nil {
			return fmt.Errorf("succeeded verification requires canonical completion time: %w", err)
		}
		if result.LatestSuccessfulVerificationCommitID != result.CommitID || result.LatestSuccessfulVerificationCompletedAt != result.VerificationCompletedAt {
			return fmt.Errorf("succeeded verification disagrees with HEAD latest successful verification")
		}
	case repository.VerificationNotRequired:
		if result.VerificationCompletedAt != "" {
			return fmt.Errorf("not-required verification must not contain a current-commit completion time")
		}
	default:
		return fmt.Errorf("normal committed repository result has unsupported verification status %q", result.VerificationStatus)
	}
	latestCommit, latestCompleted := result.LatestSuccessfulVerificationCommitID, result.LatestSuccessfulVerificationCompletedAt
	if (latestCommit == "") != (latestCompleted == "") {
		return fmt.Errorf("HEAD latest successful verification commit and completion time must both be present or absent")
	}
	if latestCommit != "" {
		if err := repository.ValidateCommitID(latestCommit); err != nil {
			return fmt.Errorf("invalid HEAD latest successful verification commit: %w", err)
		}
		if err := repository.Timestamp(latestCompleted).Validate(); err != nil {
			return fmt.Errorf("invalid HEAD latest successful verification completion time: %w", err)
		}
	}
	return nil
}

func hasRepositoryProof(result RunnerResult) bool {
	return result.RepositoryID != "" || result.CommitID != "" || result.SnapshotID != "" || result.HEADSnapshotID != "" || result.HEADGeneration != 0 || result.CommitSHA256 != "" ||
		result.BackupPipelineID != "" || result.AcceptanceMode != "" || result.SnapshotIdentityVersion != "" || result.VerificationStatus != "" ||
		result.VerificationCompletedAt != "" || result.LatestSuccessfulVerificationCommitID != "" || result.LatestSuccessfulVerificationCompletedAt != "" || hasMaintenanceProof(result)
}

func hasMaintenanceProof(result RunnerResult) bool {
	return result.MaintenanceState != "" || result.MaintenanceID != "" || result.MaintenanceAttempt != 0 || result.RetentionStartedAt != "" || result.RetentionPolicy != nil ||
		result.IntentSHA256 != "" || result.RetentionResultSHA256 != "" || result.PriorAttemptResultSHA256 != "" || result.RetentionStatus != "" ||
		result.RetentionCompletedAt != "" || result.RetentionError != "" || result.PostHEADGeneration != 0 || result.PostCommitSHA256 != "" ||
		result.PostSnapshotID != "" || result.HEADSnapshotRediscovered != nil
}

func validateInspectedMaintenance(result RunnerResult) error {
	switch result.MaintenanceState {
	case "":
		if hasMaintenanceProof(result) {
			return fmt.Errorf("committed inspection has partial maintenance proof")
		}
		return nil
	case repositorystate.MaintenanceIntentOnly, repositorystate.MaintenanceTerminalSucceeded, repositorystate.MaintenanceTerminalFailed:
	default:
		return fmt.Errorf("committed inspection has unsupported maintenance state %q", result.MaintenanceState)
	}
	if err := validateRetentionIdentity(result, true); err != nil {
		return err
	}
	if err := repository.Timestamp(result.RetentionStartedAt).Validate(); err != nil {
		return fmt.Errorf("committed inspection requires retention start time: %w", err)
	}
	if result.RetentionPolicy == nil {
		return fmt.Errorf("committed inspection requires retention policy")
	}
	if err := result.RetentionPolicy.Validate(); err != nil {
		return fmt.Errorf("committed inspection has invalid retention policy: %w", err)
	}
	if result.MaintenanceState == repositorystate.MaintenanceIntentOnly {
		if result.RetentionResultSHA256 != "" || result.RetentionStatus != "" || result.RetentionCompletedAt != "" || result.RetentionError != "" {
			return fmt.Errorf("incomplete maintenance inspection contains terminal fields")
		}
		if result.MaintenanceAttempt == 2 && !lowerHex64(result.PriorAttemptResultSHA256) {
			return fmt.Errorf("incomplete attempt 2 inspection requires prior result SHA-256")
		}
		if result.MaintenanceAttempt == 1 && result.PriorAttemptResultSHA256 != "" {
			return fmt.Errorf("incomplete attempt 1 inspection has unexpected prior result SHA-256")
		}
		return nil
	}
	if !lowerHex64(result.RetentionResultSHA256) {
		return fmt.Errorf("terminal maintenance inspection requires canonical result SHA-256")
	}
	if result.MaintenanceAttempt == 1 && result.PriorAttemptResultSHA256 != "" {
		return fmt.Errorf("terminal attempt 1 inspection has unexpected prior result SHA-256")
	}
	if err := repository.Timestamp(result.RetentionCompletedAt).Validate(); err != nil {
		return fmt.Errorf("terminal maintenance inspection requires completion time: %w", err)
	}
	if result.MaintenanceState == repositorystate.MaintenanceTerminalSucceeded {
		if result.RetentionStatus != repository.RetentionSucceeded || result.RetentionError != "" {
			return fmt.Errorf("succeeded maintenance inspection conflicts with terminal fields")
		}
	} else if result.RetentionStatus != repository.RetentionFailed || strings.TrimSpace(result.RetentionError) == "" {
		return fmt.Errorf("failed maintenance inspection conflicts with terminal fields")
	}
	return nil
}

func validateRetentionIdentity(result RunnerResult, requireIntent bool) error {
	if err := (repository.Source{Scope: repository.Scope(result.RepositoryScope), Namespace: result.Namespace, PVC: result.PVC}).Validate(); err != nil {
		return fmt.Errorf("invalid retention repository source: %w", err)
	}
	if err := result.MaintenanceID.Validate(); err != nil {
		return err
	}
	if err := repository.ValidateRetentionAttempt(result.MaintenanceAttempt); err != nil {
		return err
	}
	if requireIntent && !lowerHex64(result.IntentSHA256) {
		return fmt.Errorf("retention result requires canonical intent SHA-256")
	}
	if !requireIntent && result.IntentSHA256 != "" {
		return fmt.Errorf("rejected retention plan cannot contain an intent hash")
	}
	if err := repository.ValidateFullResticID("Restic repository ID", result.RepositoryID); err != nil {
		return err
	}
	if err := repository.ValidateCommitID(result.CommitID); err != nil {
		return err
	}
	if err := repository.ValidateFullResticID("Restic snapshot ID", result.SnapshotID); err != nil {
		return err
	}
	if result.HEADGeneration == 0 || !lowerHex64(result.CommitSHA256) {
		return fmt.Errorf("retention result requires exact HEAD generation and commit hash")
	}
	return nil
}

func lowerHex64(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, character := range value {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func validateBootstrapProbeResult(code ExitCode, result RunnerResult) error {
	if result.SnapshotID != "" {
		return fmt.Errorf("bootstrap probe result must not contain a Restic snapshot ID")
	}
	wantCode := ExitCodeSuccess
	wantOutcome := pipeline.OutcomeUnknown
	switch result.ProbeStatus {
	case BootstrapProbeRepositoryMissing:
		wantOutcome = pipeline.OutcomeNoOp
	case BootstrapProbeEligible:
		wantOutcome = pipeline.OutcomeSucceeded
	case BootstrapProbeSafetyLockRejected:
		wantCode = ExitCodeRepositoryExistsNotEmpty
		wantOutcome = pipeline.OutcomeNeedsAttention
	case BootstrapProbeFailed:
		wantCode = ExitCodeFailure
		wantOutcome = pipeline.OutcomeFailed
	default:
		return fmt.Errorf("bootstrap probe result has unsupported status %q", result.ProbeStatus)
	}
	if code != wantCode || result.Outcome != wantOutcome {
		return fmt.Errorf("bootstrap probe status %q conflicts with exit code %d and outcome %q", result.ProbeStatus, code, result.Outcome)
	}
	return nil
}
