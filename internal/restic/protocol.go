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
	Version           int                    `json:"version"`
	Stage             pipeline.Stage         `json:"stage"`
	Outcome           pipeline.Outcome       `json:"outcome"`
	ExitCode          ExitCode               `json:"-"`
	SnapshotID        string                 `json:"snapshotId,omitempty"`
	ProbeStatus       BootstrapProbeStatus   `json:"probeStatus,omitempty"`
	Detail            string                 `json:"detail,omitempty"`
	RepositoryStatus  repositorystate.Status `json:"repositoryStatus,omitempty"`
	RepositoryID      string                 `json:"repositoryId,omitempty"`
	CommitID          string                 `json:"commitId,omitempty"`
	HEADGeneration    uint64                 `json:"headGeneration,omitempty"`
	CommitSHA256      string                 `json:"commitSha256,omitempty"`
	MaintenanceStatus string                 `json:"maintenanceStatus,omitempty"`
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
	if code != ExitCodeSuccess || result.Outcome != pipeline.OutcomeSucceeded {
		return RunnerResult{}, fmt.Errorf("structured runner success conflicts with exit code %d and outcome %q", code, result.Outcome)
	}
	if contract.requiresSnapshotResult && result.SnapshotID == "" {
		return RunnerResult{}, fmt.Errorf("runner result for stage %q is missing the exact Restic snapshot ID", stage)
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
		if result.Stage != pipeline.StageRepositoryInspect || !success || result.Outcome != pipeline.OutcomeNoOp {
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
		if result.CommitID != "" || result.SnapshotID != "" || result.HEADGeneration != 0 || result.CommitSHA256 != "" || result.MaintenanceStatus != "" || result.Detail != "" {
			return fmt.Errorf("initialized result contains unexpected commit or maintenance proof")
		}
	case repositorystate.StatusCommitted:
		if !success || result.Outcome != pipeline.OutcomeSucceeded || (result.Stage != pipeline.StageRepositoryInspect && result.Stage != pipeline.StageRepositoryCommit) {
			return fmt.Errorf("committed result conflicts with stage, exit code, or outcome")
		}
		if err := validateCommittedRepositoryResult(result); err != nil {
			return err
		}
		if result.MaintenanceStatus != "" || result.Detail != "" {
			return fmt.Errorf("committed result contains unexpected maintenance status or detail")
		}
	case repositorystate.StatusRetentionPlanned:
		if !success || result.Outcome != pipeline.OutcomeSucceeded || result.Stage != pipeline.StageRetention || result.MaintenanceStatus != string(repository.MaintenancePlanned) {
			return fmt.Errorf("retention-planned result conflicts with stage, exit code, outcome, or maintenance status")
		}
		if err := validateCommittedRepositoryResult(result); err != nil {
			return err
		}
		if result.Detail != "" {
			return fmt.Errorf("retention-planned result contains unexpected detail")
		}
	case repositorystate.StatusLegacyRegistrationRequired, repositorystate.StatusRepositoryStateMissing:
		if result.Stage != pipeline.StageRepositoryInspect || success || result.Outcome != pipeline.OutcomeNeedsAttention {
			return fmt.Errorf("repository attention result conflicts with stage, exit code, or outcome")
		}
		if hasRepositoryProof(result) || result.Detail != "" {
			return fmt.Errorf("repository attention result contains unexpected repository proof")
		}
	case repositorystate.StatusContradictory:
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

func validateCommittedRepositoryResult(result RunnerResult) error {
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
	return nil
}

func hasRepositoryProof(result RunnerResult) bool {
	return result.RepositoryID != "" || result.CommitID != "" || result.SnapshotID != "" || result.HEADGeneration != 0 || result.CommitSHA256 != "" || result.MaintenanceStatus != ""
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
