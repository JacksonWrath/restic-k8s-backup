package restic

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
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
	Version    int              `json:"version"`
	Stage      pipeline.Stage   `json:"stage"`
	Outcome    pipeline.Outcome `json:"outcome"`
	ExitCode   ExitCode         `json:"-"`
	SnapshotID string           `json:"snapshotId,omitempty"`
	Detail     string           `json:"detail,omitempty"`
}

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
	result := ResultFromExitCode(code)
	result.Stage = stage
	message = strings.TrimSpace(message)
	if message == "" {
		if code == ExitCodeSuccess {
			return result, fmt.Errorf("runner succeeded without a structured termination result")
		}
		return result, nil
	}

	if err := json.Unmarshal([]byte(message), &result); err != nil {
		if code != ExitCodeSuccess {
			return ResultFromExitCode(code), nil
		}
		return RunnerResult{}, fmt.Errorf("decode runner termination result: %w", err)
	}
	result.ExitCode = code
	if result.Version != ProtocolVersion {
		return RunnerResult{}, fmt.Errorf("unsupported runner result protocol version %d", result.Version)
	}
	if result.Stage != stage {
		return RunnerResult{}, fmt.Errorf("runner result stage %q does not match expected stage %q", result.Stage, stage)
	}
	if code != ExitCodeSuccess || result.Outcome != pipeline.OutcomeSucceeded {
		return RunnerResult{}, fmt.Errorf("structured runner success conflicts with exit code %d and outcome %q", code, result.Outcome)
	}
	if result.SnapshotID == "" {
		return RunnerResult{}, fmt.Errorf("runner result for stage %q is missing the exact Restic snapshot ID", stage)
	}
	return result, nil
}
