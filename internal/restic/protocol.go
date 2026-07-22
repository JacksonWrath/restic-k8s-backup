package restic

import "github.com/daleajackson/restic-k8s-backup/internal/pipeline"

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
	Outcome    pipeline.Outcome
	ExitCode   ExitCode
	SnapshotID string
	Detail     string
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
