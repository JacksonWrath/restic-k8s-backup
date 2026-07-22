package restic

import (
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
)

func TestResultFromExitCode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		code    ExitCode
		outcome pipeline.Outcome
	}{
		{code: ExitCodeSuccess, outcome: pipeline.OutcomeSucceeded},
		{code: ExitCodeFailure, outcome: pipeline.OutcomeFailed},
		{code: ExitCodeRepositoryExistsEmpty, outcome: pipeline.OutcomeNeedsAttention},
		{code: ExitCodeRepositoryExistsNotEmpty, outcome: pipeline.OutcomeNeedsAttention},
		{code: ExitCodeVerificationMismatch, outcome: pipeline.OutcomeFailed},
		{code: ExitCodeUnknown, outcome: pipeline.OutcomeUnknown},
	}
	for _, test := range tests {
		if got := ResultFromExitCode(test.code).Outcome; got != test.outcome {
			t.Errorf("ResultFromExitCode(%d).Outcome = %q, want %q", test.code, got, test.outcome)
		}
	}
}
