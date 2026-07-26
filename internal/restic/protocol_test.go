package restic

import (
	"strings"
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

func TestResultFromTerminationRequiresExactSnapshotIdentity(t *testing.T) {
	t.Parallel()

	message := `{"version":1,"stage":"backup","outcome":"succeeded","snapshotId":"abc123"}`
	result, err := ResultFromTermination(pipeline.StageBackup, ExitCodeSuccess, message)
	if err != nil {
		t.Fatalf("ResultFromTermination returned error: %v", err)
	}
	if result.SnapshotID != "abc123" || result.Outcome != pipeline.OutcomeSucceeded {
		t.Fatalf("unexpected runner result: %#v", result)
	}

	_, err = ResultFromTermination(pipeline.StageBackup, ExitCodeSuccess, `{"version":1,"stage":"backup","outcome":"succeeded"}`)
	if err == nil || !strings.Contains(err.Error(), "exact Restic snapshot ID") {
		t.Fatalf("missing snapshot result error = %v", err)
	}
}
