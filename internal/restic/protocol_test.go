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

	for _, stage := range []pipeline.Stage{pipeline.StageBackup, pipeline.StageVerification, pipeline.StageRestore} {
		stage := stage
		t.Run(string(stage), func(t *testing.T) {
			message := `{"version":1,"stage":"` + string(stage) + `","outcome":"succeeded","snapshotId":"abc123"}`
			result, err := ResultFromTermination(stage, ExitCodeSuccess, message)
			if err != nil {
				t.Fatalf("ResultFromTermination returned error: %v", err)
			}
			if result.SnapshotID != "abc123" || result.Outcome != pipeline.OutcomeSucceeded {
				t.Fatalf("unexpected runner result: %#v", result)
			}

			missing := `{"version":1,"stage":"` + string(stage) + `","outcome":"succeeded"}`
			_, err = ResultFromTermination(stage, ExitCodeSuccess, missing)
			if err == nil || !strings.Contains(err.Error(), "exact Restic snapshot ID") {
				t.Fatalf("missing snapshot result error = %v", err)
			}
		})
	}
}

func TestResultFromTerminationParsesBootstrapProbeOutcomes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		code        ExitCode
		message     string
		wantStatus  BootstrapProbeStatus
		wantOutcome pipeline.Outcome
	}{
		{
			name: "repository missing", code: ExitCodeSuccess,
			message:    `{"version":1,"stage":"bootstrap-probe","outcome":"no-op","probeStatus":"repository-missing"}`,
			wantStatus: BootstrapProbeRepositoryMissing, wantOutcome: pipeline.OutcomeNoOp,
		},
		{
			name: "eligible", code: ExitCodeSuccess,
			message:    `{"version":1,"stage":"bootstrap-probe","outcome":"succeeded","probeStatus":"eligible"}`,
			wantStatus: BootstrapProbeEligible, wantOutcome: pipeline.OutcomeSucceeded,
		},
		{
			name: "safety lock", code: ExitCodeRepositoryExistsNotEmpty,
			message:    `{"version":1,"stage":"bootstrap-probe","outcome":"needs-attention","probeStatus":"safety-lock-rejected"}`,
			wantStatus: BootstrapProbeSafetyLockRejected, wantOutcome: pipeline.OutcomeNeedsAttention,
		},
		{
			name: "probe failure", code: ExitCodeFailure,
			message:    `{"version":1,"stage":"bootstrap-probe","outcome":"failed","probeStatus":"failed"}`,
			wantStatus: BootstrapProbeFailed, wantOutcome: pipeline.OutcomeFailed,
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			result, err := ResultFromTermination(pipeline.StageBootstrapProbe, test.code, test.message)
			if err != nil {
				t.Fatalf("ResultFromTermination returned error: %v", err)
			}
			if result.ProbeStatus != test.wantStatus || result.Outcome != test.wantOutcome || result.SnapshotID != "" {
				t.Fatalf("probe result = %#v, want status %q outcome %q and no snapshot", result, test.wantStatus, test.wantOutcome)
			}
		})
	}
}

func TestResultFromTerminationRejectsConflictingBootstrapProbeResult(t *testing.T) {
	t.Parallel()

	message := `{"version":1,"stage":"bootstrap-probe","outcome":"succeeded","probeStatus":"safety-lock-rejected"}`
	if _, err := ResultFromTermination(pipeline.StageBootstrapProbe, ExitCodeSuccess, message); err == nil || !strings.Contains(err.Error(), "conflicts") {
		t.Fatalf("conflicting bootstrap probe result error = %v, want conflict", err)
	}
}
