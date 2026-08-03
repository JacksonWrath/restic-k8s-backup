package restic

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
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

func TestResultFromTerminationRejectsInconsistentCommittedProof(t *testing.T) {
	t.Parallel()
	commitID := "20260802t120000.000000000z-0123456789abcdef"
	completedAt := "2026-08-02T12:05:00Z"
	base := RunnerResult{
		Version: ProtocolVersion, Stage: pipeline.StageRepositoryInspect, Outcome: pipeline.OutcomeSucceeded,
		RepositoryStatus: repositorystate.StatusCommitted, RepositoryID: strings.Repeat("a", 64),
		RepositoryScope: "homelab-primary", Namespace: "apps", PVC: "data", SnapshotID: strings.Repeat("b", 64),
		CommitID: commitID, HEADGeneration: 1, CommitSHA256: strings.Repeat("c", 64), BackupPipelineID: commitID,
		AcceptanceMode: "pipeline-policy", SnapshotIdentityVersion: "typed-v1", VerificationStatus: "succeeded",
		VerificationCompletedAt: completedAt, LatestSuccessfulVerificationCommitID: commitID,
		LatestSuccessfulVerificationCompletedAt: completedAt,
	}
	tests := []struct {
		name   string
		mutate func(*RunnerResult)
	}{
		{name: "pipeline differs from commit", mutate: func(result *RunnerResult) { result.BackupPipelineID = "20260802t130000.000000000z-fedcba9876543210" }},
		{name: "succeeded missing completion", mutate: func(result *RunnerResult) { result.VerificationCompletedAt = "" }},
		{name: "not required has current completion", mutate: func(result *RunnerResult) { result.VerificationStatus = "not-required" }},
		{name: "latest verification commit disagrees", mutate: func(result *RunnerResult) {
			result.LatestSuccessfulVerificationCommitID = "20260802t130000.000000000z-fedcba9876543210"
		}},
		{name: "latest verification timestamp disagrees", mutate: func(result *RunnerResult) { result.LatestSuccessfulVerificationCompletedAt = "2026-08-02T12:06:00Z" }},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			result := base
			test.mutate(&result)
			message, err := json.Marshal(result)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ResultFromTermination(pipeline.StageRepositoryInspect, ExitCodeSuccess, string(message)); err == nil {
				t.Fatalf("inconsistent committed proof was accepted: %s", message)
			}
		})
	}
}

func TestResultFromTerminationRequiresExactSnapshotIdentity(t *testing.T) {
	t.Parallel()

	for _, stage := range []pipeline.Stage{pipeline.StageBackup, pipeline.StageVerification, pipeline.StageRestore} {
		stage := stage
		t.Run(string(stage), func(t *testing.T) {
			snapshotID := strings.Repeat("a", 64)
			identity := ""
			if stage == pipeline.StageBackup || stage == pipeline.StageVerification {
				identity = `,"repositoryScope":"homelab-primary","namespace":"apps","pvc":"data","pipelineId":"20260802t120000.000000000z-0123456789abcdef","completedAt":"2026-08-02T12:05:00Z"`
			}
			message := `{"version":1,"stage":"` + string(stage) + `","outcome":"succeeded","snapshotId":"` + snapshotID + `"` + identity + `}`
			result, err := ResultFromTermination(stage, ExitCodeSuccess, message)
			if err != nil {
				t.Fatalf("ResultFromTermination returned error: %v", err)
			}
			if result.SnapshotID != snapshotID || result.Outcome != pipeline.OutcomeSucceeded {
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

func TestResultFromTerminationAcceptsStructuredBootstrapRestoreSafetyFailure(t *testing.T) {
	t.Parallel()

	snapshotID := strings.Repeat("a", 64)
	message := `{"version":1,"stage":"restore","outcome":"needs-attention","snapshotId":"` + snapshotID + `"}`
	result, err := ResultFromTermination(pipeline.StageRestore, ExitCodeRepositoryExistsNotEmpty, message)
	if err != nil {
		t.Fatalf("ResultFromTermination: %v", err)
	}
	if result.Outcome != pipeline.OutcomeNeedsAttention || result.SnapshotID != snapshotID {
		t.Fatalf("restore safety result = %#v", result)
	}
}

func TestResultFromTerminationRejectsConflictingBootstrapProbeResult(t *testing.T) {
	t.Parallel()

	message := `{"version":1,"stage":"bootstrap-probe","outcome":"succeeded","probeStatus":"safety-lock-rejected"}`
	if _, err := ResultFromTermination(pipeline.StageBootstrapProbe, ExitCodeSuccess, message); err == nil || !strings.Contains(err.Error(), "conflicts") {
		t.Fatalf("conflicting bootstrap probe result error = %v, want conflict", err)
	}
}

func TestResultFromTerminationValidatesRepositoryStateResults(t *testing.T) {
	t.Parallel()

	repositoryID := strings.Repeat("a", 64)
	snapshotID := strings.Repeat("b", 64)
	commitID := "20260802t120000.000000000z-0123456789abcdef"
	hash := strings.Repeat("c", 64)
	proof := `,"repositoryScope":"homelab-primary","namespace":"apps","pvc":"data","backupPipelineId":"` + commitID + `","acceptanceMode":"pipeline-policy","snapshotIdentityVersion":"typed-v1","verificationStatus":"not-required"`
	tests := []struct {
		name, message string
		stage         pipeline.Stage
		code          ExitCode
		status        repositorystate.Status
	}{
		{
			name: "missing", stage: pipeline.StageRepositoryInspect, code: ExitCodeSuccess, status: repositorystate.StatusRepositoryMissing,
			message: `{"version":1,"stage":"repository-inspect","outcome":"no-op","repositoryStatus":"repository-missing"}`,
		},
		{
			name: "initialized", stage: pipeline.StageRepositoryInit, code: ExitCodeSuccess, status: repositorystate.StatusInitialized,
			message: `{"version":1,"stage":"repository-initialize","outcome":"succeeded","repositoryStatus":"initialized","repositoryId":"` + repositoryID + `"}`,
		},
		{
			name: "committed", stage: pipeline.StageRepositoryCommit, code: ExitCodeSuccess, status: repositorystate.StatusCommitted,
			message: `{"version":1,"stage":"repository-commit","outcome":"succeeded","snapshotId":"` + snapshotID + `","repositoryStatus":"committed","repositoryId":"` + repositoryID + `","commitId":"` + commitID + `","headGeneration":2,"commitSha256":"` + hash + `"` + proof + `}`,
		},
		{
			name: "retention incomplete", stage: pipeline.StageRetention, code: ExitCodeSuccess, status: repositorystate.StatusRetentionIncomplete,
			message: `{"version":1,"stage":"retention","outcome":"no-op","snapshotId":"` + snapshotID + `","repositoryStatus":"retention-incomplete","repositoryId":"` + repositoryID + `","commitId":"` + commitID + `","headGeneration":2,"commitSha256":"` + hash + `"` + proof + `,"maintenanceId":"` + commitID + `","maintenanceAttempt":1,"intentSha256":"` + hash + `"}`,
		},
		{
			name: "retention succeeded", stage: pipeline.StageRetention, code: ExitCodeSuccess, status: repositorystate.StatusRetentionSucceeded,
			message: `{"version":1,"stage":"retention","outcome":"succeeded","snapshotId":"` + snapshotID + `","repositoryStatus":"retention-succeeded","repositoryId":"` + repositoryID + `","commitId":"` + commitID + `","headGeneration":2,"commitSha256":"` + hash + `"` + proof + `,"maintenanceId":"` + commitID + `","maintenanceAttempt":1,"retentionStartedAt":"2026-08-02T12:09:00Z","retentionPolicy":{"keepDaily":7,"keepWeekly":4},"intentSha256":"` + hash + `","retentionStatus":"succeeded","retentionCompletedAt":"2026-08-02T12:10:00Z","postHeadGeneration":2,"postCommitSha256":"` + hash + `","postSnapshotId":"` + snapshotID + `","headSnapshotRediscovered":true}`,
		},
		{
			name: "retention failed", stage: pipeline.StageRetention, code: ExitCodeFailure, status: repositorystate.StatusRetentionFailed,
			message: `{"version":1,"stage":"retention","outcome":"failed","snapshotId":"` + snapshotID + `","repositoryStatus":"retention-failed","repositoryId":"` + repositoryID + `","commitId":"` + commitID + `","headGeneration":2,"commitSha256":"` + hash + `"` + proof + `,"maintenanceId":"` + commitID + `","maintenanceAttempt":1,"retentionStartedAt":"2026-08-02T12:09:00Z","retentionPolicy":{"keepDaily":7,"keepWeekly":4},"intentSha256":"` + hash + `","retentionStatus":"failed","retentionCompletedAt":"2026-08-02T12:10:00Z","retentionError":"forget failed"}`,
		},
		{
			name: "repository state missing", stage: pipeline.StageRepositoryInspect, code: ExitCodeFailure, status: repositorystate.StatusRepositoryStateMissing,
			message: `{"version":1,"stage":"repository-inspect","outcome":"needs-attention","repositoryStatus":"repository-state-missing"}`,
		},
		{
			name: "contradictory", stage: pipeline.StageRepositoryCommit, code: ExitCodeFailure, status: repositorystate.StatusContradictory,
			message: `{"version":1,"stage":"repository-commit","outcome":"needs-attention","repositoryStatus":"contradictory","detail":"HEAD does not match"}`,
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			result, err := ResultFromTermination(test.stage, test.code, test.message)
			if err != nil {
				t.Fatalf("ResultFromTermination(): %v", err)
			}
			if result.RepositoryStatus != test.status || result.ExitCode != test.code {
				t.Fatalf("result = %#v, want status %q code %d", result, test.status, test.code)
			}
		})
	}
}

func TestResultFromTerminationRejectsMalformedRepositoryStateProof(t *testing.T) {
	t.Parallel()

	repositoryID := strings.Repeat("a", 64)
	snapshotID := strings.Repeat("b", 64)
	commitID := "20260802t120000.000000000z-0123456789abcdef"
	proof := `,"repositoryScope":"homelab-primary","namespace":"apps","pvc":"data","backupPipelineId":"` + commitID + `","acceptanceMode":"pipeline-policy","snapshotIdentityVersion":"typed-v1","verificationStatus":"not-required"`
	base := `{"version":1,"stage":"repository-commit","outcome":"succeeded","snapshotId":"` + snapshotID + `","repositoryStatus":"committed","repositoryId":"` + repositoryID + `","commitId":"` + commitID + `","headGeneration":1,"commitSha256":"%s"` + proof + `%s}`
	for name, message := range map[string]string{
		"non-hex hash":      strings.Replace(base, "%s", strings.Repeat("z", 64), 1),
		"unexpected detail": strings.Replace(strings.Replace(base, "%s", strings.Repeat("c", 64), 1), "%s", `,"detail":"not allowed"`, 1),
		"unknown field":     strings.Replace(strings.Replace(base, "%s", strings.Repeat("c", 64), 1), "%s", `,"repositoryPath":"/tmp/other"`, 1),
		"duplicate field":   strings.Replace(strings.Replace(base, "%s", strings.Repeat("c", 64), 1), "%s", `,"outcome":"succeeded"`, 1),
	} {
		message = strings.Replace(message, "%s", "", 1)
		t.Run(name, func(t *testing.T) {
			if _, err := ResultFromTermination(pipeline.StageRepositoryCommit, ExitCodeSuccess, message); err == nil {
				t.Fatalf("ResultFromTermination accepted malformed proof: %s", message)
			}
		})
	}
	if _, err := ResultFromTermination(pipeline.StageRepositoryCommit, ExitCodeFailure, ""); err == nil {
		t.Fatal("repository-state failure without structured result was accepted")
	}
}
