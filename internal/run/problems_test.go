package run

import (
	"slices"
	"strings"
	"testing"
)

func TestBackupProblemsCanonicalEncoding(t *testing.T) {
	t.Parallel()
	if AnnotationBackupProblems != "backup.restic.io/backup-problems" {
		t.Fatalf("unexpected backup problems annotation %q", AnnotationBackupProblems)
	}
	for _, test := range []struct {
		problems BackupProblems
		want     string
	}{
		{BackupProblems{}, ""},
		{BackupProblems{BlockedRun: testRunID}, ""},
		{BackupProblems{Reasons: []ProblemReason{ProblemPVCValidationFailed}}, `{"reasons":["pvc_validation_failed"]}`},
		{BackupProblems{Reasons: []ProblemReason{ProblemVerificationFailed, ProblemRetentionFailed, ProblemVerificationFailed}, BlockedRun: testRunID},
			`{"reasons":["retention_failed","verification_failed"],"blockedRun":"` + testRunID + `"}`},
	} {
		original := slices.Clone(test.problems.Reasons)
		got, err := test.problems.Encode()
		if err != nil || got != test.want || !slices.Equal(original, test.problems.Reasons) {
			t.Errorf("Encode(%v) = %q, %v; want %q and unchanged input", test.problems, got, err, test.want)
		}
	}
}

func TestBackupProblemsFullVocabulary(t *testing.T) {
	t.Parallel()
	reasons := []ProblemReason{
		ProblemBackupFailed, ProblemBaselineCheckFailed, ProblemCleanupFailed, ProblemCloneFailed,
		ProblemMilestoneRecordingFailed, ProblemPruneFailed, ProblemPVCValidationFailed,
		ProblemRepositoryInspectionFailed, ProblemRepositorySetupFailed, ProblemRetentionFailed,
		ProblemSnapshotFailed, ProblemVerificationFailed, ProblemVerificationVolumeFailed,
		ProblemWorkerFailed, ProblemWorkerResultFailed,
	}
	encoded, err := (BackupProblems{Reasons: reasons, BlockedRun: testRunID}).Encode()
	if err != nil || len(encoded) > maxBackupProblemsBytes {
		t.Fatalf("full vocabulary encoded to %d bytes, error %v", len(encoded), err)
	}
	parsed, err := ParseBackupProblems(encoded)
	if err != nil || parsed.BlockedRun != testRunID || !slices.Equal(parsed.Reasons, reasons) {
		t.Fatalf("full vocabulary decoded to %#v, error %v", parsed, err)
	}
}

func TestBackupProblemsRejectUnknownAndCalculatedReasons(t *testing.T) {
	t.Parallel()
	for _, reason := range []ProblemReason{"", "arbitrary", "backup_overdue", "backup_missing", "verification_missing",
		"verification_overdue", "prune_missing", "prune_overdue", "invalid_state"} {
		problems := BackupProblems{Reasons: []ProblemReason{ProblemSnapshotFailed, reason}}
		if encoded, err := problems.Encode(); err == nil || encoded != "" {
			t.Errorf("stored reason %q accepted", reason)
		}
	}
	problems := BackupProblems{Reasons: []ProblemReason{ProblemBackupFailed}, BlockedRun: "invalid"}
	if _, err := problems.Encode(); err == nil {
		t.Error("invalid blockedRun accepted")
	}
}

func TestParseBackupProblemsPreservesIndependentEvidence(t *testing.T) {
	t.Parallel()
	backup := []ProblemReason{ProblemBackupFailed}
	both := []ProblemReason{ProblemBackupFailed, ProblemCleanupFailed}
	for _, test := range []struct {
		value string
		want  []ProblemReason
	}{
		{"", nil},
		{strings.Repeat("x", maxBackupProblemsBytes+1), nil},
		{`null`, nil},
		{`{}`, nil},
		{`{"reasons":null}`, nil},
		{`{"reasons":[]}`, nil},
		{`{"reasons":["backup_failed"`, nil},
		{`{"reasons":["backup_failed","unknown","cleanup_failed","prune_missing"]}`, both},
		{`{"reasons":[1,"backup_failed",null,{},"cleanup_failed"]}`, both},
		{`{"reasons":["backup_failed","backup_failed"]}`, backup},
		{`{"reasons":["cleanup_failed","backup_failed"]}`, both},
		{`{"reasons":["backup_failed"],"blockedRun":"untrusted"}`, backup},
		{`{"reasons":["backup_failed"],"blockedRun":null}`, backup},
		{`{"reasons":["backup_failed"],"other":"unknown"}`, backup},
		{`{"reasons":["backup_failed"]} {}`, backup},
	} {
		got, err := ParseBackupProblems(test.value)
		if err == nil || !slices.Equal(got.Reasons, test.want) || got.BlockedRun != "" {
			t.Errorf("ParseBackupProblems(%q) = %#v, %v; want reasons %q and error", test.value, got, err, test.want)
		}
	}
}
