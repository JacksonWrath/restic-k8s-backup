package run

import (
	"strings"
	"testing"
)

const testRunID = "20260804t123456.123456789z-0123456789abcdef"

func TestResultEncodeDecodeBackupWithIndependentOutcomes(t *testing.T) {
	t.Parallel()

	result := Result{
		Version:                 ResultVersion,
		RunID:                   ID(testRunID),
		Operation:               OperationBackup,
		Backup:                  ComponentResult{Attempted: true, Succeeded: true},
		BackupSnapshotID:        strings.Repeat("a", 64),
		BackupCompletedAt:       "2026-08-04T12:34:56.123456789Z",
		Verification:            ComponentResult{Attempted: true, Succeeded: true},
		VerificationCompletedAt: "2026-08-04T12:35:56Z",
		Retention:               ComponentResult{Attempted: true, Succeeded: true},
		Prune:                   ComponentResult{Attempted: true, Succeeded: true},
		PruneCompletedAt:        "2026-08-04T12:36:56Z",
	}

	encoded, err := Encode(result)
	if err != nil {
		t.Fatalf("Encode() error = %v", err)
	}
	if len(encoded) > MaxTerminationMessageBytes {
		t.Fatalf("encoded result is %d bytes", len(encoded))
	}
	if !strings.Contains(string(encoded), `"backupCompletedAt":"2026-08-04T12:34:56.123456789Z"`) {
		t.Fatalf("encoded result does not expose backupCompletedAt: %s", encoded)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}
	if decoded != result {
		t.Fatalf("decoded result = %#v, want %#v", decoded, result)
	}
}

func TestResultRejectsContradictoryComponents(t *testing.T) {
	t.Parallel()

	validBackup := ComponentResult{Attempted: true, Succeeded: true}
	tests := []Result{
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationBackup, Backup: validBackup},
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationBackup, Backup: validBackup, BackupSnapshotID: strings.Repeat("a", 64)},
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationBackup, Backup: validBackup, BackupCompletedAt: "2026-08-04T12:34:56Z"},
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationBackup, Backup: validBackup, BackupSnapshotID: strings.Repeat("a", 64), BackupCompletedAt: "2026-08-04T12:34:56Z", Retention: ComponentResult{Succeeded: true}},
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationBackup, Backup: validBackup, BackupSnapshotID: strings.Repeat("a", 64), BackupCompletedAt: "2026-08-04T12:34:56Z", Verification: ComponentResult{Attempted: true, Succeeded: false}, Prune: ComponentResult{Attempted: true, Succeeded: true}, PruneCompletedAt: "2026-08-04T12:35:56Z"},
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationRestore, Restore: ComponentResult{Attempted: true, Succeeded: true}, RestoreSnapshotID: strings.Repeat("A", 64), RestoreCompletedAt: "2026-08-04T12:34:56Z"},
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationRestore, Backup: validBackup},
	}
	for _, result := range tests {
		if err := result.Validate(); err == nil {
			t.Errorf("Validate(%#v) unexpectedly succeeded", result)
		}
	}
}

func TestDecodeRejectsUnknownTrailingAndOversizeMessages(t *testing.T) {
	t.Parallel()

	valid := `{"version":1,"runId":"` + testRunID + `","operation":"restore","backup":{"attempted":false,"succeeded":false},"verification":{"attempted":false,"succeeded":false},"retention":{"attempted":false,"succeeded":false},"prune":{"attempted":false,"succeeded":false},"restore":{"attempted":true,"succeeded":false}}`
	for _, encoded := range []string{valid + ` {}`, strings.Replace(valid, `"operation"`, `"unknown":true,"operation"`, 1), strings.Repeat("x", MaxTerminationMessageBytes+1)} {
		if _, err := Decode([]byte(encoded)); err == nil {
			t.Errorf("Decode(%q) unexpectedly succeeded", encoded[:min(len(encoded), 32)])
		}
	}
}

func TestEncodeBoundsWorstCaseDiagnosticText(t *testing.T) {
	t.Parallel()

	result := Result{
		Version:           ResultVersion,
		RunID:             ID(testRunID),
		Operation:         OperationBackup,
		Backup:            ComponentResult{Attempted: true, Succeeded: true},
		BackupSnapshotID:  strings.Repeat("a", 64),
		BackupCompletedAt: "2026-08-04T12:34:56Z",
		Error:             strings.Repeat("<", MaxOverallErrorBytes),
	}
	encoded, err := Encode(result)
	if err != nil {
		t.Fatalf("Encode() error = %v", err)
	}
	if len(encoded) > MaxTerminationMessageBytes {
		t.Fatalf("Encode() wrote %d bytes, limit is %d", len(encoded), MaxTerminationMessageBytes)
	}
}

func min(left, right int) int {
	if left < right {
		return left
	}
	return right
}

func TestRepositorySetupFailureResult(t *testing.T) {
	t.Parallel()
	result := Result{
		Version: ResultVersion, RunID: ID(testRunID), Operation: OperationBackup,
		RepositorySetupFailed: true, Error: strings.Repeat("<", MaxOverallErrorBytes),
	}
	encoded, err := Encode(result)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Decode(encoded)
	if err != nil || decoded != result {
		t.Fatalf("setup failure decoded to %#v, error %v", decoded, err)
	}
	result.Operation = OperationRestore
	if err := result.Validate(); err == nil {
		t.Fatal("setup failure accepted for restore")
	}
	result.Operation = OperationBackup
	result.Backup.Attempted = true
	if err := result.Validate(); err == nil {
		t.Fatal("setup failure accepted after backup started")
	}
}

func TestParseMilestoneTime(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"2026-01-02T01:02:03Z", "2026-01-02T01:02:03.123456789Z"} {
		if _, err := ParseMilestoneTime(value); err != nil {
			t.Errorf("canonical time %q rejected: %v", value, err)
		}
	}
	for _, value := range []string{"", "invalid", "2026-01-02T01:02:03+00:00", "2026-01-02T01:02:03.10Z"} {
		if _, err := ParseMilestoneTime(value); err == nil {
			t.Errorf("noncanonical milestone %q accepted", value)
		}
	}
}

func TestRestoreTargetErrorCode(t *testing.T) {
	t.Parallel()
	ok := ComponentResult{Attempted: true, Succeeded: true}
	failed := ComponentResult{Attempted: true}
	backup := Result{
		Version: ResultVersion, RunID: ID(testRunID), Operation: OperationBackup,
		Backup: ok, BackupSnapshotID: strings.Repeat("a", 64), BackupCompletedAt: "2026-08-04T12:34:56.123456789Z",
		Verification: failed, ErrorCode: RestoreTargetENOSPC, Error: strings.Repeat("<", MaxOverallErrorBytes),
	}
	restore := Result{
		Version: ResultVersion, RunID: ID(testRunID), Operation: OperationRestore,
		Restore: failed, ErrorCode: RestoreTargetENOSPC, Error: backup.Error,
	}
	for _, r := range []Result{backup, restore} {
		data, err := Encode(r)
		if err != nil || len(data) > MaxTerminationMessageBytes {
			t.Fatalf("encode capacity failure: %d bytes, %v", len(data), err)
		}
		got, err := Decode(data)
		if err != nil || got != r {
			t.Fatalf("decoded %#v, %v", got, err)
		}
		for _, ambiguous := range []string{
			strings.Replace(string(data), `"errorCode":`, `"errorCode":"unknown","errorCode":`, 1),
			strings.Replace(string(data), `"retention":{"attempted":false,"succeeded":false},`, "", 1),
		} {
			if _, err := Decode([]byte(ambiguous)); err == nil {
				t.Error("accepted ambiguous evidence")
			}
		}
	}
	for _, mutate := range []func(*Result){
		func(r *Result) { r.ErrorCode = "unknown" },
		func(r *Result) { r.Error = "" },
		func(r *Result) { r.Verification = ComponentResult{} },
		func(r *Result) { r.Verification = ok; r.VerificationCompletedAt = r.BackupCompletedAt },
		func(r *Result) { r.Retention = failed },
		func(r *Result) { r.Prune = failed },
		func(r *Result) { r.Backup = failed; r.BackupSnapshotID = ""; r.BackupCompletedAt = "" },
		func(r *Result) { *r = restore; r.Restore = ComponentResult{} },
		func(r *Result) {
			*r = restore
			r.Restore = ok
			r.RestoreCompletedAt = backup.BackupCompletedAt
			r.RestoreSnapshotID = backup.BackupSnapshotID
		},
	} {
		r := backup
		mutate(&r)
		if err := r.Validate(); err == nil {
			t.Errorf("accepted contradictory capacity result: %+v", r)
		}
	}
}
