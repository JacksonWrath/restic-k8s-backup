package run

import (
	"strings"
	"testing"
)

const testRunID = "20260804t123456.123456789z-0123456789abcdef"

func TestResultEncodeDecodeBackupWithIndependentOutcomes(t *testing.T) {
	t.Parallel()

	result := Result{
		Version:   ResultVersion,
		RunID:     ID(testRunID),
		Operation: OperationBackup,
		Backup: ComponentResult{
			Attempted: true, Succeeded: true, SnapshotID: strings.Repeat("a", 64), CompletedAt: "2026-08-04T12:34:56.123456789Z",
		},
		Verification: ComponentResult{Attempted: true, Succeeded: false},
		Error:        "verification comparison failed",
	}

	encoded, err := Encode(result)
	if err != nil {
		t.Fatalf("Encode() error = %v", err)
	}
	if len(encoded) > MaxTerminationMessageBytes {
		t.Fatalf("encoded result is %d bytes", len(encoded))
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

	validBackup := ComponentResult{Attempted: true, Succeeded: true, SnapshotID: strings.Repeat("a", 64), CompletedAt: "2026-08-04T12:34:56Z"}
	tests := []Result{
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationBackup, Backup: ComponentResult{Attempted: true, Succeeded: true, CompletedAt: "2026-08-04T12:34:56Z"}},
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationBackup, Backup: validBackup, Retention: ComponentResult{Succeeded: true}},
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationBackup, Backup: validBackup, Verification: ComponentResult{Attempted: true, Succeeded: false}, Prune: ComponentResult{Attempted: true, Succeeded: true, CompletedAt: "2026-08-04T12:35:56Z"}},
		{Version: ResultVersion, RunID: ID(testRunID), Operation: OperationRestore, Restore: ComponentResult{Attempted: true, Succeeded: true, SnapshotID: strings.Repeat("A", 64), CompletedAt: "2026-08-04T12:34:56Z"}},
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
		Version:   ResultVersion,
		RunID:     ID(testRunID),
		Operation: OperationBackup,
		Backup: ComponentResult{
			Attempted: true, Succeeded: true, SnapshotID: strings.Repeat("a", 64), CompletedAt: "2026-08-04T12:34:56Z",
		},
		Error: strings.Repeat("<", MaxOverallErrorBytes),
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
