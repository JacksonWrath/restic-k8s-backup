package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/restic"
)

func TestParseBackupWorkerInputUsesOnlyBackupFields(t *testing.T) {
	input, err := parseBackupWorkerInput(workerEnvironment(map[string]string{
		"RESTIC_WORKER_REPOSITORY":  "home/apps/data",
		"RESTIC_WORKER_RUN_ID":      "20260804t120000.000000000z-0123456789abcdef",
		"RESTIC_WORKER_KEEP_DAILY":  "7",
		"RESTIC_WORKER_KEEP_WEEKLY": "4",
		"RESTIC_WORKER_INITIALIZE":  "false",
		"RESTIC_WORKER_VERIFY":      "true",
		"RESTIC_WORKER_PRUNE":       "false",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if input.Repository.PVC != "data" || input.RetentionPolicy.KeepDaily != 7 || input.RetentionPolicy.KeepWeekly != 4 || input.InitializeIfMissing || !input.VerificationDue || input.PruneDue {
		t.Fatalf("backup input = %+v", input)
	}
}

func TestParseRestoreWorkerInputUsesOnlyRestoreFields(t *testing.T) {
	snapshot := strings.Repeat("a", 64)
	input, err := parseRestoreWorkerInput(workerEnvironment(map[string]string{
		"RESTIC_WORKER_REPOSITORY":      "home/apps/data",
		"RESTIC_WORKER_RUN_ID":          "20260804t120000.000000000z-0123456789abcdef",
		"RESTIC_WORKER_SNAPSHOT":        snapshot,
		"RESTIC_WORKER_ALLOW_NON_EMPTY": "true",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if input.Repository.PVC != "data" || input.SnapshotID != snapshot || !input.AllowNonEmpty {
		t.Fatalf("restore input = %+v", input)
	}
}

func TestWorkerInputRejectsNonCanonicalValues(t *testing.T) {
	backup := map[string]string{
		"RESTIC_WORKER_REPOSITORY":  "home/apps/data",
		"RESTIC_WORKER_RUN_ID":      "20260804t120000.000000000z-0123456789abcdef",
		"RESTIC_WORKER_KEEP_DAILY":  "07",
		"RESTIC_WORKER_KEEP_WEEKLY": "4",
		"RESTIC_WORKER_INITIALIZE":  "false",
		"RESTIC_WORKER_VERIFY":      "false",
		"RESTIC_WORKER_PRUNE":       "false",
	}
	if _, err := parseBackupWorkerInput(workerEnvironment(backup)); err == nil || !strings.Contains(err.Error(), "KEEP_DAILY") {
		t.Fatalf("noncanonical backup integer error = %v", err)
	}
	backup["RESTIC_WORKER_KEEP_DAILY"] = "7"
	backup["RESTIC_WORKER_VERIFY"] = "TRUE"
	if _, err := parseBackupWorkerInput(workerEnvironment(backup)); err == nil || !strings.Contains(err.Error(), "VERIFY") {
		t.Fatalf("noncanonical backup boolean error = %v", err)
	}
	restore := map[string]string{
		"RESTIC_WORKER_REPOSITORY":      "home/apps/data",
		"RESTIC_WORKER_RUN_ID":          "20260804t120000.000000000z-0123456789abcdef",
		"RESTIC_WORKER_SNAPSHOT":        "latest",
		"RESTIC_WORKER_ALLOW_NON_EMPTY": "false",
	}
	if _, err := parseRestoreWorkerInput(workerEnvironment(restore)); err == nil || !strings.Contains(err.Error(), "SNAPSHOT") {
		t.Fatalf("nonexact restore snapshot error = %v", err)
	}
}

func TestDispatchWorkerRoutesEachCombinedImageEntrypoint(t *testing.T) {
	var routed string
	entrypoints := workerEntrypoints{
		inspect: func(_ context.Context, args []string, _ func(string) string) error {
			if len(args) != 1 || args[0] != restic.InspectionCommand {
				t.Fatalf("inspection args = %v", args)
			}
			routed = "inspect"
			return nil
		},
		backup: func(_ context.Context, input backupWorkerInput) error {
			if input.Repository.PVC != "data" {
				t.Fatalf("backup input = %+v", input)
			}
			routed = "backup"
			return nil
		},
		restore: func(_ context.Context, input restoreWorkerInput) error {
			if len(input.SnapshotID) != 64 {
				t.Fatalf("restore input = %+v", input)
			}
			routed = "restore"
			return nil
		},
	}
	if err := dispatchWorker(context.Background(), restic.InspectionCommand, workerEnvironment(nil), entrypoints); err != nil || routed != "inspect" {
		t.Fatalf("inspection dispatch = %q, %v", routed, err)
	}
	if err := dispatchWorker(context.Background(), "backup", workerEnvironment(backupWorkerValues()), entrypoints); err != nil || routed != "backup" {
		t.Fatalf("backup dispatch = %q, %v", routed, err)
	}
	if err := dispatchWorker(context.Background(), "restore", workerEnvironment(restoreWorkerValues()), entrypoints); err != nil || routed != "restore" {
		t.Fatalf("restore dispatch = %q, %v", routed, err)
	}
}

func TestDispatchWorkerRejectsUnknownOperation(t *testing.T) {
	if err := dispatchWorker(context.Background(), "unknown", workerEnvironment(nil), workerEntrypoints{}); err == nil {
		t.Fatal("unknown worker operation accepted")
	}
}

func TestReportRunFailureUsesOperationNeutralMessage(t *testing.T) {
	var output bytes.Buffer
	reportRunFailure(slog.New(slog.NewTextHandler(&output, nil)), errors.New("failed"))
	if got := output.String(); !strings.Contains(got, "orchestrator run failed") || strings.Contains(got, "backup run failed") {
		t.Fatalf("failure log = %q", got)
	}
}

func backupWorkerValues() map[string]string {
	return map[string]string{
		"RESTIC_WORKER_REPOSITORY":  "home/apps/data",
		"RESTIC_WORKER_RUN_ID":      "20260804t120000.000000000z-0123456789abcdef",
		"RESTIC_WORKER_KEEP_DAILY":  "7",
		"RESTIC_WORKER_KEEP_WEEKLY": "4",
		"RESTIC_WORKER_INITIALIZE":  "false",
		"RESTIC_WORKER_VERIFY":      "false",
		"RESTIC_WORKER_PRUNE":       "false",
	}
}

func restoreWorkerValues() map[string]string {
	return map[string]string{
		"RESTIC_WORKER_REPOSITORY":      "home/apps/data",
		"RESTIC_WORKER_RUN_ID":          "20260804t120000.000000000z-0123456789abcdef",
		"RESTIC_WORKER_SNAPSHOT":        strings.Repeat("a", 64),
		"RESTIC_WORKER_ALLOW_NON_EMPTY": "false",
	}
}

func workerEnvironment(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func TestDispatchVerificationRetry(t *testing.T) {
	env := backupWorkerValues()
	delete(env, "RESTIC_WORKER_INITIALIZE")
	env["RESTIC_WORKER_VERIFY"] = "true"
	env["RESTIC_WORKER_SNAPSHOT"] = strings.Repeat("b", 64)
	env["RESTIC_WORKER_BACKUP_COMPLETED_AT"] = "2026-08-04T12:00:00.123456789Z"
	count := 0
	entry := workerEntrypoints{verifyRetry: func(_ context.Context, b backupWorkerInput, id, at string) error {
		count++
		if input := b.workerInput(); input.InitializeIfMissing || !input.VerificationDue || input.ClonePath != restic.BackupSourcePath || input.RetentionPolicy.KeepDaily != 7 || input.RetentionPolicy.KeepWeekly != 4 || input.PruneDue || id != env["RESTIC_WORKER_SNAPSHOT"] || at != env["RESTIC_WORKER_BACKUP_COMPLETED_AT"] {
			t.Fatalf("retry arguments: %+v %s %s", input, id, at)
		}
		return nil
	}}
	dispatch := func() error {
		return dispatchWorker(context.Background(), "verify-retry", workerEnvironment(env), entry)
	}
	if err := dispatch(); err != nil {
		t.Fatal(err)
	}
	for key, invalid := range map[string]string{
		"RESTIC_WORKER_SNAPSHOT": "latest", "RESTIC_WORKER_VERIFY": "false", "RESTIC_WORKER_INITIALIZE": "true",
		"RESTIC_WORKER_BACKUP_COMPLETED_AT": "2026-08-04T12:00:00.0Z", "RESTIC_WORKER_KEEP_DAILY": "07", "RESTIC_WORKER_PRUNE": "",
	} {
		old := env[key]
		env[key] = invalid
		if err := dispatch(); err == nil {
			t.Errorf("accepted invalid %s", key)
		}
		env[key] = old
	}
	if count != 1 {
		t.Fatalf("called retry %d times", count)
	}
}
