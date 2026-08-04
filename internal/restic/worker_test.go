package restic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

func TestBackupUsesExactCompletedParentAndWritesStrongResult(t *testing.T) {
	t.Parallel()
	ref := workerRepository(t)
	previousRun := workerRun(t, "20260804t010203.000000000z-1111111111111111")
	currentRun := workerRun(t, "20260804t020304.000000000z-2222222222222222")
	previous := workerSnapshot(t, strings.Repeat("a", 64), time.Date(2026, 8, 3, 1, 0, 0, 0, time.UTC), ref, previousRun, true, false)
	candidate := workerSnapshot(t, strings.Repeat("b", 64), time.Date(2026, 8, 4, 1, 0, 0, 0, time.UTC), ref, currentRun, false, false)
	completed := workerSnapshot(t, strings.Repeat("c", 64), candidate.Time, ref, currentRun, true, false)
	fake := &scriptedCommand{snapshots: [][]repository.Snapshot{{previous}, {previous, candidate}, {previous, completed}}}
	var termination bytes.Buffer
	clone := t.TempDir()
	if err := os.WriteFile(filepath.Join(clone, "data.txt"), []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	worker := Worker{Restic: fake, TerminationLog: &termination, Now: func() time.Time { return time.Date(2026, 8, 4, 3, 0, 0, 0, time.UTC) }}
	result, err := worker.RunBackup(context.Background(), BackupInput{
		Repository: ref, MountRoot: "/mnt/restic", ClonePath: clone, RunID: currentRun,
		RetentionPolicy: mustPolicy(t, 7, 4),
	})
	if err != nil {
		t.Fatalf("RunBackup() error = %v", err)
	}
	if !result.Backup.Succeeded || result.BackupSnapshotID != completed.ID || result.BackupCompletedAt != timestamp(completed.Time) {
		t.Fatalf("backup result = %#v, want completed snapshot proof", result)
	}
	if !result.Retention.Succeeded || result.Prune.Attempted {
		t.Fatalf("maintenance result = %#v", result)
	}
	backup := fake.callContaining("backup")
	if !containsArguments(backup, "--parent", previous.ID) {
		t.Fatalf("backup arguments %q did not carry exact complete parent %s", backup, previous.ID)
	}
	retention := fake.callContaining("forget")
	if !containsArguments(retention, "--tag", repository.BackupCompleteTag) || !containsArguments(retention, "--keep-tag", "run:"+string(currentRun)) {
		t.Fatalf("retention arguments %q do not filter completed snapshots and preserve current run", retention)
	}
	decoded, err := run.Decode(termination.Bytes())
	if err != nil {
		t.Fatalf("decode termination result: %v", err)
	}
	if decoded != result {
		t.Fatalf("termination result = %#v, want %#v", decoded, result)
	}
}

func TestBackupVerificationFailureKeepsCompletedResultAndSkipsMaintenance(t *testing.T) {
	t.Parallel()
	ref := workerRepository(t)
	id := workerRun(t, "20260804t020304.000000000z-2222222222222222")
	candidate := workerSnapshot(t, strings.Repeat("b", 64), time.Date(2026, 8, 4, 1, 0, 0, 0, time.UTC), ref, id, false, false)
	completed := workerSnapshot(t, strings.Repeat("c", 64), candidate.Time, ref, id, true, false)
	fake := &scriptedCommand{snapshots: [][]repository.Snapshot{{}, {candidate}, {completed}}, restoreError: errors.New("restore failed")}
	var termination bytes.Buffer
	worker := Worker{Restic: fake, TerminationLog: &termination}
	result, err := worker.RunBackup(context.Background(), BackupInput{
		Repository: ref, MountRoot: "/mnt/restic", ClonePath: t.TempDir(), VerificationPath: t.TempDir(), RunID: id,
		VerificationDue: true, RetentionPolicy: mustPolicy(t, 7, 4),
	})
	if err == nil {
		t.Fatal("RunBackup() error = nil, want verification failure")
	}
	if !result.Backup.Succeeded || result.BackupSnapshotID != completed.ID || !result.Verification.Attempted || result.Verification.Succeeded || result.Retention.Attempted || result.Prune.Attempted {
		t.Fatalf("result = %#v, want strongest completed backup result with skipped maintenance", result)
	}
	if _, err := run.Decode(termination.Bytes()); err != nil {
		t.Fatalf("termination result is not valid: %v", err)
	}
	if fake.hasCall("forget") {
		t.Fatalf("verification failure ran retention: %q", fake.calls)
	}
}

func TestBackupExitThreeIsIncompleteCandidate(t *testing.T) {
	t.Parallel()
	command := exec.Command("/bin/sh", "-c", "exit 3")
	err := command.Run()
	classified := backupCommandError(err)
	if !strings.Contains(classified.Error(), "exited 3: incomplete candidate") {
		t.Fatalf("backupCommandError(%v) = %v, want incomplete-candidate classification", err, classified)
	}
}

func TestBackupExitOneIsFatalFailure(t *testing.T) {
	t.Parallel()
	command := exec.Command("/bin/sh", "-c", "exit 1")
	err := command.Run()
	classified := backupCommandError(err)
	if !strings.Contains(classified.Error(), "exited 1: fatal failure") {
		t.Fatalf("backupCommandError(%v) = %v, want fatal-failure classification", err, classified)
	}
}

func TestRestoreRejectsNonExactSelector(t *testing.T) {
	t.Parallel()
	ref := workerRepository(t)
	id := workerRun(t, "20260804t020304.000000000z-2222222222222222")
	var termination bytes.Buffer
	result, err := (Worker{TerminationLog: &termination}).RunRestore(context.Background(), RestoreInput{
		Repository: ref, MountRoot: "/mnt/restic", TargetPath: t.TempDir(), RunID: id, SnapshotID: "latest",
	})
	if err == nil || result.Restore.Attempted {
		t.Fatalf("RunRestore() = %#v, %v; want rejected exact selector", result, err)
	}
	if _, err := run.Decode(termination.Bytes()); err != nil {
		t.Fatalf("termination result is not valid: %v", err)
	}
}

type scriptedCommand struct {
	snapshots    [][]repository.Snapshot
	calls        [][]string
	restoreError error
}

func (command *scriptedCommand) Run(_ context.Context, arguments ...string) ([]byte, error) {
	command.calls = append(command.calls, append([]string(nil), arguments...))
	if contains(arguments, "snapshots") {
		if len(command.snapshots) == 0 {
			return nil, errors.New("unexpected snapshots request")
		}
		value := command.snapshots[0]
		command.snapshots = command.snapshots[1:]
		return json.Marshal(value)
	}
	if contains(arguments, "restore") && command.restoreError != nil {
		return nil, command.restoreError
	}
	return nil, nil
}

func (command *scriptedCommand) callContaining(value string) []string {
	for _, call := range command.calls {
		if contains(call, value) {
			return call
		}
	}
	return nil
}

func (command *scriptedCommand) hasCall(value string) bool {
	return command.callContaining(value) != nil
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func containsArguments(values []string, flag, value string) bool {
	for index := 0; index+1 < len(values); index++ {
		if values[index] == flag && values[index+1] == value {
			return true
		}
	}
	return false
}

func workerRepository(t *testing.T) repository.RepositoryRef {
	t.Helper()
	ref, err := repository.NewRepositoryRef("homelab", "apps", "data")
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func workerRun(t *testing.T, value string) run.ID {
	t.Helper()
	id, err := run.ParseID(value)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func workerSnapshot(t *testing.T, id string, at time.Time, ref repository.RepositoryRef, runID run.ID, complete, verified bool) repository.Snapshot {
	t.Helper()
	tags, err := repository.BuildSnapshotTags(ref, runID, complete, verified)
	if err != nil {
		t.Fatal(err)
	}
	return repository.Snapshot{ID: id, Time: at, Tags: tags.Values()}
}

func mustPolicy(t *testing.T, daily, weekly int) run.RetentionPolicy {
	t.Helper()
	policy, err := run.NewRetentionPolicy(daily, weekly)
	if err != nil {
		t.Fatal(err)
	}
	return policy
}
