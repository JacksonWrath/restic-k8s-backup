package restic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

func TestExecCommandDiagnostics(t *testing.T) {
	t.Parallel()
	binary := filepath.Join(t.TempDir(), "restic")
	script := `#!/bin/sh
case "$3" in
  snapshots)
    echo 'warning' >&2
    echo '[]'
    ;;
  backup)
    echo '{"message_type":"status"}'
    printf 'first error\000%s\n%s\177\nlast error\n' "$RESTIC_PASSWORD" "$PADDING" >&2
    exit 3
    ;;
  restore)
    echo 'cannot open target'
    exit 1
    ;;
esac
`
	if err := os.WriteFile(binary, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	command := ExecCommand{Binary: binary, Env: []string{"RESTIC_PASSWORD=test-value", "PADDING=" + strings.Repeat("界", 3000)}}
	ctx := context.Background()
	if output, err := command.Run(ctx, "-r", "/repo", "snapshots", "--json"); err != nil || string(output) != "[]\n" {
		t.Fatalf("snapshot JSON = %q, %v", output, err)
	}
	_, err := command.Run(ctx, "-r", "/repo", "backup", "--json")
	var exited *exec.ExitError
	if !errors.As(err, &exited) || exited.ExitCode() != 3 {
		t.Fatalf("lost backup exit status: %v", err)
	}
	if len(exited.Stderr) != 0 || len(err.Error()) > len("restic backup: exit status 3: ")+maxCommandDiagnosticBytes {
		t.Fatal("returned error retained raw or oversized command output")
	}
	message := boundedError(backupCommandError(err))
	for _, want := range []string{"incomplete candidate", "restic backup: exit status 3", "first error", "last error"} {
		if !strings.Contains(message, want) {
			t.Errorf("missing %q in %q", want, message)
		}
	}
	for _, unwanted := range []string{"test-value", "message_type", "/repo", "\x00", "\x7f", "\n"} {
		if strings.Contains(err.Error(), unwanted) || strings.Contains(message, unwanted) {
			t.Errorf("unexpected %q in diagnostic", unwanted)
		}
	}
	if len(message) > run.MaxOverallErrorBytes || !utf8.ValidString(message) || !utf8.ValidString(err.Error()) {
		t.Errorf("invalid diagnostic: %q", message)
	}
	if _, err := command.Run(ctx, "-r", "/repo", "restore", "id:/source", "--target", t.TempDir(), "--json"); err == nil || !strings.Contains(err.Error(), "restic restore: exit status 1: cannot open target") {
		t.Errorf("restore with stdout only: %v", err)
	}
}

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
	if fake.hasCall("--parent") {
		t.Fatalf("first backup supplied a nonexistent parent: %q", fake.callContaining("backup"))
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

func TestBackupReportsOnlyRepositoryPreparationFailuresAsSetup(t *testing.T) {
	t.Parallel()
	ref := workerRepository(t)
	id := workerRun(t, "20260804t020304.000000000z-2222222222222222")
	previous := workerRun(t, "20260804t010203.000000000z-1111111111111111")
	abandoned := workerSnapshot(t, strings.Repeat("a", 64), time.Date(2026, 8, 3, 1, 0, 0, 0, time.UTC), ref, previous, false, false)
	for _, test := range []struct {
		name                     string
		invalidInput, initialize bool
		snapshots                [][]repository.Snapshot
		failCommand              string
		setupFailed, attempted   bool
	}{
		{name: "invalid worker input", invalidInput: true},
		{name: "open", setupFailed: true},
		{name: "initialize", initialize: true, failCommand: "init", setupFailed: true},
		{name: "reopen", initialize: true, setupFailed: true},
		{name: "unlock", snapshots: [][]repository.Snapshot{{}}, failCommand: "unlock", setupFailed: true},
		{name: "abandoned candidate", snapshots: [][]repository.Snapshot{{abandoned}}, failCommand: "forget", setupFailed: true},
		{name: "backup", snapshots: [][]repository.Snapshot{{}}, failCommand: "backup", attempted: true},
		{name: "backup readback", snapshots: [][]repository.Snapshot{{}}, attempted: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := BackupInput{
				Repository: ref, MountRoot: "/mnt/restic", ClonePath: BackupSourcePath, RunID: id,
				InitializeIfMissing: test.initialize, RetentionPolicy: mustPolicy(t, 7, 4),
			}
			if test.invalidInput {
				input.ClonePath = ""
			}
			command := &scriptedCommand{snapshots: test.snapshots, failCommand: test.failCommand}
			var termination bytes.Buffer
			result, err := (Worker{Restic: command, TerminationLog: &termination}).RunBackup(context.Background(), input)
			if err == nil || result.Error == "" || result.RepositorySetupFailed != test.setupFailed || result.Backup.Attempted != test.attempted {
				t.Fatalf("RunBackup() = %#v, %v", result, err)
			}
			if test.failCommand != "" && !command.hasCall(test.failCommand) {
				t.Fatalf("expected %q in calls %q", test.failCommand, command.calls)
			}
			if decoded, err := run.Decode(termination.Bytes()); err != nil || decoded != result {
				t.Fatalf("termination result = %#v, %v; want %#v", decoded, err, result)
			}
		})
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

func TestRestoreVerificationPreservesMountedRootAndClearsChildren(t *testing.T) {
	t.Parallel()
	verificationRoot := t.TempDir()
	stale := filepath.Join(verificationRoot, "stale")
	if err := os.WriteFile(stale, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	fake := &scriptedCommand{}
	ref := workerRepository(t)
	runID := workerRun(t, "20260804t020304.000000000z-2222222222222222")
	at := time.Now().UTC()
	id := strings.Repeat("a", 64)
	candidate := workerSnapshot(t, strings.Repeat("b", 64), at, ref, runID, false, false)
	complete := workerSnapshot(t, id, at, ref, runID, true, false)
	verified := workerSnapshot(t, strings.Repeat("c", 64), at, ref, runID, true, true)
	fake.snapshots = [][]repository.Snapshot{{}, {candidate}, {complete}, {verified}}
	clone := t.TempDir()
	worker := Worker{Restic: fake, TerminationLog: &bytes.Buffer{}}
	if _, err := worker.RunBackup(context.Background(), BackupInput{
		Repository: ref, MountRoot: "/repository", RunID: runID, ClonePath: clone,
		VerificationDue: true, VerificationPath: verificationRoot, RetentionPolicy: mustPolicy(t, 7, 4),
	}); err != nil {
		t.Fatalf("RunBackup() error = %v", err)
	}
	if info, err := os.Stat(verificationRoot); err != nil || !info.IsDir() {
		t.Fatalf("verification root was not preserved: %v, %v", info, err)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("stale verification child remains: %v", err)
	}
	restore := fake.callContaining("restore")
	want := []string{"-r", "/repository/homelab/apps/data", "restore", id + ":" + clone, "--target", verificationRoot, "--json", "--exclude-xattr", "security.selinux"}
	if !slices.Equal(restore, want) {
		t.Fatalf("verification restore arguments = %q, want %q", restore, want)
	}
}

func TestVerificationRejectsMissingLostFoundContents(t *testing.T) {
	t.Parallel()
	clone, restored := t.TempDir(), t.TempDir()
	for _, root := range []string{clone, restored} {
		if err := os.Mkdir(filepath.Join(root, "lost+found"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(clone, "lost+found", "payload"), []byte("saved"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := compareRestoredTree(clone, restored); err == nil || !strings.Contains(err.Error(), "missing lost+found/payload") {
		t.Fatalf("compareRestoredTree() = %v, want missing lost+found payload", err)
	}
}

func TestCompareRestoredTreeFileContents(t *testing.T) {
	t.Parallel()
	const blockSize = len(fileComparer{}.expected)
	data := bytes.Repeat([]byte{0, 0xff, 0x42}, blockSize)
	withTail := data[:2*blockSize+1]
	corrupt := bytes.Clone(withTail)
	corrupt[len(corrupt)-1] ^= 1
	for _, test := range []struct {
		name            string
		clone, restored []byte
		wantMismatch    bool
	}{
		{name: "empty"},
		{name: "full blocks", clone: data, restored: data},
		{name: "partial final block", clone: withTail, restored: withTail},
		{name: "changed last byte", clone: withTail, restored: corrupt, wantMismatch: true},
		{name: "truncated at block boundary", clone: withTail, restored: data[:2*blockSize], wantMismatch: true},
		{name: "extra byte", clone: withTail, restored: data[:len(withTail)+1], wantMismatch: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			clone, restored := t.TempDir(), t.TempDir()
			if err := os.WriteFile(filepath.Join(clone, "data.bin"), test.clone, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(restored, "data.bin"), test.restored, 0o600); err != nil {
				t.Fatal(err)
			}
			err := compareRestoredTree(clone, restored)
			if test.wantMismatch {
				if err == nil || err.Error() != "file content mismatch at data.bin" {
					t.Fatalf("compareRestoredTree() error = %v, want content mismatch at data.bin", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFileComparerStopsAtMismatchOrReadError(t *testing.T) {
	t.Parallel()
	var comparer fileComparer
	block := make([]byte, len(comparer.expected))
	good := bytes.NewReader(block)
	bad := failAfterBlock{err: errors.New("read failed")}
	if equal, err := comparer.equal(bad, good); equal || !errors.Is(err, bad.err) {
		t.Fatalf("clone read failure returned (%t, %v)", equal, err)
	}
	if equal, err := comparer.equal(good, bad); equal || !errors.Is(err, bad.err) {
		t.Fatalf("restored read failure returned (%t, %v)", equal, err)
	}
	block[0] = 1
	if equal, err := comparer.equal(good, bad); equal || err != nil {
		t.Fatalf("first block mismatch returned (%t, %v), want mismatch before second read", equal, err)
	}
}

type failAfterBlock struct{ err error }

func (r failAfterBlock) ReadAt(p []byte, offset int64) (int, error) {
	if offset != 0 {
		return 0, r.err
	}
	clear(p)
	return len(p), nil
}

func TestRestoreTargetSafetyAndAuthorizedDelete(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		setup     func(string) error
		allowed   bool
		wantError bool
	}{
		{name: "empty"},
		{name: "lost found directory only", setup: func(target string) error { return os.Mkdir(filepath.Join(target, "lost+found"), 0o755) }},
		{name: "lost found file refused", setup: func(target string) error {
			return os.WriteFile(filepath.Join(target, "lost+found"), []byte("not a directory"), 0o600)
		}, wantError: true},
		{name: "lost found symlink refused", setup: func(target string) error { return os.Symlink(".", filepath.Join(target, "lost+found")) }, wantError: true},
		{name: "nonempty refused", setup: func(target string) error { return os.WriteFile(filepath.Join(target, "old.txt"), []byte("old"), 0o600) }, wantError: true},
		{name: "nonempty authorized", setup: func(target string) error { return os.WriteFile(filepath.Join(target, "old.txt"), []byte("old"), 0o600) }, allowed: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			target := t.TempDir()
			if test.setup != nil {
				if err := test.setup(target); err != nil {
					t.Fatal(err)
				}
			}
			err := validateRestoreTarget(target, test.allowed)
			if (err != nil) != test.wantError {
				t.Fatalf("validateRestoreTarget() error = %v, want error=%t", err, test.wantError)
			}
		})
	}

	ref := workerRepository(t)
	runID := workerRun(t, "20260804t020304.000000000z-2222222222222222")
	snapshotID := strings.Repeat("d", 64)
	for _, allowNonEmpty := range []bool{false, true} {
		target := t.TempDir()
		want := []string{"-r", "/mnt/restic/homelab/apps/data", "restore", snapshotID + ":/source", "--target", target, "--json", "--exclude-xattr", "security.selinux"}
		if allowNonEmpty {
			if err := os.WriteFile(filepath.Join(target, "old.txt"), []byte("old"), 0o600); err != nil {
				t.Fatal(err)
			}
			want = append(want, "--delete")
		}
		fake := &scriptedCommand{}
		var termination bytes.Buffer
		result, err := (Worker{Restic: fake, TerminationLog: &termination}).RunRestore(context.Background(), RestoreInput{
			Repository: ref, MountRoot: "/mnt/restic", TargetPath: target, RunID: runID, SnapshotID: snapshotID, AllowNonEmpty: allowNonEmpty,
		})
		if err != nil || !result.Restore.Succeeded {
			t.Fatalf("RunRestore() = %#v, %v", result, err)
		}
		if restore := fake.callContaining("restore"); !slices.Equal(restore, want) {
			t.Fatalf("recovery arguments = %q, want %q", restore, want)
		}
	}
}

func TestBoundedErrorPreservesUTF8AndTerminationWriteFailureJoinsWorkFailure(t *testing.T) {
	t.Parallel()
	detail := boundedError(errors.New(strings.Repeat("界", 300)))
	if len(detail) > run.MaxOverallErrorBytes || !utf8.ValidString(detail) {
		t.Fatalf("boundedError() returned invalid UTF-8 or too many bytes: %d", len(detail))
	}
	result := newResult(workerRun(t, "20260804t020304.000000000z-2222222222222222"), run.OperationRestore)
	result.Error = detail
	if err := result.Validate(); err != nil {
		t.Fatalf("unicode-bounded result is invalid: %v", err)
	}
	result.Error = boundedError(errors.New("ok \xff"))
	if err := result.Validate(); err != nil {
		t.Fatalf("invalid-UTF result is invalid: %v", err)
	}

	writeFailure := errors.New("termination write failed")
	_, err := (Worker{TerminationLog: failingWriter{err: writeFailure}}).RunRestore(context.Background(), RestoreInput{
		Repository: workerRepository(t), MountRoot: "/mnt/restic", TargetPath: t.TempDir(), RunID: workerRun(t, "20260804t020304.000000000z-2222222222222222"), SnapshotID: "latest",
	})
	if !errors.Is(err, writeFailure) || !strings.Contains(err.Error(), "restore snapshot") {
		t.Fatalf("RunRestore() error = %v, want joined work and termination failures", err)
	}
}

type scriptedCommand struct {
	snapshots    [][]repository.Snapshot
	calls        [][]string
	failCommand  string
	restoreError error
}

type failingWriter struct{ err error }

func (writer failingWriter) Write([]byte) (int, error) { return 0, writer.err }

func (command *scriptedCommand) Run(_ context.Context, arguments ...string) ([]byte, error) {
	command.calls = append(command.calls, append([]string(nil), arguments...))
	if command.failCommand != "" && contains(arguments, command.failCommand) {
		return nil, errors.New("injected failure")
	}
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

func TestOnlyOmittedUnixSocketsAreExempt(t *testing.T) {
	for _, cause := range []error{unix.EIO, unix.EACCES, unix.ELOOP, unix.ENOTDIR} {
		if omittedSocket(os.ModeSocket, &os.PathError{Op: "lstat", Err: cause}) {
			t.Fatalf("treated %v as socket absence", cause)
		}
	}
	// Keep the path below the Unix-domain address limit on macOS.
	source, err := os.MkdirTemp("", "sock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(source) })
	target := t.TempDir()
	socket := filepath.Join(source, "endpoint")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	listener.SetUnlinkOnClose(false)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	for _, root := range []string{source, target} {
		for _, name := range []string{"ordinary.sock", "ipc-socket"} {
			if err := os.WriteFile(filepath.Join(root, name), []byte("same"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		if err := unix.Mkfifo(filepath.Join(root, "queue"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("endpoint", filepath.Join(root, "link")); err != nil {
			t.Fatal(err)
		}
	}
	if err := compareTree(source, target); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ path, change, want string }{
		{"endpoint", "file", "type mismatch"},
		{"extra", "file", "unexpected restored path"},
		{"ordinary.sock", "remove", "missing"},
		{"ipc-socket", "remove", "missing"},
		{"ipc-socket", "file", "content mismatch"},
		{"queue", "remove", "missing"},
		{"queue", "file", "type mismatch"},
		{"link", "remove", "missing"},
		{"link", "link", "symlink target mismatch"},
	} {
		t.Run(test.path+"-"+test.change, func(t *testing.T) {
			path := filepath.Join(target, test.path)
			save := filepath.Join(t.TempDir(), "save")
			if err := os.Rename(path, save); err == nil {
				defer func() {
					if err := os.Rename(save, path); err != nil {
						t.Fatal(err)
					}
				}()
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			switch test.change {
			case "file":
				if err := os.WriteFile(path, []byte("diff"), 0600); err != nil {
					t.Fatal(err)
				}
				defer os.Remove(path)
			case "link":
				if err := os.Symlink("changed", path); err != nil {
					t.Fatal(err)
				}
				defer os.Remove(path)
			}
			if err := compareTree(source, target); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("compareTree returned %v, want %q", err, test.want)
			}
		})
	}
	link := filepath.Join(target, "link")
	absent := filepath.Join(target, "missing")
	for _, pair := range [][2]string{{absent, link}, {link, absent}, {absent, absent}} {
		if err := compareSymlinks(pair[0], pair[1], "link"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("lost readlink error: %v", err)
		}
	}
}

func TestVerifyRetryProvesIdentityAndRunsOnlyRemainingSteps(t *testing.T) {
	t.Parallel()
	ref := workerRepository(t)
	id := workerRun(t, "20260804t020304.000000000z-2222222222222222")
	at := time.Date(2026, 8, 4, 1, 0, 0, 123, time.UTC)
	completed := workerSnapshot(t, strings.Repeat("a", 64), at, ref, id, true, false)
	verified := workerSnapshot(t, strings.Repeat("b", 64), at, ref, id, true, true)
	wrongTime := completed
	wrongTime.Time = at.Add(time.Nanosecond)
	wrongSource := completed
	wrongSource.Tags = append([]string(nil), completed.Tags...)
	wrongSource.Tags[0] = "cluster:elsewhere"
	unchanged := verified
	unchanged.ID = completed.ID
	shifted := verified
	shifted.Time = wrongTime.Time
	for _, tc := range []struct {
		name                string
		before, after       []repository.Snapshot
		fail                string
		commandErr          error
		mismatch, skipPrune bool
		want                []string
	}{
		{name: "missing", before: []repository.Snapshot{}, want: []string{"snapshots"}},
		{name: "duplicate", before: []repository.Snapshot{completed, completed}, want: []string{"snapshots"}},
		{name: "wrong source", before: []repository.Snapshot{wrongSource}, want: []string{"snapshots"}},
		{name: "wrong time", before: []repository.Snapshot{wrongTime}, want: []string{"snapshots"}},
		{name: "wrong completed ID", before: []repository.Snapshot{workerSnapshot(t, verified.ID, at, ref, id, true, false)}, want: []string{"snapshots"}},
		{name: "incomplete", before: []repository.Snapshot{workerSnapshot(t, completed.ID, at, ref, id, false, false)}, want: []string{"snapshots"}},
		{name: "already verified", before: []repository.Snapshot{unchanged}, want: []string{"snapshots"}},
		{name: "capacity", commandErr: errTargetENOSPC, want: []string{"snapshots", "restore"}},
		{name: "diagnostic text alone", commandErr: errors.New("write /verify/retry/data: no space left on device"), want: []string{"snapshots", "restore"}},
		{name: "compare", mismatch: true, want: []string{"snapshots", "restore"}},
		{name: "tag", fail: "tag", want: []string{"snapshots", "restore", "tag"}},
		{name: "unchanged verified ID", after: []repository.Snapshot{unchanged}, want: []string{"snapshots", "restore", "tag", "snapshots"}},
		{name: "changed verified time", after: []repository.Snapshot{shifted}, want: []string{"snapshots", "restore", "tag", "snapshots"}},
		{name: "missing verified tag", after: []repository.Snapshot{completed}, want: []string{"snapshots", "restore", "tag", "snapshots"}},
		{name: "retention", fail: "forget", want: []string{"snapshots", "restore", "tag", "snapshots", "forget"}},
		{name: "prune", fail: "prune", want: []string{"snapshots", "restore", "tag", "snapshots", "forget", "prune"}},
		{name: "success without prune", skipPrune: true, want: []string{"snapshots", "restore", "tag", "snapshots", "forget"}},
		{name: "success", want: []string{"snapshots", "restore", "tag", "snapshots", "forget", "prune"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := BackupInput{Repository: ref, MountRoot: "/repository", ClonePath: t.TempDir(), VerificationPath: t.TempDir(), RunID: id, VerificationDue: true, PruneDue: !tc.skipPrune, RetentionPolicy: mustPolicy(t, 3, 2)}
			if tc.mismatch {
				if err := os.WriteFile(filepath.Join(input.ClonePath, "missing"), []byte("data"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if tc.before == nil {
				tc.before = []repository.Snapshot{completed}
			}
			if tc.after == nil {
				tc.after = []repository.Snapshot{verified}
			}
			fake := &scriptedCommand{snapshots: [][]repository.Snapshot{tc.before, tc.after}, failCommand: tc.fail, restoreError: tc.commandErr}
			var termination bytes.Buffer
			w := Worker{Restic: fake, TerminationLog: &termination}
			result, err := w.RunVerifyRetry(context.Background(), input, completed.ID, timestamp(at))
			var calls []string
			for _, call := range fake.calls {
				calls = append(calls, call[2])
			}
			if !slices.Equal(calls, tc.want) {
				t.Fatalf("commands=%q want %q, error=%v", calls, tc.want, err)
			}
			if decoded, decodeErr := run.Decode(termination.Bytes()); decodeErr != nil || decoded != result {
				t.Fatalf("result=%+v, %v", decoded, decodeErr)
			}
			wantVerified := fake.hasCall("forget")
			wantSuccess := wantVerified && tc.fail == ""
			if (err == nil) != wantSuccess || result.Operation != run.OperationBackup || !result.Backup.Succeeded || result.BackupCompletedAt != timestamp(at) ||
				!result.Verification.Attempted || result.Verification.Succeeded != wantVerified || result.Retention.Attempted != wantVerified ||
				result.Retention.Succeeded != (wantVerified && tc.fail != "forget") || result.Prune.Succeeded != (wantSuccess && !tc.skipPrune) ||
				(result.ErrorCode == run.RestoreTargetENOSPC) != (tc.commandErr == errTargetENOSPC) {
				t.Fatalf("unexpected retry result: %+v, err=%v", result, err)
			}
			wantID := completed.ID
			if wantVerified {
				wantID = verified.ID
			}
			if result.BackupSnapshotID != wantID {
				t.Fatalf("snapshot=%s want %s", result.BackupSnapshotID, wantID)
			}
			target := filepath.Join(input.VerificationPath, "retry")
			if restore := fake.callContaining("restore"); restore != nil && !slices.Equal(restore, restoreArguments("/repository/homelab/apps/data", completed.ID, input.ClonePath, target)) {
				t.Fatalf("restore=%q", restore)
			}
			if tag := fake.callContaining("tag"); tag != nil && !slices.Equal(tag[3:], []string{"--add", "verified", completed.ID}) {
				t.Fatalf("tag=%q", tag)
			}
			if forget := fake.callContaining("forget"); forget != nil && (!containsArguments(forget, "--keep-tag", "run:"+string(id)) || !containsArguments(forget, "--keep-daily", "3") || !containsArguments(forget, "--keep-weekly", "2")) {
				t.Fatalf("retention=%q", forget)
			}
			// Even an interrupted or failed attempt consumes the directory.
			sentinel := filepath.Join(target, "evidence")
			if err := os.WriteFile(sentinel, []byte("preserve"), 0600); err != nil {
				t.Fatal(err)
			}
			termination.Reset()
			duplicate, err := w.RunVerifyRetry(context.Background(), input, completed.ID, timestamp(at))
			if !errors.Is(err, os.ErrExist) || len(fake.calls) != len(calls) || !duplicate.Backup.Succeeded || duplicate.Verification.Succeeded || duplicate.ErrorCode != "" {
				t.Fatalf("duplicate=%+v, %v", duplicate, err)
			}
			if b, err := os.ReadFile(sentinel); err != nil || string(b) != "preserve" {
				t.Fatalf("lost retry evidence: %q %v", b, err)
			}
		})
	}
}
