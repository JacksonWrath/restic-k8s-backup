//go:build resticintegration

package restic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

// The real-Restic gate deliberately uses a Docker volume instead of a host
// bind mount. That exercises the exact binary from the combined image while
// avoiding Docker Desktop file-sharing behavior becoming an accidental source
// of Restic exit status 3.
func TestRealResticWorkers(t *testing.T) {
	image := requiredIntegrationImage(t)
	restic := newDockerVolume(t, image)
	ctx := context.Background()
	ref := workerRepository(t)
	firstRun := workerRun(t, "20260804t010203.000000000z-1111111111111111")
	secondRun := workerRun(t, "20260804t020304.000000000z-2222222222222222")
	abandonedRun := workerRun(t, "20260804t030405.000000000z-3333333333333333")

	restic.shell(t, ctx, "mkdir -p /work/repository /work/clone/nested/empty; printf 'real restic contents\\n' > /work/clone/nested/payload.txt; ln -s nested/payload.txt /work/clone/payload-link")
	restic.run(t, ctx, "-r", "/work/repository", "init", "--json")

	firstCandidate := restic.backup(t, ctx, ref, firstRun, "", false)
	firstComplete := restic.tag(t, ctx, ref, firstRun, firstCandidate.ID, repository.BackupCompleteTag)
	if firstComplete.Time.IsZero() {
		t.Fatal("completed snapshot has no exact Restic time")
	}
	restic.run(t, ctx, restoreArguments("/work/repository", firstComplete.ID, "/work/clone", "/work/verify")...)
	restic.shell(t, ctx, "diff -r /work/clone /work/verify")
	firstVerified := restic.tag(t, ctx, ref, firstRun, firstComplete.ID, repository.VerifiedTag)
	if firstVerified.ID == firstComplete.ID {
		t.Fatal("Restic tag addition did not change the snapshot ID")
	}
	if tags, err := repository.ValidateProjectOwnedSnapshot(firstVerified, ref); err != nil || !tags.BackupComplete || !tags.Verified {
		t.Fatalf("verified snapshot tags = %#v, %v; want completed verified tags", tags, err)
	}
	if timestamp(firstVerified.Time) != firstVerified.Time.UTC().Format(time.RFC3339Nano) {
		t.Fatal("snapshot time is not suitable for backupCompletedAt")
	}

	// The stable run tag is the only locator across tag-induced ID changes.
	withoutVerified := restic.tagRemove(t, ctx, ref, firstRun, firstVerified.ID, repository.VerifiedTag)
	if withoutVerified.ID == firstVerified.ID {
		t.Fatal("Restic tag removal did not change the snapshot ID")
	}
	firstVerified = restic.tag(t, ctx, ref, firstRun, withoutVerified.ID, repository.VerifiedTag)

	abandoned := restic.backup(t, ctx, ref, abandonedRun, "", false)
	if tags, err := repository.ValidateProjectOwnedSnapshot(abandoned, ref); err != nil || tags.BackupComplete {
		t.Fatalf("abandoned candidate tags = %#v, %v; want incomplete candidate", tags, err)
	}
	// Candidate cleanup is exact forget only. It deliberately does not include
	// --prune, so Restic reclaims data at the ordinary later prune cadence.
	restic.run(t, ctx, "-r", "/work/repository", "forget", abandoned.ID)
	if _, err := restic.snapshotByRun(ctx, ref, abandonedRun); !errors.Is(err, repository.ErrSnapshotNotFound) {
		t.Fatalf("abandoned candidate remains after exact forget: %v", err)
	}

	secondCandidate := restic.backup(t, ctx, ref, secondRun, firstVerified.ID, false)
	if parent := restic.parent(t, ctx, secondCandidate.ID); parent != firstVerified.ID {
		t.Fatalf("backup parent = %q, want exact current completed ID %q", parent, firstVerified.ID)
	}
	secondComplete := restic.tag(t, ctx, ref, secondRun, secondCandidate.ID, repository.BackupCompleteTag)
	// Retention selects complete snapshots only, preserves the current run, and
	// has no verified grouping. An incomplete candidate must survive this step.
	retainedCandidate := restic.backup(t, ctx, ref, workerRun(t, "20260804t040506.000000000z-4444444444444444"), "", false)
	retention, err := repository.RetentionArguments(mustPolicy(t, 1, 0))
	if err != nil {
		t.Fatal(err)
	}
	retention = append(retention, "--keep-tag", "run:"+string(secondRun))
	restic.run(t, ctx, append([]string{"-r", "/work/repository", "forget"}, retention...)...)
	retainedTags, err := repository.ValidateProjectOwnedSnapshot(retainedCandidate, ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restic.snapshotByRun(ctx, ref, retainedTags.RunID); err != nil {
		t.Fatalf("retention selected incomplete candidate despite backup-complete filter: %v", err)
	}
	if _, err := restic.snapshotByRun(ctx, ref, secondRun); err != nil {
		t.Fatalf("retention did not preserve the current completed run: %v", err)
	}
	if _, err := restic.snapshotByRun(ctx, ref, firstRun); !errors.Is(err, repository.ErrSnapshotNotFound) {
		t.Fatalf("keep-daily 1 did not expire the previous worker's completed snapshot: %v", err)
	}

	restic.run(t, ctx, "-r", "/work/repository", "prune")
	restic.shell(t, ctx, "mkdir -p /work/restored; printf stale > /work/restored/unrelated.txt")
	restore := restoreArguments("/work/repository", secondComplete.ID, "/work/clone", "/work/restored")
	restic.run(t, ctx, append(restore, "--delete")...)
	restic.shell(t, ctx, "test ! -e /work/restored/unrelated.txt; diff -r /work/clone /work/restored")
}

// Hold the synthetic tmpfs clone open across containers. Both workers see
// the same read-only filesystem, including holes and any Unix sockets.
type verificationFixture struct {
	source, repository dockerVolume
	id                 run.ID
}

func newVerificationFixture(t *testing.T, size, setup string) verificationFixture {
	t.Helper()
	image := requiredIntegrationImage(t)
	source := newDockerVolume(t, image, "--opt", "type=tmpfs", "--opt", "device=tmpfs", "--opt", "o=size="+size)
	keeper, err := exec.Command("docker", "run", "--rm", "--network", "none", "--detach", "--entrypoint", "/bin/sleep", "-v", source.name+":/source", image, "600").CombinedOutput()
	if err != nil {
		t.Fatalf("hold clone: %v: %s", err, keeper)
	}
	t.Cleanup(func() {
		if out, err := exec.Command("docker", "stop", "-t", "1", strings.TrimSpace(string(keeper))).CombinedOutput(); err != nil {
			t.Errorf("release clone: %v: %s", err, out)
		}
	})
	if out, err := exec.Command("docker", "run", "--rm", "--network", "none", "--entrypoint", "/bin/sh", "-v", source.name+":/source", image, "-ec", setup).CombinedOutput(); err != nil {
		t.Fatalf("prepare clone: %v: %s", err, out)
	}
	return verificationFixture{source: source, repository: newDockerVolume(t, image), id: workerRun(t, "20260804t020304.000000000z-2222222222222222")}
}

func (f verificationFixture) runWorker(t *testing.T, operation, target, options, before, after string, env ...string) (run.Result, string) {
	t.Helper()
	args := []string{"run", "--rm", "--network", "none", "--tmpfs", target + ":" + options,
		"-v", f.repository.name + ":/repository", "--entrypoint", "/bin/sh",
		"-e", "RESTIC_PASSWORD=integration-password", "-e", "RESTIC_WORKER_REPOSITORY=homelab/apps/data",
		"-e", "RESTIC_WORKER_RUN_ID=" + string(f.id)}
	if operation != "restore" {
		args = append(args, "-v", f.source.name+":/source:ro", "-e", "RESTIC_WORKER_KEEP_DAILY=7", "-e", "RESTIC_WORKER_KEEP_WEEKLY=4", "-e", "RESTIC_WORKER_VERIFY=true", "-e", "RESTIC_WORKER_PRUNE=true")
	}
	for _, e := range env {
		args = append(args, "-e", e)
	}
	args = append(args, f.repository.image, "-ec", before+`
		touch /dev/termination-log
		status=0
		backup-orchestrator "$1" || status=$?
		cp /dev/termination-log /tmp/worker-result
		`+after+`
		cat /tmp/worker-result
		exit "$status"
	`, "worker", operation)
	cmd := exec.Command("docker", args...)
	var logs bytes.Buffer
	cmd.Stderr = &logs
	message, exit := cmd.Output()
	result, err := run.Decode(message)
	if err != nil || (exit == nil) != (result.Error == "") || result.RunID != f.id {
		t.Fatalf("%s exit=%v, result=%s, decode=%v, logs=%s", operation, exit, message, err, logs.String())
	}
	return result, logs.String()
}

func (f verificationFixture) verify(t *testing.T, options string, previous *run.Result, check, wantError, wantCode string) (run.Result, string) {
	t.Helper()
	op := "backup"
	env := []string{"RESTIC_WORKER_INITIALIZE=true"}
	if previous != nil {
		op = VerifyRetryCommand
		env = []string{"RESTIC_WORKER_SNAPSHOT=" + previous.BackupSnapshotID, "RESTIC_WORKER_BACKUP_COMPLETED_AT=" + previous.BackupCompletedAt}
	}
	result, logs := f.runWorker(t, op, "/verify", options, "", check, env...)
	success := wantError == ""
	if result.Operation != run.OperationBackup || result.ErrorCode != wantCode || !result.Backup.Succeeded || !result.Verification.Attempted || result.Verification.Succeeded != success ||
		(result.VerificationCompletedAt != "") != success || result.Retention.Attempted != success || result.Retention.Succeeded != success ||
		result.Prune.Attempted != success || result.Prune.Succeeded != success || (result.Error == "") != success {
		t.Fatalf("%s result = %+v, want success=%t code=%q, logs=%s", op, result, success, wantCode, logs)
	}
	if previous != nil && (result.BackupCompletedAt != previous.BackupCompletedAt || (result.BackupSnapshotID != previous.BackupSnapshotID) != success || strings.Contains(logs, "INFO backup completed")) {
		t.Fatalf("retry identity: first=%+v, retry=%+v", *previous, result)
	}
	if !success {
		for _, want := range []string{"restore exact snapshot for verification", "restic restore: exit status 1", wantError, "available=", "free_inodes=", "matched_write_errors=", fmt.Sprintf("complete_evidence=%t", wantCode == run.RestoreTargetENOSPC)} {
			if !strings.Contains(logs, want) || !strings.Contains(result.Error, want) {
				t.Errorf("missing %q in logs %q or worker result %q", want, logs, result.Error)
			}
		}
	}
	ref := workerRepository(t)
	output := f.repository.run(t, context.Background(), "-r", "/work/homelab/apps/data", "snapshots", "--json")
	var snapshots []repository.Snapshot
	if err := json.Unmarshal(output, &snapshots); err != nil {
		t.Fatal(err)
	}
	snapshot, err := repository.FindSnapshotByRun(snapshots, ref, f.id)
	if err != nil || len(snapshots) != 1 {
		t.Fatalf("expected exactly one snapshot: %v, %v", snapshots, err)
	}
	tags, err := repository.ValidateProjectOwnedSnapshot(snapshot, ref)
	if err != nil || snapshot.ID != result.BackupSnapshotID || !tags.BackupComplete || tags.Verified != success ||
		tags.RunID != f.id || timestamp(snapshot.Time) != result.BackupCompletedAt {
		t.Fatalf("snapshot = %+v, %v; want completed ID %s, verified=%t", snapshot, err, result.BackupSnapshotID, success)
	}
	t.Logf("%s on %s: verified=%t, code=%q, snapshot=%s", op, options, success, result.ErrorCode, snapshot.ID)
	return result, logs
}

func (f verificationFixture) recover(t *testing.T, snapshotID, options, before, check string, allow bool, wantCode string) {
	t.Helper()
	f.id = workerRun(t, "20260804t030405.000000000z-3333333333333333")
	result, logs := f.runWorker(t, "restore", "/target", options, before, check, "RESTIC_WORKER_SNAPSHOT="+snapshotID, fmt.Sprintf("RESTIC_WORKER_ALLOW_NON_EMPTY=%t", allow))
	if !result.Restore.Attempted || result.Restore.Succeeded != (wantCode == "") || result.ErrorCode != wantCode || result.Restore.Succeeded && result.RestoreSnapshotID != snapshotID {
		t.Fatalf("restore result=%+v, logs=%s", result, logs)
	}
}

func TestRealResticCapacityRetry(t *testing.T) {
	const setup = `
		mkdir -p /source/nested/renamed
		dd if=/dev/zero bs=4096 count=1 status=none | tr '\000' x > /tmp/block
		dd if=/tmp/block bs=4096 seek=95 of=/source/tail status=none
		cp /tmp/block /source/nested/short
		dd if=/tmp/block bs=4096 seek=95 of=/source/nested/short conv=notrunc status=none
		cp /tmp/block '/source/nested/renamed/long gap'
		dd if=/tmp/block bs=4096 seek=1025 of='/source/nested/renamed/long gap' conv=notrunc status=none
		dd if=/dev/urandom bs=4096 count=2043 of=/source/data status=none
		test "$(stat -f -c '%a' /source)" -eq 0
	`
	f := newVerificationFixture(t, "8m", setup)
	first, _ := f.verify(t, "size=8m", nil, "", "no space left on device", run.RestoreTargetENOSPC)
	retry, _ := f.verify(t, "size=16m", &first, `
		diff -r /source /verify/retry
		test "$(du -sk /verify/retry | cut -f1)" = 13044
		if backup-orchestrator verify-retry 2>/tmp/duplicate; then exit 1; fi
		grep -q 'exclusive verification retry directory' /tmp/duplicate
		diff -r /source /verify/retry
	`, "", "")
	// Separate explicit application recoveries. The smaller one leaves a
	// partial filesystem and must not trigger a worker-side retry.
	f.recover(t, retry.BackupSnapshotID, "size=8m", "", "test -e /target/data", false, run.RestoreTargetENOSPC)
	f.recover(t, retry.BackupSnapshotID, "size=16m", "", "test ! -e /source; test \"$(du -sk /target | cut -f1)\" = 13044", false, "")
}

func TestRealResticRetryStillTooSmall(t *testing.T) {
	const setup = `
		mkdir /source/lost+found
		echo rescued > /source/lost+found/item
		ln -s lost+found/item /source/link
		dd if=/dev/zero bs=1M count=58 status=none | tr '\000' a > /source/data
		printf start > /source/gap
		printf end | dd of=/source/gap bs=1 seek=33554432 conv=notrunc status=none
		test "$(stat -c %s /source/data)" -eq $((58 * 1024 * 1024))
		test "$(stat -c %s /source/gap)" -eq $((32 * 1024 * 1024 + 3))
	`
	f := newVerificationFixture(t, "64m", setup)
	first, _ := f.verify(t, "size=64m", nil, "", "no space left on device", run.RestoreTargetENOSPC)
	f.verify(t, "size=77m", &first, "", "no space left on device", run.RestoreTargetENOSPC)
	// An operator-selected larger first target on an independent backup.
	override := newVerificationFixture(t, "64m", setup)
	fresh, _ := override.verify(t, "size=96m", nil, `
		diff -r /source /verify
		test "$(readlink /verify/link)" = lost+found/item
	`, "", "")
	// Rebuild a reference tree only after recovery, for independent comparison.
	override.recover(t, fresh.BackupSnapshotID, "size=96m", "", "mkdir /source\n"+setup+`
		diff -r /source /target
		test "$(readlink /target/link)" = lost+found/item
	`, false, "")
}

func TestRealResticReservedAndSparseZeros(t *testing.T) {
	f := newVerificationFixture(t, "8m", `
		truncate -s 2M /source/hole
		fallocate -l 2M /source/reserved
		test "$(stat -c %b /source/hole)" = 0
		test "$(stat -c %b /source/reserved)" = 4096
	`)
	first, _ := f.verify(t, "size=8m", nil, `
		test "$(stat -c %b /verify/hole)" = 4096
		test "$(stat -c %b /verify/reserved)" = 4096
	`, "", "")
	f.recover(t, first.BackupSnapshotID, "size=8m", "", "test \"$(stat -c %b /target/reserved)\" = 4096", false, "")
	f.recover(t, first.BackupSnapshotID, "size=8m", "truncate -s 2M /target/reserved; touch /target/stale", `
		test ! -e /target/stale
		test "$(stat -c %b /target/reserved)" = 0
		cmp /target/reserved /target/hole
	`, true, "")
}

func TestRealResticVerificationFailureDiagnostics(t *testing.T) {
	f := newVerificationFixture(t, "8m", "echo sample > /source/payload")
	f.verify(t, "ro", nil, "", "read-only file system", "")
	full := newVerificationFixture(t, "8m", `
		dd if=/dev/zero bs=1M count=2 status=none | tr '\000' a > '/source/name: no space left on device'
	`)
	full.verify(t, "size=1m", nil, "", "no space left on device", run.RestoreTargetENOSPC)
	inodes := newVerificationFixture(t, "8m", "echo sample > /source/payload")
	inodes.verify(t, "size=8m,nr_inodes=1", nil, "", "no space left on device", "")
}

func TestRealResticRejectsMixedOrRepositoryErrors(t *testing.T) {
	f := newVerificationFixture(t, "8m", `
		mkdir /source/nested
		echo sample > /source/nested/file
		dd if=/dev/zero bs=1M count=2 status=none | tr '\000' a > /source/data
	`)
	backup, _ := f.verify(t, "size=8m", nil, "", "", "")
	for _, tc := range []struct {
		name              string
		extra             []string
		setup, diagnostic string
	}{
		{"full repository", nil, `dd if=/dev/zero of=/repository/full bs=4096 count=4096 status=none 2>/dev/null || test "$(stat -f -c %a /repository)" = 0`, "no space left on device"},
		{"corrupt repository", nil, `find /repository/homelab/apps/data/data -type f -exec truncate -s 0 {} \;`, "file is too short"},
		{"full target and read-only subtree", []string{"--tmpfs", "/target/nested:ro"}, "", "read-only file system"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Corrupt only a disposable copy. Never run a destructive command
			// against a repository mounted from outside this container.
			args := []string{"run", "--rm", "--network", "none", "-v", f.repository.name + ":/seed:ro", "--tmpfs", "/repository:size=16m", "--tmpfs", "/target:size=1m", "--entrypoint", "/bin/sh",
				"-e", "RESTIC_PASSWORD=integration-password", "-e", "RESTIC_WORKER_REPOSITORY=homelab/apps/data",
				"-e", "RESTIC_WORKER_RUN_ID=20260804t030405.000000000z-3333333333333333", "-e", "RESTIC_WORKER_ALLOW_NON_EMPTY=true", "-e", "RESTIC_WORKER_SNAPSHOT=" + backup.BackupSnapshotID}
			args = append(args, tc.extra...)
			args = append(args, f.repository.image, "-ec", `
				cp -a /seed/. /repository/
				`+tc.setup+`
				touch /dev/termination-log
				if backup-orchestrator restore; then exit 1; fi
				cat /dev/termination-log
			`)
			cmd := exec.Command("docker", args...)
			var logs bytes.Buffer
			cmd.Stderr = &logs
			data, err := cmd.Output()
			result, decodeErr := run.Decode(data)
			if err != nil || decodeErr != nil || !result.Restore.Attempted || result.Restore.Succeeded || result.ErrorCode != "" ||
				!strings.Contains(logs.String(), tc.diagnostic) || len(tc.extra) > 0 && !strings.Contains(logs.String(), "available=0") {
				t.Fatalf("unexpected result=%+v, exit=%v, decode=%v, logs=%s", result, err, decodeErr, logs.String())
			}
		})
	}
}

func TestRealResticExitThree(t *testing.T) {
	restic := newDockerVolume(t, requiredIntegrationImage(t))
	ctx := context.Background()
	restic.shell(t, ctx, "mkdir -p /work/repository")
	restic.run(t, ctx, "-r", "/work/repository", "init")
	_, err := restic.output(ctx, "-r", "/work/repository", "backup", "/proc/1/mem")
	if err == nil {
		t.Fatal("real Restic unreadable-file backup unexpectedly succeeded; exit status 3 is required coverage")
	}
	var exited *exec.ExitError
	if !errors.As(err, &exited) || exited.ExitCode() != 3 {
		t.Fatalf("real Restic unreadable-file backup error = %v; want exit status 3", err)
	}
}

func TestRealResticInspection(t *testing.T) {
	image := requiredIntegrationImage(t)
	ctx := context.Background()
	mountRoot := t.TempDir()
	ref := workerRepository(t)
	inspectionRun := workerRun(t, "20260804t050607.000000000z-5555555555555555")
	backupRun := workerRun(t, "20260804t060708.000000000z-6666666666666666")
	request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: inspectionRun, Operation: run.OperationBackup, Repository: ref, CurrentRunID: backupRun}

	// The canonical root is absent before any container is started. Inspection
	// must not invoke Restic or turn this into initialization.
	var termination bytes.Buffer
	result, err := (Inspector{TerminationLog: &termination}).Inspect(ctx, request, mountRoot)
	if err != nil || result.Status != repository.InspectionRepositoryAbsent {
		t.Fatalf("absent inspection = %#v, %v", result, err)
	}

	root, err := ref.Root(mountRoot)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	// Initialize through a writable fixture, then use only a read-only mount for
	// every actual inspection call.
	command := dockerReadOnlyCommand{image: image, root: mountRoot}
	writable := dockerBindCommand{image: image, root: mountRoot, readOnly: false}
	if _, err := writable.Run(ctx, "-r", root, "init"); err != nil {
		t.Fatal(err)
	}
	termination.Reset()
	result, err = (Inspector{Restic: command, TerminationLog: &termination}).Inspect(ctx, request, mountRoot)
	if err != nil || result.Status != repository.InspectionRepositoryReadable || result.NewestComplete.Found || result.CurrentRun == nil || result.CurrentRun.Found {
		t.Fatalf("empty inspection = %#v, %v", result, err)
	}

	clone := newDockerVolume(t, image)
	clone.shell(t, ctx, "printf inspection > /work/payload")
	tags, err := repository.BuildSnapshotTags(ref, backupRun, false, false)
	if err != nil {
		t.Fatal(err)
	}
	arguments := []string{"-r", root, "backup", "--json"}
	for _, tag := range tags.Values() {
		arguments = append(arguments, "--tag", tag)
	}
	arguments = append(arguments, "/source")
	writableWithSource := dockerBindCommand{image: image, root: mountRoot, sourceVolume: clone.name}
	if output, err := writableWithSource.Run(ctx, arguments...); err != nil {
		t.Fatalf("create writable inspection fixture snapshot: %v: %s", err, output)
	}
	termination.Reset()
	result, err = (Inspector{Restic: command, TerminationLog: &termination}).Inspect(ctx, request, mountRoot)
	if err != nil || result.CurrentRun == nil || !result.CurrentRun.Found || result.CurrentRun.Snapshot.BackupComplete || result.NewestComplete.Found {
		t.Fatalf("incomplete current-run inspection = %#v, %v", result, err)
	}

	list, err := writable.Run(ctx, "-r", root, "snapshots", "--json")
	if err != nil {
		t.Fatal(err)
	}
	var snapshots []repository.Snapshot
	if err := json.Unmarshal(list, &snapshots); err != nil {
		t.Fatal(err)
	}
	candidate, err := repository.FindSnapshotByRun(snapshots, ref, backupRun)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writable.Run(ctx, "-r", root, "tag", "--add", repository.BackupCompleteTag, candidate.ID); err != nil {
		t.Fatal(err)
	}
	list, err = writable.Run(ctx, "-r", root, "snapshots", "--json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(list, &snapshots); err != nil {
		t.Fatal(err)
	}
	complete, err := repository.FindSnapshotByRun(snapshots, ref, backupRun)
	if err != nil {
		t.Fatal(err)
	}
	if complete.ID == candidate.ID {
		t.Fatal("backup-complete tag did not replace the snapshot ID")
	}
	request.RequestedSnapshotID = complete.ID
	termination.Reset()
	result, err = (Inspector{Restic: command, TerminationLog: &termination}).Inspect(ctx, request, mountRoot)
	if err != nil || result.CurrentRun == nil || !result.CurrentRun.Found || result.CurrentRun.Snapshot.ID != complete.ID || !result.CurrentRun.Snapshot.BackupComplete || !result.NewestComplete.Found || !result.RequestedSnapshot.Found || result.RequestedSnapshot.Snapshot.ID != complete.ID {
		t.Fatalf("complete exact inspection = %#v, %v", result, err)
	}
	if decoded, err := repository.DecodeInspectionResult(termination.Bytes()); err != nil || decoded.ValidateFor(request) != nil {
		t.Fatalf("inspection termination result = %#v, %v", decoded, err)
	}

	unauthorized := dockerBindCommand{image: image, root: mountRoot, readOnly: true, password: "wrong"}
	termination.Reset()
	result, err = (Inspector{Restic: unauthorized, TerminationLog: &termination}).Inspect(ctx, request, mountRoot)
	if err == nil || result.Status != repository.InspectionRepositoryError {
		t.Fatalf("authentication failure = %#v, %v", result, err)
	}
}

type dockerVolume struct {
	image string
	name  string
}

type dockerBindCommand struct {
	image        string
	root         string
	sourceVolume string
	readOnly     bool
	password     string
}

func (command dockerBindCommand) Run(ctx context.Context, arguments ...string) ([]byte, error) {
	password := command.password
	if password == "" {
		password = "integration-password"
	}
	volume := command.root + ":/repository"
	if command.readOnly {
		volume += ":ro"
	}
	converted := append([]string(nil), arguments...)
	for index := 0; index+1 < len(converted); index++ {
		if converted[index] == "-r" && strings.HasPrefix(converted[index+1], command.root) {
			converted[index+1] = "/repository" + strings.TrimPrefix(converted[index+1], command.root)
		}
		if strings.HasPrefix(converted[index], command.root+string(filepath.Separator)) {
			converted[index] = "/repository" + strings.TrimPrefix(converted[index], command.root)
		}
	}
	args := []string{"run", "--rm", "--entrypoint", "/usr/local/bin/restic", "-e", "RESTIC_PASSWORD=" + password, "-v", volume}
	if command.sourceVolume != "" {
		args = append(args, "-v", command.sourceVolume+":/source:ro")
	}
	args = append(args, command.image)
	args = append(args, converted...)
	return exec.CommandContext(ctx, "docker", args...).CombinedOutput()
}

type dockerReadOnlyCommand struct{ image, root string }

func (command dockerReadOnlyCommand) Run(ctx context.Context, arguments ...string) ([]byte, error) {
	return (dockerBindCommand{image: command.image, root: command.root, readOnly: true}).Run(ctx, arguments...)
}

func newDockerVolume(t *testing.T, image string, options ...string) dockerVolume {
	t.Helper()
	name := fmt.Sprintf("restic-s4-%d", time.Now().UnixNano())
	args := append([]string{"volume", "create"}, options...)
	if output, err := exec.Command("docker", append(args, name)...).CombinedOutput(); err != nil {
		t.Fatalf("create Docker integration volume: %v: %s", err, output)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "volume", "rm", "-f", name).Run() })
	return dockerVolume{image: image, name: name}
}

func (volume dockerVolume) run(t *testing.T, ctx context.Context, arguments ...string) []byte {
	t.Helper()
	output, err := volume.output(ctx, arguments...)
	if err != nil {
		t.Fatalf("run real Restic %q: %v: %s", arguments, err, output)
	}
	return output
}

func (volume dockerVolume) output(ctx context.Context, arguments ...string) ([]byte, error) {
	command := []string{"run", "--rm", "--entrypoint", "/usr/local/bin/restic", "-e", "RESTIC_PASSWORD=integration-password", "-v", volume.name + ":/work", volume.image}
	command = append(command, arguments...)
	return exec.CommandContext(ctx, "docker", command...).CombinedOutput()
}

func (volume dockerVolume) shell(t *testing.T, ctx context.Context, script string) {
	t.Helper()
	command := []string{"run", "--rm", "--entrypoint", "/bin/sh", "-e", "RESTIC_PASSWORD=integration-password", "-v", volume.name + ":/work", volume.image, "-ec", script}
	output, err := exec.CommandContext(ctx, "docker", command...).CombinedOutput()
	if err != nil {
		t.Fatalf("run Docker integration fixture: %v: %s", err, output)
	}
}

func (volume dockerVolume) backup(t *testing.T, ctx context.Context, ref repository.RepositoryRef, id run.ID, parent string, complete bool) repository.Snapshot {
	t.Helper()
	tags, err := repository.BuildSnapshotTags(ref, id, complete, false)
	if err != nil {
		t.Fatal(err)
	}
	// Each run starts in a different worker Pod with its own hostname.
	arguments := []string{"-r", "/work/repository", "backup", "--json", "--host", string(id)}
	for _, tag := range tags.Values() {
		arguments = append(arguments, "--tag", tag)
	}
	if parent != "" {
		arguments = append(arguments, "--parent", parent)
	}
	arguments = append(arguments, "/work/clone")
	volume.run(t, ctx, arguments...)
	snapshot, err := volume.snapshotByRun(ctx, ref, id)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func (volume dockerVolume) tag(t *testing.T, ctx context.Context, ref repository.RepositoryRef, id run.ID, snapshotID, tag string) repository.Snapshot {
	t.Helper()
	volume.run(t, ctx, "-r", "/work/repository", "tag", "--add", tag, snapshotID)
	snapshot, err := volume.snapshotByRun(ctx, ref, id)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func (volume dockerVolume) tagRemove(t *testing.T, ctx context.Context, ref repository.RepositoryRef, id run.ID, snapshotID, tag string) repository.Snapshot {
	t.Helper()
	volume.run(t, ctx, "-r", "/work/repository", "tag", "--remove", tag, snapshotID)
	snapshot, err := volume.snapshotByRun(ctx, ref, id)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func (volume dockerVolume) snapshotByRun(ctx context.Context, ref repository.RepositoryRef, id run.ID) (repository.Snapshot, error) {
	output, err := volume.output(ctx, "-r", "/work/repository", "snapshots", "--json")
	if err != nil {
		return repository.Snapshot{}, err
	}
	var snapshots []repository.Snapshot
	if err := json.Unmarshal(output, &snapshots); err != nil {
		return repository.Snapshot{}, err
	}
	return repository.FindSnapshotByRun(snapshots, ref, id)
}

func (volume dockerVolume) parent(t *testing.T, ctx context.Context, id string) string {
	t.Helper()
	output := volume.run(t, ctx, "-r", "/work/repository", "snapshots", "--json", id)
	var snapshots []struct {
		ID     string `json:"id"`
		Parent string `json:"parent"`
	}
	if err := json.Unmarshal(output, &snapshots); err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 1 || snapshots[0].ID != id {
		t.Fatalf("snapshot parent lookup = %#v, want exact snapshot %s", snapshots, id)
	}
	return snapshots[0].Parent
}

func requiredIntegrationImage(t *testing.T) string {
	t.Helper()
	image := os.Getenv("RESTIC_INTEGRATION_IMAGE")
	if image == "" {
		t.Fatal("RESTIC_INTEGRATION_IMAGE is required; run make restic-integration")
	}
	return image
}

func TestRealResticSocketAndHardLinks(t *testing.T) {
	const setup = `
		mkdir -p /source/nested /source/lost+found
		ln -s /source/bound /dev/log
		busybox syslogd -n -O /dev/null &
		pid=$!
		for i in $(seq 1 100); do test -S /source/bound && break; sleep 0.02; done
		ln /source/bound /source/nested/endpoint
		kill "$pid"
		wait "$pid" || true
		rm -f /source/bound
		test -S /source/nested/endpoint
		mkfifo /source/pipe
		ln -s absent /source/dangling
		ln -s nested/endpoint /source/to-socket
		echo saved > /source/lost+found/item
		echo regular > /source/ipc-socket
		touch /source/empty
		echo sample > /source/nested/data
		ln /source/nested/data /source/ordinary.sock
		chmod 0640 /source/nested/data
		touch -t 202001020304.05 /source/nested/data
	`
	const check = `
		test ! -e /verify/nested/endpoint
		test -p /verify/pipe
		test -f /verify/empty
		test "$(readlink /verify/dangling)" = absent
		test "$(readlink /verify/to-socket)" = nested/endpoint
		test "$(stat -c %i /verify/ordinary.sock)" = "$(stat -c %i /verify/nested/data)"
		test "$(stat -c '%a:%Y' /verify/nested/data)" = "$(stat -c '%a:%Y' /source/nested/data)"
		test "$(cat /verify/ipc-socket)" = regular
		test "$(cat /verify/lost+found/item)" = saved
	`
	_, logs := newVerificationFixture(t, "8m", setup).verify(t, "size=8m", nil, check, "", "")
	if !strings.Contains(logs, "omitted_unix_sockets=1") {
		t.Fatalf("expected one socket omission: %s", logs)
	}
}
