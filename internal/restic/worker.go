package restic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
	"unicode"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

// Command runs one Restic command. Implementations must pass only structured
// arguments; worker inputs never become shell source.
type Command interface {
	Run(context.Context, ...string) ([]byte, error)
}

// ExecCommand invokes the Restic binary installed in the combined worker
// image. Environment is intentionally supplied separately from arguments so
// RESTIC_PASSWORD is never exposed in an argv list.
type ExecCommand struct {
	Binary string
	Env    []string
}

const maxCommandDiagnosticBytes = 4 * 1024

func (command ExecCommand) Run(ctx context.Context, args ...string) ([]byte, error) {
	binary := command.Binary
	if binary == "" {
		binary = "restic"
	}
	process := exec.CommandContext(ctx, binary, args...)
	if command.Env != nil {
		process.Env = append([]string(nil), command.Env...)
	}
	if len(args) >= 3 && args[0] == "-r" && args[2] == "restore" {
		// Never fall back to buffering restore output if its argument contract changes.
		if len(args) < 7 || args[4] != "--target" || !filepath.IsAbs(args[5]) || args[6] != "--json" {
			return nil, errors.New("restic restore requires an absolute target and JSON output")
		}
		return nil, runRestoreCommand(ctx, process, args[5])
	}
	// Output keeps warnings out of snapshot JSON and captures a bounded
	// prefix and suffix of stderr on nonzero exit.
	output, err := process.Output()
	if err == nil {
		return output, nil
	}
	// Worker commands put the repository option before the subcommand.
	if len(args) >= 3 && args[0] == "-r" {
		args = args[2:]
	}
	if len(args) == 0 {
		return output, fmt.Errorf("restic: %w", err)
	}
	failure := fmt.Errorf("restic %s: %w", args[0], err)
	var exited *exec.ExitError
	if !errors.As(err, &exited) {
		return output, failure
	}
	detail := exited.Stderr
	exited.Stderr = nil // Keep only the sanitized diagnostic on the returned error.
	for _, value := range process.Environ() {
		if password, ok := strings.CutPrefix(value, "RESTIC_PASSWORD="); ok && password != "" {
			detail = bytes.ReplaceAll(detail, []byte(password), []byte("[redacted]"))
		}
	}
	if message := diagnosticText(string(detail), maxCommandDiagnosticBytes); message != "" {
		failure = fmt.Errorf("%w: %s", failure, message)
	}
	return output, failure
}

const DefaultLockCleanupTimeout = time.Minute

const VerifyRetryCommand = "verify-retry"

// BackupSourcePath is the fixed in-container clone path. Restore operations
// select this exact snapshot subpath so PVC trees are restored at their root.
const BackupSourcePath = "/source"

// Worker owns one serial Restic invocation. The orchestrator proves that no
// older worker is active before constructing it; this worker never attempts to
// infer Kubernetes activity from repository contents.
type Worker struct {
	Restic             Command
	TerminationLog     io.Writer
	Now                func() time.Time
	LockCleanupTimeout time.Duration
}

// BackupInput contains only already validated orchestration decisions. In
// particular, the current-run and baseline checks belong to the orchestrator,
// while the worker owns exact Restic identities and data-path work.
type BackupInput struct {
	Repository          repository.RepositoryRef
	MountRoot           string
	ClonePath           string
	VerificationPath    string
	RunID               run.ID
	ActiveRuns          map[run.ID]struct{}
	InitializeIfMissing bool
	VerificationDue     bool
	RetentionPolicy     run.RetentionPolicy
	PruneDue            bool
}

// RestoreInput accepts only an exact snapshot ID selected and validated by the
// orchestrator. It deliberately provides no latest or prefix selector.
type RestoreInput struct {
	Repository repository.RepositoryRef
	MountRoot  string
	TargetPath string
	RunID      run.ID
	SnapshotID string
	// AllowNonEmpty is an already-consumed one-shot authorization. When true,
	// the restore destructively rolls back an existing target tree.
	AllowNonEmpty bool
}

// RunBackup executes backup, optional verification, retention, and due prune
// in one serial worker. It writes the strongest valid result even if a later
// component fails, then returns a non-nil error for any unsuccessful outcome.
func (worker Worker) RunBackup(ctx context.Context, input BackupInput) (result run.Result, returned error) {
	result = newResult(input.RunID, run.OperationBackup)
	defer worker.finishBackupResult(input, &result, &returned)

	if err := worker.validateBackupInput(input); err != nil {
		return worker.fail(&result, err)
	}
	repositoryPath, err := input.Repository.Root(input.MountRoot)
	if err != nil {
		return worker.fail(&result, err)
	}

	parentID, err := worker.prepareBackupRepository(ctx, input, repositoryPath)
	if err != nil {
		result.RepositorySetupFailed = true
		return worker.fail(&result, err)
	}
	tags, err := repository.BuildSnapshotTags(input.Repository, input.RunID, false, false)
	if err != nil {
		return worker.fail(&result, err)
	}
	arguments := []string{"-r", repositoryPath, "backup", "--json"}
	for _, tag := range tags.Values() {
		arguments = append(arguments, "--tag", tag)
	}
	if parentID != "" {
		arguments = append(arguments, "--parent", parentID)
	}
	arguments = append(arguments, input.ClonePath)
	result.Backup.Attempted = true
	if _, err := worker.command().Run(ctx, arguments...); err != nil {
		return worker.fail(&result, backupCommandError(err))
	}

	snapshots, err := worker.snapshots(ctx, repositoryPath)
	if err != nil {
		return worker.fail(&result, fmt.Errorf("read back backup snapshot: %w", err))
	}
	candidate, err := repository.FindSnapshotByRun(snapshots, input.Repository, input.RunID)
	if err != nil {
		return worker.fail(&result, fmt.Errorf("find exact backup candidate: %w", err))
	}
	if tags, err := repository.ValidateProjectOwnedSnapshot(candidate, input.Repository); err != nil || tags.BackupComplete || tags.Verified || tags.RunID != input.RunID {
		if err != nil {
			return worker.fail(&result, fmt.Errorf("validate backup candidate: %w", err))
		}
		return worker.fail(&result, fmt.Errorf("backup candidate %s has contradictory completion tags", candidate.ID))
	}
	if _, err := worker.command().Run(ctx, "-r", repositoryPath, "tag", "--add", repository.BackupCompleteTag, candidate.ID); err != nil {
		return worker.fail(&result, fmt.Errorf("add backup-complete tag: %w", err))
	}
	snapshots, err = worker.snapshots(ctx, repositoryPath)
	if err != nil {
		return worker.fail(&result, fmt.Errorf("read back completed snapshot: %w", err))
	}
	completed, err := repository.FindSnapshotByRun(snapshots, input.Repository, input.RunID)
	if err != nil {
		return worker.fail(&result, fmt.Errorf("find completed snapshot: %w", err))
	}
	completedTags, err := repository.ValidateProjectOwnedSnapshot(completed, input.Repository)
	if err != nil {
		return worker.fail(&result, fmt.Errorf("validate completed snapshot: %w", err))
	}
	if !completedTags.BackupComplete || completedTags.Verified || completed.ID == candidate.ID || !completed.Time.Equal(candidate.Time) {
		return worker.fail(&result, fmt.Errorf("completed snapshot %s has contradictory identity or tags", completed.ID))
	}
	result.Backup.Succeeded = true
	result.BackupSnapshotID = completed.ID
	result.BackupCompletedAt = timestamp(completed.Time)
	slog.Info("backup completed", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "snapshot_id_at_milestone", completed.ID, "completed_at", result.BackupCompletedAt)

	if input.VerificationDue {
		result.Verification.Attempted = true
		if err := clearDirectoryContents(input.VerificationPath); err != nil {
			return worker.fail(&result, fmt.Errorf("clear verification target contents: %w", err))
		}
	}
	return worker.verifyAndMaintain(ctx, input, repositoryPath, result)
}

func (worker Worker) finishBackupResult(input BackupInput, result *run.Result, returned *error) {
	if err := worker.writeResult(*result); err != nil {
		*returned = errors.Join(*returned, fmt.Errorf("write worker termination result: %w", err))
	} else if *returned == nil {
		slog.Info("backup worker completed", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "current_snapshot_id", result.BackupSnapshotID, "verification", result.Verification, "retention", result.Retention, "prune", result.Prune)
	}
}

// RunVerifyRetry continues a completed backup, without repository setup or a
// new backup. The frozen backup milestone survives every verification failure.
func (worker Worker) RunVerifyRetry(ctx context.Context, input BackupInput, snapshotID, completedAt string) (result run.Result, returned error) {
	result = newResult(input.RunID, run.OperationBackup)
	defer worker.finishBackupResult(input, &result, &returned)
	if err := run.ValidateSnapshotID(snapshotID); err != nil {
		return worker.fail(&result, err)
	}
	if _, err := run.ParseMilestoneTime(completedAt); err != nil {
		return worker.fail(&result, err)
	}
	result.Backup = run.ComponentResult{Attempted: true, Succeeded: true}
	result.BackupSnapshotID = snapshotID
	result.BackupCompletedAt = completedAt
	result.Verification.Attempted = true
	if !input.VerificationDue || input.InitializeIfMissing {
		return worker.fail(&result, errors.New("verification retry requires verification and an existing repository"))
	}
	if err := worker.validateBackupInput(input); err != nil {
		return worker.fail(&result, err)
	}
	repositoryPath, err := input.Repository.Root(input.MountRoot)
	if err != nil {
		return worker.fail(&result, err)
	}

	// A duplicate Pod must fail before any Restic command. Never remove or
	// empty this directory, even after a crash or an unsuccessful attempt.
	input.VerificationPath = filepath.Join(input.VerificationPath, "retry")
	if err := os.Mkdir(input.VerificationPath, 0700); err != nil {
		return worker.fail(&result, fmt.Errorf("claim exclusive verification retry directory: %w", err))
	}
	if _, err := worker.checkVerificationSnapshot(ctx, input, repositoryPath, result, false); err != nil {
		return worker.fail(&result, fmt.Errorf("validate completed snapshot for verification retry: %w", err))
	}
	return worker.verifyAndMaintain(ctx, input, repositoryPath, result)
}

// Before retry, require the exact completed ID. After tagging, only the ID
// and verified flag may change while the run and snapshot time stay fixed.
func (worker Worker) checkVerificationSnapshot(ctx context.Context, input BackupInput, repositoryPath string, result run.Result, verified bool) (string, error) {
	snapshots, err := worker.snapshots(ctx, repositoryPath)
	if err != nil {
		return "", err
	}
	snapshot, err := repository.FindSnapshotByRun(snapshots, input.Repository, input.RunID)
	if err != nil {
		return "", err
	}
	tags, err := repository.ValidateProjectOwnedSnapshot(snapshot, input.Repository)
	if err != nil {
		return "", err
	}
	changed := snapshot.ID != result.BackupSnapshotID
	if changed != verified || timestamp(snapshot.Time) != result.BackupCompletedAt || !tags.BackupComplete || tags.Verified != verified {
		return "", fmt.Errorf("snapshot %s has contradictory identity or tags", snapshot.ID)
	}
	return snapshot.ID, nil
}

func (worker Worker) verifyAndMaintain(ctx context.Context, input BackupInput, repositoryPath string, result run.Result) (run.Result, error) {
	if input.VerificationDue {
		args := restoreArguments(repositoryPath, result.BackupSnapshotID, input.ClonePath, input.VerificationPath)
		if _, err := worker.command().Run(ctx, args...); err != nil {
			return worker.failRestore(&result, fmt.Errorf("restore exact snapshot for verification: %w", err))
		}
		if err := compareRestoredTree(input.ClonePath, input.VerificationPath); err != nil {
			return worker.fail(&result, fmt.Errorf("compare restored snapshot: %w", err))
		}
		if _, err := worker.command().Run(ctx, "-r", repositoryPath, "tag", "--add", repository.VerifiedTag, result.BackupSnapshotID); err != nil {
			return worker.fail(&result, fmt.Errorf("add verified tag: %w", err))
		}
		verifiedID, err := worker.checkVerificationSnapshot(ctx, input, repositoryPath, result, true)
		if err != nil {
			return worker.fail(&result, fmt.Errorf("read back verified snapshot: %w", err))
		}
		result.BackupSnapshotID = verifiedID
		result.Verification.Succeeded = true
		result.VerificationCompletedAt = timestamp(worker.now())
		slog.Info("verification completed", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "snapshot_id_at_milestone", verifiedID, "completed_at", result.VerificationCompletedAt)
	}

	result.Retention.Attempted = true
	retentionArguments, err := repository.RetentionArguments(input.RetentionPolicy)
	if err != nil {
		return worker.fail(&result, err)
	}
	retentionArguments = append(retentionArguments, "--keep-tag", "run:"+string(input.RunID))
	retentionArguments = append([]string{"-r", repositoryPath, "forget"}, retentionArguments...)
	if _, err := worker.command().Run(ctx, retentionArguments...); err != nil {
		return worker.fail(&result, fmt.Errorf("apply retention: %w", err))
	}
	result.Retention.Succeeded = true
	slog.Info("retention completed", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "keep_daily", input.RetentionPolicy.KeepDaily, "keep_weekly", input.RetentionPolicy.KeepWeekly)

	if input.PruneDue {
		result.Prune.Attempted = true
		if _, err := worker.command().Run(ctx, "-r", repositoryPath, "prune"); err != nil {
			return worker.fail(&result, fmt.Errorf("prune repository: %w", err))
		}
		result.Prune.Succeeded = true
		result.PruneCompletedAt = timestamp(worker.now())
		slog.Info("prune completed", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "completed_at", result.PruneCompletedAt)
	}
	return result, nil
}

func (worker Worker) prepareBackupRepository(ctx context.Context, input BackupInput, repositoryPath string) (string, error) {
	snapshots, err := worker.snapshots(ctx, repositoryPath)
	if err != nil {
		if !input.InitializeIfMissing {
			return "", fmt.Errorf("open repository: %w", err)
		}
		if _, initErr := worker.command().Run(ctx, "-r", repositoryPath, "init", "--json"); initErr != nil {
			return "", fmt.Errorf("initialize absent repository: %w", initErr)
		}
		snapshots, err = worker.snapshots(ctx, repositoryPath)
		if err != nil {
			return "", fmt.Errorf("list initialized repository snapshots: %w", err)
		}
		slog.Info("repository ready", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "state", "initialized")
	} else {
		slog.Info("repository ready", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "state", "opened")
	}

	lockContext, cancel := context.WithTimeout(ctx, worker.lockCleanupTimeout())
	_, err = worker.command().Run(lockContext, "-r", repositoryPath, "unlock")
	cancel()
	if err != nil {
		return "", fmt.Errorf("remove stale Restic locks: %w", err)
	}

	abandoned, err := repository.AbandonedCandidates(snapshots, input.Repository, input.ActiveRuns)
	if err != nil {
		return "", fmt.Errorf("identify abandoned candidates: %w", err)
	}
	for _, candidate := range abandoned {
		if _, err := worker.command().Run(ctx, "-r", repositoryPath, "forget", candidate.ID); err != nil {
			return "", fmt.Errorf("forget abandoned candidate %s: %w", candidate.ID, err)
		}
	}
	slog.Info("repository cleanup completed", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "abandoned_candidates_removed", len(abandoned))

	parent, err := repository.NewestCompleteSnapshot(snapshots, input.Repository)
	if err != nil && !errors.Is(err, repository.ErrSnapshotNotFound) {
		return "", fmt.Errorf("resolve complete backup parent: %w", err)
	}
	return parent.ID, nil
}

// RunRestore restores the caller-selected exact snapshot into TargetPath.
func (worker Worker) RunRestore(ctx context.Context, input RestoreInput) (result run.Result, returned error) {
	result = newResult(input.RunID, run.OperationRestore)
	defer func() {
		if err := worker.writeResult(result); err != nil {
			returned = errors.Join(returned, fmt.Errorf("write worker termination result: %w", err))
		} else if returned == nil {
			slog.Info("restore worker completed", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "snapshot_id", result.RestoreSnapshotID)
		}
	}()
	if err := input.Repository.Validate(); err != nil {
		return worker.fail(&result, err)
	}
	if err := input.RunID.Validate(); err != nil {
		return worker.fail(&result, err)
	}
	if err := run.ValidateSnapshotID(input.SnapshotID); err != nil {
		return worker.fail(&result, fmt.Errorf("restore snapshot: %w", err))
	}
	if input.TargetPath == "" || !filepath.IsAbs(input.TargetPath) {
		return worker.fail(&result, fmt.Errorf("restore target path must be an absolute path"))
	}
	repositoryPath, err := input.Repository.Root(input.MountRoot)
	if err != nil {
		return worker.fail(&result, err)
	}
	if err := validateRestoreTarget(input.TargetPath, input.AllowNonEmpty); err != nil {
		return worker.fail(&result, err)
	}
	slog.Info("restore target validated", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "non_empty_authorized", input.AllowNonEmpty)
	result.Restore.Attempted = true
	arguments := restoreArguments(repositoryPath, input.SnapshotID, BackupSourcePath, input.TargetPath)
	if input.AllowNonEmpty {
		arguments = append(arguments, "--delete")
	}
	if _, err := worker.command().Run(ctx, arguments...); err != nil {
		return worker.failRestore(&result, fmt.Errorf("restore exact snapshot %s: %w", input.SnapshotID, err))
	}
	result.Restore.Succeeded = true
	result.RestoreSnapshotID = input.SnapshotID
	result.RestoreCompletedAt = timestamp(worker.now())
	slog.Info("restore completed", "cluster", input.Repository.ClusterName, "namespace", input.Repository.Namespace, "pvc", input.Repository.PVC, "run_id", input.RunID, "snapshot_id", input.SnapshotID, "completed_at", result.RestoreCompletedAt, "delete_existing", input.AllowNonEmpty)
	return result, nil
}

func (worker Worker) validateBackupInput(input BackupInput) error {
	if err := input.Repository.Validate(); err != nil {
		return err
	}
	if err := input.RunID.Validate(); err != nil {
		return err
	}
	if input.ClonePath == "" || !filepath.IsAbs(input.ClonePath) {
		return fmt.Errorf("clone path must be an absolute path")
	}
	if input.VerificationDue && (input.VerificationPath == "" || !filepath.IsAbs(input.VerificationPath)) {
		return fmt.Errorf("verification path must be an absolute path when verification is due")
	}
	if err := input.RetentionPolicy.Validate(); err != nil {
		return err
	}
	for id := range input.ActiveRuns {
		if err := id.Validate(); err != nil {
			return fmt.Errorf("active run: %w", err)
		}
	}
	return nil
}

func (worker Worker) snapshots(ctx context.Context, repositoryPath string) ([]repository.Snapshot, error) {
	output, err := worker.command().Run(ctx, "-r", repositoryPath, "snapshots", "--json")
	if err != nil {
		return nil, err
	}
	var snapshots []repository.Snapshot
	if err := json.Unmarshal(output, &snapshots); err != nil {
		return nil, fmt.Errorf("decode Restic snapshots: %w", err)
	}
	return snapshots, nil
}

func (worker Worker) failRestore(result *run.Result, err error) (run.Result, error) {
	if errors.Is(err, errTargetENOSPC) {
		result.ErrorCode = run.RestoreTargetENOSPC
	}
	return worker.fail(result, err)
}

// Use ordinary writes for zero ranges, which may represent reserved space.
// Leave SELinux labels under the destination's control, including on new entries.
func restoreArguments(repositoryPath, snapshotID, sourcePath, targetPath string) []string {
	return []string{"-r", repositoryPath, "restore", snapshotID + ":" + sourcePath,
		"--target", targetPath, "--json", "--exclude-xattr", "security.selinux"}
}

func (worker Worker) command() Command {
	if worker.Restic == nil {
		return ExecCommand{}
	}
	return worker.Restic
}

func (worker Worker) now() time.Time {
	if worker.Now == nil {
		return time.Now().UTC()
	}
	return worker.Now().UTC()
}

func (worker Worker) lockCleanupTimeout() time.Duration {
	if worker.LockCleanupTimeout <= 0 {
		return DefaultLockCleanupTimeout
	}
	return worker.LockCleanupTimeout
}

func (worker Worker) writeResult(result run.Result) error {
	if worker.TerminationLog != nil {
		return run.WriteTerminationLog(worker.TerminationLog, result)
	}
	file, err := os.OpenFile(run.TerminationLogPath, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return fmt.Errorf("open termination log: %w", err)
	}
	defer file.Close()
	return run.WriteTerminationLog(file, result)
}

func (worker Worker) fail(result *run.Result, err error) (run.Result, error) {
	result.Error = boundedError(err)
	return *result, err
}

func newResult(id run.ID, operation run.Operation) run.Result {
	return run.Result{Version: run.ResultVersion, RunID: id, Operation: operation}
}

func timestamp(value time.Time) string { return value.UTC().Format(time.RFC3339Nano) }

func boundedError(err error) string {
	return diagnosticText(err.Error(), run.MaxOverallErrorBytes)
}

func diagnosticText(text string, limit int) string {
	fields := strings.FieldsFunc(strings.ToValidUTF8(text, ""), func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	})
	message := strings.Join(fields, " ")
	if len(message) <= limit {
		return message
	}
	// Preserve both the failing step and Restic's final reason.
	const omitted = " ... "
	half := (limit - len(omitted)) / 2
	return strings.ToValidUTF8(message[:half]+omitted+message[len(message)-half:], "")
}

// clearDirectoryContents preserves the Kubernetes PVC mountpoint itself. A
// mounted root must never be removed or recreated by a worker.
func clearDirectoryContents(root string) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := os.RemoveAll(filepath.Join(root, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

func validateRestoreTarget(target string, allowNonEmpty bool) error {
	entries, err := os.ReadDir(target)
	if err != nil {
		return fmt.Errorf("read restore target: %w", err)
	}
	if allowNonEmpty {
		return nil
	}
	for _, entry := range entries {
		if entry.Name() != "lost+found" {
			return fmt.Errorf("restore target contains %q; a non-empty restore requires explicit authorization", entry.Name())
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("inspect allowed restore target directory: %w", err)
		}
		if entry.Type()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("restore target lost+found entry must be a directory; a non-empty restore requires explicit authorization")
		}
	}
	return nil
}

func backupCommandError(err error) error {
	var exited *exec.ExitError
	if errors.As(err, &exited) {
		switch exited.ExitCode() {
		case 3:
			return fmt.Errorf("Restic backup exited 3: incomplete candidate: %w", err)
		case 1:
			return fmt.Errorf("Restic backup exited 1: fatal failure: %w", err)
		case 0:
			return err
		default:
			return fmt.Errorf("Restic backup exited %d: %w", exited.ExitCode(), err)
		}
	}
	return fmt.Errorf("Restic backup could not be started: %w", err)
}

func compareRestoredTree(clonePath, verificationPath string) error {
	return compareTree(clonePath, verificationPath)
}

func omittedSocket(source os.FileMode, lookupErr error) bool {
	return source&os.ModeSocket != 0 && errors.Is(lookupErr, os.ErrNotExist)
}

func compareTree(expectedRoot, actualRoot string) error {
	var comparer fileComparer
	var omittedSockets int
	if err := filepath.WalkDir(expectedRoot, func(expectedPath string, expectedEntry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(expectedRoot, expectedPath)
		if err != nil {
			return err
		}
		expectedInfo, err := expectedEntry.Info()
		if err != nil {
			return err
		}
		actualPath := filepath.Join(actualRoot, relative)
		actualInfo, err := os.Lstat(actualPath)
		if err != nil {
			if omittedSocket(expectedInfo.Mode(), err) {
				omittedSockets++
				return nil
			}
			if errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("missing %s: %w", relative, err)
			}
			return fmt.Errorf("inspect restored path %s: %w", relative, err)
		}
		if expectedInfo.Mode().Type() != actualInfo.Mode().Type() {
			return fmt.Errorf("type mismatch at %s", relative)
		}
		if expectedInfo.Mode().IsRegular() {
			expected, err := os.Open(expectedPath)
			if err != nil {
				return err
			}
			defer expected.Close()
			actual, err := os.Open(actualPath)
			if err != nil {
				return err
			}
			defer actual.Close()

			equal, err := comparer.equal(expected, actual)
			if err != nil {
				return err
			}
			if !equal {
				return fmt.Errorf("file content mismatch at %s", relative)
			}
		}
		if expectedInfo.Mode()&os.ModeSymlink != 0 {
			return compareSymlinks(expectedPath, actualPath, relative)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := filepath.WalkDir(actualRoot, func(actualPath string, actualEntry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(actualRoot, actualPath)
		if err != nil {
			return err
		}
		if _, err := os.Lstat(filepath.Join(expectedRoot, relative)); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("unexpected restored path %s: %w", relative, err)
			}
			return fmt.Errorf("inspect source path %s: %w", relative, err)
		}
		return nil
	}); err != nil {
		return err
	}
	slog.Info("restored tree compared", "omitted_unix_sockets", omittedSockets)
	return nil
}

func compareSymlinks(expectedPath, actualPath, relative string) error {
	expected, err := os.Readlink(expectedPath)
	if err != nil {
		return fmt.Errorf("read source symlink %s: %w", relative, err)
	}
	actual, err := os.Readlink(actualPath)
	if err != nil {
		return fmt.Errorf("read restored symlink %s: %w", relative, err)
	}
	if expected != actual {
		return fmt.Errorf("symlink target mismatch at %s", relative)
	}
	return nil
}

// A tree walk compares one file pair at a time, so it can reuse both buffers.
type fileComparer struct {
	expected, actual [256 * 1024]byte
}

func (c *fileComparer) equal(expected, actual io.ReaderAt) (bool, error) {
	for offset := int64(0); ; offset += int64(len(c.expected)) {
		n, expectedErr := expected.ReadAt(c.expected[:], offset)
		if expectedErr != nil && expectedErr != io.EOF {
			return false, expectedErr
		}
		m, actualErr := actual.ReadAt(c.actual[:], offset)
		if actualErr != nil && actualErr != io.EOF {
			return false, actualErr
		}
		if !bytes.Equal(c.expected[:n], c.actual[:m]) {
			return false, nil
		}
		if expectedErr == io.EOF && actualErr == io.EOF {
			return true, nil
		}
	}
}
