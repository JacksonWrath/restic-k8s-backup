package restic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

const (
	// InspectionCommand is the sole combined-binary argument for the read-only
	// preflight worker. S5 must dispatch this exact argument.
	InspectionCommand = "inspect"
	// InspectionRequestEnvironment contains one JSON InspectionRequest. It is
	// constructed by S5 after validation, not from an annotation or shell.
	InspectionRequestEnvironment = "RESTIC_INSPECTION_REQUEST"
	// InspectionMountRootEnvironment names the read-only NFS mount. S5 must set
	// it to kube.NFSMountPath (/repository).
	InspectionMountRootEnvironment = "RESTIC_INSPECTION_MOUNT_ROOT"
)

// InspectionArgs returns the fixed combined-binary worker argument contract.
func InspectionArgs() []string { return []string{InspectionCommand} }

func EncodeInspectionRequest(request repository.InspectionRequest) (string, error) {
	if err := request.Validate(); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(request)
	if err != nil {
		return "", fmt.Errorf("marshal inspection request: %w", err)
	}
	return string(encoded), nil
}

func DecodeInspectionRequest(encoded string) (repository.InspectionRequest, error) {
	decoder := json.NewDecoder(io.LimitReader(strings.NewReader(encoded), int64(repository.MaxInspectionErrorBytes*16)))
	decoder.DisallowUnknownFields()
	var request repository.InspectionRequest
	if err := decoder.Decode(&request); err != nil {
		return repository.InspectionRequest{}, fmt.Errorf("decode inspection request: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return repository.InspectionRequest{}, fmt.Errorf("inspection request contains trailing JSON")
		}
		return repository.InspectionRequest{}, fmt.Errorf("decode trailing inspection request: %w", err)
	}
	if err := request.Validate(); err != nil {
		return repository.InspectionRequest{}, err
	}
	return request, nil
}

// Inspector is intentionally narrower than Worker: it can list and validate
// Restic snapshots, but exposes no repository-mutating operation.
type Inspector struct {
	Restic         Command
	TerminationLog io.Writer
}

// Inspect executes the finite read-only repository preflight and always writes
// a bounded result once a valid request identity is available. A repository
// error is returned as both a non-nil Go error and Status=error so S5 never
// mistakes a failed listing for repository absence.
func (inspector Inspector) Inspect(ctx context.Context, request repository.InspectionRequest, mountRoot string) (result repository.InspectionResult, returned error) {
	if err := request.Validate(); err != nil {
		return repository.InspectionResult{}, err
	}
	result = repository.InspectionResult{Version: repository.InspectionVersion, RunID: request.RunID, Operation: request.Operation, Repository: request.Repository, Status: repository.InspectionRepositoryError}
	defer func() {
		if err := inspector.writeResult(result); err != nil {
			returned = errors.Join(returned, fmt.Errorf("write inspection termination result: %w", err))
		} else if returned == nil {
			currentRunFound := result.CurrentRun != nil && result.CurrentRun.Found
			requestedSnapshotFound := result.RequestedSnapshot != nil && result.RequestedSnapshot.Found
			slog.Info("repository inspection completed", "cluster", request.Repository.ClusterName, "namespace", request.Repository.Namespace, "pvc", request.Repository.PVC, "operation", request.Operation, "run_id", request.RunID, "status", result.Status, "newest_complete_snapshot_id", result.NewestComplete.Snapshot.ID, "current_run_found", currentRunFound, "requested_snapshot_found", requestedSnapshotFound)
		}
	}()

	repositoryPath, err := request.Repository.Root(mountRoot)
	if err != nil {
		return inspector.fail(&result, err)
	}
	absent, err := repositoryAbsent(repositoryPath)
	if err != nil {
		return inspector.fail(&result, err)
	}
	if absent {
		result.Status = repository.InspectionRepositoryAbsent
		if request.CurrentRunID != "" {
			result.CurrentRun = &repository.InspectionLookup{}
		}
		if request.RequestedSnapshotID != "" {
			result.RequestedSnapshot = &repository.InspectionLookup{}
		}
		return result, nil
	}

	snapshots, err := inspector.snapshots(ctx, repositoryPath)
	if err != nil {
		return inspector.fail(&result, fmt.Errorf("list readable repository snapshots: %w", err))
	}
	newest, err := repository.InspectionNewestComplete(snapshots, request.Repository)
	if err != nil {
		return inspector.fail(&result, fmt.Errorf("validate newest complete snapshot: %w", err))
	}
	result.Status = repository.InspectionRepositoryReadable
	result.NewestComplete = newest
	if request.CurrentRunID != "" {
		current, err := repository.InspectionCurrentRun(snapshots, request.Repository, request.CurrentRunID)
		if err != nil {
			return inspector.fail(&result, fmt.Errorf("validate current-run snapshot: %w", err))
		}
		result.CurrentRun = &current
	}
	if request.RequestedSnapshotID != "" {
		requested, err := repository.InspectionRequestedComplete(snapshots, request.Repository, request.RequestedSnapshotID)
		if err != nil {
			return inspector.fail(&result, fmt.Errorf("validate requested snapshot: %w", err))
		}
		result.RequestedSnapshot = &requested
	}
	if err := result.ValidateFor(request); err != nil {
		return inspector.fail(&result, err)
	}
	return result, nil
}

// RunInspectionFromEnvironment is the final combined-binary library entrypoint
// S5 wires. It accepts exactly ["inspect"], decodes the structured request
// from RESTIC_INSPECTION_REQUEST, and uses RESTIC_INSPECTION_MOUNT_ROOT.
func RunInspectionFromEnvironment(ctx context.Context, args []string, getenv func(string) string, terminationLog io.Writer) (repository.InspectionResult, error) {
	if len(args) != 1 || args[0] != InspectionCommand {
		return repository.InspectionResult{}, fmt.Errorf("inspection worker requires exactly %q argument", InspectionCommand)
	}
	if getenv == nil {
		getenv = os.Getenv
	}
	request, err := DecodeInspectionRequest(getenv(InspectionRequestEnvironment))
	if err != nil {
		return repository.InspectionResult{}, err
	}
	mountRoot := getenv(InspectionMountRootEnvironment)
	if mountRoot == "" {
		return repository.InspectionResult{}, fmt.Errorf("%s is required", InspectionMountRootEnvironment)
	}
	return (Inspector{TerminationLog: terminationLog}).Inspect(ctx, request, mountRoot)
}

func (inspector Inspector) snapshots(ctx context.Context, repositoryPath string) ([]repository.Snapshot, error) {
	output, err := inspector.command().Run(ctx, "-r", repositoryPath, "snapshots", "--json", "--no-lock")
	if err != nil {
		return nil, err
	}
	var snapshots []repository.Snapshot
	if err := json.Unmarshal(output, &snapshots); err != nil {
		return nil, fmt.Errorf("decode Restic snapshots: %w", err)
	}
	return snapshots, nil
}

func (inspector Inspector) command() Command {
	if inspector.Restic == nil {
		return ExecCommand{}
	}
	return inspector.Restic
}

func (inspector Inspector) writeResult(result repository.InspectionResult) error {
	encoded, err := repository.EncodeInspectionResult(result)
	if err != nil {
		return err
	}
	if inspector.TerminationLog != nil {
		_, err := inspector.TerminationLog.Write(encoded)
		return err
	}
	file, err := os.OpenFile("/dev/termination-log", os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return fmt.Errorf("open termination log: %w", err)
	}
	defer file.Close()
	_, err = file.Write(encoded)
	return err
}

func (inspector Inspector) fail(result *repository.InspectionResult, err error) (repository.InspectionResult, error) {
	result.Status = repository.InspectionRepositoryError
	result.CurrentRun = nil
	result.NewestComplete = repository.InspectionLookup{}
	result.RequestedSnapshot = nil
	result.Error = boundedInspectionError(err)
	return *result, err
}

// repositoryAbsent accepts only an absent canonical root or an empty root with
// no config. Any other config-less root is contradictory repository content,
// not permission to initialize.
func repositoryAbsent(root string) (bool, error) {
	info, err := os.Stat(root)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("stat repository root: %w", err)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("repository root %q is not a directory", root)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return false, fmt.Errorf("read repository root: %w", err)
	}
	for _, entry := range entries {
		if entry.Name() == "config" {
			info, err := entry.Info()
			if err != nil {
				return false, fmt.Errorf("stat repository config: %w", err)
			}
			if !info.Mode().IsRegular() {
				return false, fmt.Errorf("repository config is not a regular file")
			}
			return false, nil
		}
	}
	if len(entries) == 0 {
		return true, nil
	}
	return false, fmt.Errorf("repository root %q has contents but no config", root)
}

func boundedInspectionError(err error) string {
	message := boundedError(err)
	var printable strings.Builder
	for _, character := range message {
		if !unicode.IsControl(character) {
			printable.WriteRune(character)
		}
	}
	message = strings.TrimSpace(printable.String())
	if message == "" {
		message = "inspection failed"
	}
	if len(message) > repository.MaxInspectionErrorBytes {
		message = message[:repository.MaxInspectionErrorBytes]
		for !utf8.ValidString(message) {
			message = message[:len(message)-1]
		}
	}
	message = strings.TrimSpace(message)
	if message == "" {
		return "inspection failed"
	}
	return message
}
