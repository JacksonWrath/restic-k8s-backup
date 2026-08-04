package restic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

func inspectionInput(t *testing.T) repository.InspectionRequest {
	t.Helper()
	ref := workerRepository(t)
	id := workerRun(t, "20260804t120000.000000000z-0123456789abcdef")
	return repository.InspectionRequest{Version: repository.InspectionVersion, RunID: id, Operation: run.OperationBackup, Repository: ref, CurrentRunID: id, RequestedSnapshotID: strings.Repeat("a", 64)}
}

func TestInspectorClassifiesAbsentAndNeverUsesMutatingArgv(t *testing.T) {
	request := inspectionInput(t)
	var termination bytes.Buffer
	command := &scriptedCommand{}
	result, err := (Inspector{Restic: command, TerminationLog: &termination}).Inspect(context.Background(), request, t.TempDir())
	if err != nil || result.Status != repository.InspectionRepositoryAbsent || len(command.calls) != 0 {
		t.Fatalf("absent inspection = %#v, %v, calls=%q", result, err, command.calls)
	}
	decoded, err := repository.DecodeInspectionResult(termination.Bytes())
	if err != nil || decoded.ValidateFor(request) != nil {
		t.Fatalf("termination result = %#v, %v", decoded, err)
	}
}

func TestInspectorReturnsReadableFactsAndListingErrors(t *testing.T) {
	request := inspectionInput(t)
	root := t.TempDir()
	path, err := request.Repository.Root(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "config"), []byte("config"), 0o600); err != nil {
		t.Fatal(err)
	}
	complete := workerSnapshot(t, request.RequestedSnapshotID, time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC), request.Repository, request.RunID, true, false)
	output, _ := json.Marshal([]repository.Snapshot{complete})
	command := fixedCommand{output: output}
	var termination bytes.Buffer
	result, err := (Inspector{Restic: command, TerminationLog: &termination}).Inspect(context.Background(), request, root)
	if err != nil || result.Status != repository.InspectionRepositoryReadable || !result.CurrentRun.Found || !result.NewestComplete.Found || !result.RequestedSnapshot.Found {
		t.Fatalf("readable inspection = %#v, %v", result, err)
	}
	failing := fixedCommand{err: errors.New("authentication failed")}
	result, err = (Inspector{Restic: failing, TerminationLog: &termination}).Inspect(context.Background(), request, root)
	if err == nil || result.Status != repository.InspectionRepositoryError || result.Error == "" {
		t.Fatalf("unreadable inspection = %#v, %v", result, err)
	}
}

func TestInspectionEnvironmentContract(t *testing.T) {
	request := inspectionInput(t)
	encoded, err := EncodeInspectionRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	if args := InspectionArgs(); len(args) != 1 || args[0] != InspectionCommand {
		t.Fatalf("args = %q", args)
	}
	if _, err := RunInspectionFromEnvironment(context.Background(), InspectionArgs(), func(name string) string {
		if name == InspectionRequestEnvironment {
			return encoded
		}
		if name == InspectionMountRootEnvironment {
			return t.TempDir()
		}
		return ""
	}, &bytes.Buffer{}); err != nil {
		t.Fatalf("environment entrypoint: %v", err)
	}
}

type fixedCommand struct {
	output []byte
	err    error
}

func (command fixedCommand) Run(context.Context, ...string) ([]byte, error) {
	return command.output, command.err
}
