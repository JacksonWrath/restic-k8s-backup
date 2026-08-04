package repository

import (
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

func inspectionRequest(t *testing.T) InspectionRequest {
	t.Helper()
	ref, err := NewRepositoryRef("homelab", "apps", "data")
	if err != nil {
		t.Fatal(err)
	}
	id, err := run.ParseID("20260804t120000.000000000z-0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	return InspectionRequest{Version: InspectionVersion, RunID: id, Operation: run.OperationBackup, Repository: ref, CurrentRunID: id, RequestedSnapshotID: strings.Repeat("a", 64)}
}

func inspectionSnapshot(t *testing.T, id string, ref RepositoryRef, runID run.ID, complete bool) Snapshot {
	t.Helper()
	tags, err := BuildSnapshotTags(ref, runID, complete, false)
	if err != nil {
		t.Fatal(err)
	}
	return Snapshot{ID: id, Time: time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC), Tags: tags.Values()}
}

func TestInspectionResultIsBoundedStrictAndBoundToRequest(t *testing.T) {
	request := inspectionRequest(t)
	result := InspectionResult{Version: InspectionVersion, RunID: request.RunID, Operation: request.Operation, Repository: request.Repository, Status: InspectionRepositoryReadable,
		CurrentRun: &InspectionLookup{}, NewestComplete: InspectionLookup{}, RequestedSnapshot: &InspectionLookup{}}
	encoded, err := EncodeInspectionResult(result)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > run.MaxTerminationMessageBytes {
		t.Fatalf("encoded result is %d bytes", len(encoded))
	}
	decoded, err := DecodeInspectionResult(encoded)
	if err != nil || decoded.ValidateFor(request) != nil {
		t.Fatalf("decoded inspection result = %#v, %v", decoded, err)
	}
	if _, err := DecodeInspectionResult(append(encoded, []byte(`{"extra":true}`)...)); err == nil {
		t.Fatal("trailing JSON was accepted")
	}
	result.Status = InspectionRepositoryError
	result.CurrentRun, result.RequestedSnapshot = nil, nil
	result.Error = strings.Repeat("x", MaxInspectionErrorBytes+1)
	if err := result.Validate(); err == nil {
		t.Fatal("oversized inspection error was accepted")
	}
}

func TestInspectionSelectorsFailClosed(t *testing.T) {
	request := inspectionRequest(t)
	incomplete := inspectionSnapshot(t, request.RequestedSnapshotID, request.Repository, request.RunID, false)
	if _, err := InspectionRequestedComplete([]Snapshot{incomplete}, request.Repository, request.RequestedSnapshotID); err == nil {
		t.Fatal("incomplete requested snapshot was accepted")
	}
	complete := inspectionSnapshot(t, strings.Repeat("b", 64), request.Repository, request.RunID, true)
	if _, err := InspectionNewestComplete([]Snapshot{complete, inspectionSnapshot(t, strings.Repeat("c", 64), request.Repository, request.RunID, true)}, request.Repository); err == nil {
		t.Fatal("equal-time newest snapshots were accepted")
	}
	foreign := complete
	foreign.Tags = append([]string(nil), complete.Tags...)
	foreign.Tags[0] = "cluster:other"
	if _, err := InspectionCurrentRun([]Snapshot{foreign}, request.Repository, request.RunID); err == nil {
		t.Fatal("foreign snapshot was accepted")
	}
}
