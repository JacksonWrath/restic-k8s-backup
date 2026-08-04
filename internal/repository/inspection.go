package repository

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

const (
	InspectionVersion       = 1
	MaxInspectionErrorBytes = 512
)

// InspectionRequest is the complete, bounded question an NFS-only inspection
// Job may ask of one PVC repository. It deliberately has no mutating option.
type InspectionRequest struct {
	Version             int           `json:"version"`
	RunID               run.ID        `json:"runId"`
	Operation           run.Operation `json:"operation"`
	Repository          RepositoryRef `json:"repository"`
	CurrentRunID        run.ID        `json:"currentRunId,omitempty"`
	RequestedSnapshotID string        `json:"requestedSnapshotId,omitempty"`
}

func (request InspectionRequest) Validate() error {
	if request.Version != InspectionVersion {
		return fmt.Errorf("inspection request version must be %d", InspectionVersion)
	}
	if err := request.RunID.Validate(); err != nil {
		return fmt.Errorf("inspection request run ID: %w", err)
	}
	if err := request.Operation.Validate(); err != nil {
		return fmt.Errorf("inspection request operation: %w", err)
	}
	if err := request.Repository.Validate(); err != nil {
		return fmt.Errorf("inspection request repository: %w", err)
	}
	if request.CurrentRunID != "" {
		if err := request.CurrentRunID.Validate(); err != nil {
			return fmt.Errorf("inspection request current run ID: %w", err)
		}
	}
	if request.RequestedSnapshotID != "" {
		if err := run.ValidateSnapshotID(request.RequestedSnapshotID); err != nil {
			return fmt.Errorf("inspection request snapshot ID: %w", err)
		}
	}
	return nil
}

type InspectionStatus string

const (
	InspectionRepositoryAbsent   InspectionStatus = "absent"
	InspectionRepositoryReadable InspectionStatus = "readable"
	InspectionRepositoryError    InspectionStatus = "error"
)

// InspectionSnapshot is the only snapshot data that may cross the Job
// boundary. The source identity is bound by the enclosing repository and all
// source tags have already been validated before this value is produced.
type InspectionSnapshot struct {
	ID             string `json:"id"`
	Time           string `json:"time"`
	RunID          run.ID `json:"runId"`
	BackupComplete bool   `json:"backupComplete"`
	Verified       bool   `json:"verified"`
}

func snapshotForInspection(snapshot Snapshot, tags SnapshotTagSet) InspectionSnapshot {
	return InspectionSnapshot{ID: snapshot.ID, Time: snapshot.Time.UTC().Format(time.RFC3339Nano), RunID: tags.RunID, BackupComplete: tags.BackupComplete, Verified: tags.Verified}
}

func (snapshot InspectionSnapshot) validate() error {
	if err := run.ValidateSnapshotID(snapshot.ID); err != nil {
		return err
	}
	if err := snapshot.RunID.Validate(); err != nil {
		return err
	}
	parsed, err := time.Parse(time.RFC3339Nano, snapshot.Time)
	if err != nil || !strings.HasSuffix(snapshot.Time, "Z") || parsed.UTC().Format(time.RFC3339Nano) != snapshot.Time {
		return fmt.Errorf("snapshot time must be canonical UTC RFC3339Nano")
	}
	if snapshot.Verified && !snapshot.BackupComplete {
		return fmt.Errorf("verified snapshot must be backup-complete")
	}
	return nil
}

// InspectionLookup makes an absent current, newest, or requested snapshot an
// explicit fact instead of an inference from an omitted JSON field.
type InspectionLookup struct {
	Found    bool               `json:"found"`
	Snapshot InspectionSnapshot `json:"snapshot,omitempty"`
}

func (lookup InspectionLookup) validate() error {
	if !lookup.Found {
		if lookup.Snapshot != (InspectionSnapshot{}) {
			return fmt.Errorf("not-found inspection lookup must not contain a snapshot")
		}
		return nil
	}
	return lookup.Snapshot.validate()
}

// InspectionResult is one termination-message sized response to an
// InspectionRequest. It is a summary, never a snapshot inventory.
type InspectionResult struct {
	Version           int               `json:"version"`
	RunID             run.ID            `json:"runId"`
	Operation         run.Operation     `json:"operation"`
	Repository        RepositoryRef     `json:"repository"`
	Status            InspectionStatus  `json:"status"`
	CurrentRun        *InspectionLookup `json:"currentRun,omitempty"`
	NewestComplete    InspectionLookup  `json:"newestComplete"`
	RequestedSnapshot *InspectionLookup `json:"requestedSnapshot,omitempty"`
	Error             string            `json:"error,omitempty"`
}

func (result InspectionResult) Validate() error {
	if result.Version != InspectionVersion {
		return fmt.Errorf("inspection result version must be %d", InspectionVersion)
	}
	if err := result.RunID.Validate(); err != nil {
		return fmt.Errorf("inspection result run ID: %w", err)
	}
	if err := result.Operation.Validate(); err != nil {
		return fmt.Errorf("inspection result operation: %w", err)
	}
	if err := result.Repository.Validate(); err != nil {
		return fmt.Errorf("inspection result repository: %w", err)
	}
	if err := result.NewestComplete.validate(); err != nil {
		return fmt.Errorf("inspection newest complete: %w", err)
	}
	if result.CurrentRun != nil {
		if err := result.CurrentRun.validate(); err != nil {
			return fmt.Errorf("inspection current run: %w", err)
		}
	}
	if result.RequestedSnapshot != nil {
		if err := result.RequestedSnapshot.validate(); err != nil {
			return fmt.Errorf("inspection requested snapshot: %w", err)
		}
	}
	if err := validateInspectionError(result.Error); err != nil {
		return err
	}
	switch result.Status {
	case InspectionRepositoryAbsent:
		if result.Error != "" || result.NewestComplete.Found || lookupFound(result.CurrentRun) || lookupFound(result.RequestedSnapshot) {
			return fmt.Errorf("absent repository result cannot contain an error or snapshot")
		}
	case InspectionRepositoryReadable:
		if result.Error != "" {
			return fmt.Errorf("readable repository result must not contain an error")
		}
	case InspectionRepositoryError:
		if result.Error == "" || result.NewestComplete.Found || result.CurrentRun != nil || result.RequestedSnapshot != nil {
			return fmt.Errorf("inspection error result must contain only a bounded error")
		}
	default:
		return fmt.Errorf("unsupported inspection repository status %q", result.Status)
	}
	return nil
}

func lookupFound(lookup *InspectionLookup) bool { return lookup != nil && lookup.Found }

// ValidateFor binds a result to the exact Job request and makes the requested
// facts explicit. In particular, a restore selector can only validate a
// backup-complete snapshot.
func (result InspectionResult) ValidateFor(request InspectionRequest) error {
	if err := request.Validate(); err != nil {
		return err
	}
	if err := result.Validate(); err != nil {
		return err
	}
	if result.RunID != request.RunID || result.Operation != request.Operation || result.Repository != request.Repository {
		return fmt.Errorf("inspection result identity does not match request")
	}
	if result.Status == InspectionRepositoryError {
		return nil
	}
	if request.CurrentRunID == "" {
		if result.CurrentRun != nil {
			return fmt.Errorf("inspection result returned an unrequested current run")
		}
	} else if result.CurrentRun == nil {
		return fmt.Errorf("inspection result omitted requested current run")
	} else if result.CurrentRun.Found && result.CurrentRun.Snapshot.RunID != request.CurrentRunID {
		return fmt.Errorf("inspection current-run snapshot does not match requested run")
	}
	if result.NewestComplete.Found && !result.NewestComplete.Snapshot.BackupComplete {
		return fmt.Errorf("inspection newest snapshot is not backup-complete")
	}
	if request.RequestedSnapshotID == "" {
		if result.RequestedSnapshot != nil {
			return fmt.Errorf("inspection result returned an unrequested snapshot")
		}
	} else if result.RequestedSnapshot == nil {
		return fmt.Errorf("inspection result omitted requested snapshot")
	} else if result.RequestedSnapshot.Found && (result.RequestedSnapshot.Snapshot.ID != request.RequestedSnapshotID || !result.RequestedSnapshot.Snapshot.BackupComplete) {
		return fmt.Errorf("inspection requested snapshot is not the requested complete snapshot")
	}
	return nil
}

func EncodeInspectionResult(result InspectionResult) ([]byte, error) {
	if err := result.Validate(); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return nil, fmt.Errorf("marshal inspection result: %w", err)
	}
	if len(encoded) > run.MaxTerminationMessageBytes {
		return nil, fmt.Errorf("inspection result is %d bytes, exceeds termination-message limit of %d", len(encoded), run.MaxTerminationMessageBytes)
	}
	return encoded, nil
}

func DecodeInspectionResult(encoded []byte) (InspectionResult, error) {
	if len(encoded) > run.MaxTerminationMessageBytes {
		return InspectionResult{}, fmt.Errorf("inspection termination result is %d bytes, exceeds limit of %d", len(encoded), run.MaxTerminationMessageBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	var result InspectionResult
	if err := decoder.Decode(&result); err != nil {
		return InspectionResult{}, fmt.Errorf("decode inspection result: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return InspectionResult{}, fmt.Errorf("inspection termination result contains trailing JSON")
		}
		return InspectionResult{}, fmt.Errorf("decode trailing inspection result: %w", err)
	}
	if err := result.Validate(); err != nil {
		return InspectionResult{}, err
	}
	return result, nil
}

func validateInspectionError(value string) error {
	if value == "" {
		return nil
	}
	if !utf8.ValidString(value) || len(value) > MaxInspectionErrorBytes || strings.TrimSpace(value) != value {
		return fmt.Errorf("inspection result error must be trimmed valid UTF-8 of at most %d bytes", MaxInspectionErrorBytes)
	}
	for _, character := range value {
		if character < 0x20 || character == 0x7f {
			return fmt.Errorf("inspection result error must not contain control characters")
		}
	}
	return nil
}

// ValidateInspectionInventory validates every returned snapshot before any
// inspection selector is applied. A malformed or foreign snapshot therefore
// makes repository inspection fail closed instead of disappearing from a
// narrow selector.
func ValidateInspectionInventory(snapshots []Snapshot, ref RepositoryRef) error {
	for _, snapshot := range snapshots {
		if _, err := ValidateProjectOwnedSnapshot(snapshot, ref); err != nil {
			return fmt.Errorf("inspection snapshot %q: %w", snapshot.ID, err)
		}
	}
	return nil
}

func InspectionCurrentRun(snapshots []Snapshot, ref RepositoryRef, id run.ID) (InspectionLookup, error) {
	if err := ValidateInspectionInventory(snapshots, ref); err != nil {
		return InspectionLookup{}, err
	}
	snapshot, err := FindSnapshotByRun(snapshots, ref, id)
	if err != nil {
		if errors.Is(err, ErrSnapshotNotFound) {
			return InspectionLookup{}, nil
		}
		return InspectionLookup{}, err
	}
	tags, err := ValidateProjectOwnedSnapshot(snapshot, ref)
	if err != nil {
		return InspectionLookup{}, err
	}
	return InspectionLookup{Found: true, Snapshot: snapshotForInspection(snapshot, tags)}, nil
}

func InspectionNewestComplete(snapshots []Snapshot, ref RepositoryRef) (InspectionLookup, error) {
	if err := ValidateInspectionInventory(snapshots, ref); err != nil {
		return InspectionLookup{}, err
	}
	snapshot, err := NewestCompleteSnapshot(snapshots, ref)
	if err != nil {
		if errors.Is(err, ErrSnapshotNotFound) {
			return InspectionLookup{}, nil
		}
		return InspectionLookup{}, err
	}
	tags, err := ValidateProjectOwnedSnapshot(snapshot, ref)
	if err != nil {
		return InspectionLookup{}, err
	}
	return InspectionLookup{Found: true, Snapshot: snapshotForInspection(snapshot, tags)}, nil
}

// InspectionRequestedComplete validates one exact full snapshot ID. A
// present incomplete candidate is deliberately not an acceptable restore
// selector and fails closed rather than becoming a not-found answer.
func InspectionRequestedComplete(snapshots []Snapshot, ref RepositoryRef, id string) (InspectionLookup, error) {
	if err := run.ValidateSnapshotID(id); err != nil {
		return InspectionLookup{}, err
	}
	if err := ValidateInspectionInventory(snapshots, ref); err != nil {
		return InspectionLookup{}, err
	}
	for _, snapshot := range snapshots {
		if snapshot.ID != id {
			continue
		}
		tags, err := ValidateProjectOwnedSnapshot(snapshot, ref)
		if err != nil {
			return InspectionLookup{}, err
		}
		if !tags.BackupComplete {
			return InspectionLookup{}, fmt.Errorf("requested snapshot %s is not backup-complete", id)
		}
		return InspectionLookup{Found: true, Snapshot: snapshotForInspection(snapshot, tags)}, nil
	}
	return InspectionLookup{}, nil
}
