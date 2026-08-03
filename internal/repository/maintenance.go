package repository

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"time"
)

type RetentionPolicy struct {
	KeepDaily  int `json:"keepDaily"`
	KeepWeekly int `json:"keepWeekly"`
}

func (p RetentionPolicy) Validate() error {
	if p.KeepDaily < 0 || p.KeepWeekly < 0 {
		return fmt.Errorf("retention policy values must be non-negative")
	}
	if p.KeepDaily == 0 && p.KeepWeekly == 0 {
		return fmt.Errorf("retention policy cannot have all zero values")
	}
	return nil
}

type RetentionSnapshotFilter struct {
	Tags []string `json:"tags"`
}

func NewRetentionSnapshotFilter(source Source) (RetentionSnapshotFilter, error) {
	tags, err := SnapshotSourceTags(source)
	if err != nil {
		return RetentionSnapshotFilter{}, err
	}
	return RetentionSnapshotFilter{Tags: tags}, nil
}

func (f RetentionSnapshotFilter) Validate(source Source) error {
	expected, err := SnapshotSourceTags(source)
	if err != nil {
		return err
	}
	if len(f.Tags) != len(expected) {
		return fmt.Errorf("retention snapshot filter must contain the complete typed source tag set")
	}
	for i := range expected {
		if f.Tags[i] != expected[i] {
			return fmt.Errorf("retention snapshot filter tag %d is %q, expected %q", i, f.Tags[i], expected[i])
		}
	}
	return nil
}

type RetentionIntent struct {
	Version               int                     `json:"version"`
	RepositoryScope       Scope                   `json:"repositoryScope"`
	Namespace             string                  `json:"namespace"`
	PVC                   string                  `json:"pvc"`
	MaintenanceID         MaintenanceID           `json:"maintenanceId"`
	Attempt               int                     `json:"attempt"`
	RepositoryID          string                  `json:"repositoryId"`
	HEADGeneration        uint64                  `json:"headGeneration"`
	CommitID              string                  `json:"commitId"`
	CommitSHA256          string                  `json:"commitSha256"`
	SnapshotID            string                  `json:"snapshotId"`
	Policy                RetentionPolicy         `json:"policy"`
	SnapshotFilter        RetentionSnapshotFilter `json:"snapshotFilter"`
	ConsideredSnapshotIDs []string                `json:"consideredSnapshotIds"`
	KeptSnapshotIDs       []string                `json:"keptSnapshotIds"`
	RemovedSnapshotIDs    []string                `json:"removedSnapshotIds"`
	StartedAt             Timestamp               `json:"startedAt"`
}

func (r RetentionIntent) source() Source {
	return Source{Scope: r.RepositoryScope, Namespace: r.Namespace, PVC: r.PVC}
}

func (r RetentionIntent) Validate() error {
	if err := validateVersion(r.Version); err != nil {
		return err
	}
	if err := r.source().Validate(); err != nil {
		return err
	}
	if err := r.MaintenanceID.Validate(); err != nil {
		return err
	}
	if err := ValidateRetentionAttempt(r.Attempt); err != nil {
		return err
	}
	if err := ValidateFullResticID("Restic repository ID", r.RepositoryID); err != nil {
		return err
	}
	if r.HEADGeneration == 0 {
		return fmt.Errorf("retention intent HEAD generation must be at least 1")
	}
	if err := ValidateCommitID(r.CommitID); err != nil {
		return err
	}
	if err := validateSHA256(r.CommitSHA256); err != nil {
		return err
	}
	if err := ValidateFullResticID("Restic snapshot ID", r.SnapshotID); err != nil {
		return err
	}
	if err := r.Policy.Validate(); err != nil {
		return err
	}
	if err := r.SnapshotFilter.Validate(r.source()); err != nil {
		return err
	}
	if err := validateSnapshotIDSet("considered", r.ConsideredSnapshotIDs, false); err != nil {
		return err
	}
	if err := validateSnapshotIDSet("kept", r.KeptSnapshotIDs, false); err != nil {
		return err
	}
	if err := validateSnapshotIDSet("removed", r.RemovedSnapshotIDs, true); err != nil {
		return err
	}
	kept := make(map[string]struct{}, len(r.KeptSnapshotIDs))
	for _, id := range r.KeptSnapshotIDs {
		kept[id] = struct{}{}
	}
	removed := make(map[string]struct{}, len(r.RemovedSnapshotIDs))
	for _, id := range r.RemovedSnapshotIDs {
		if _, exists := kept[id]; exists {
			return fmt.Errorf("retention kept and removed sets overlap at %q", id)
		}
		removed[id] = struct{}{}
	}
	if len(kept)+len(removed) != len(r.ConsideredSnapshotIDs) {
		return fmt.Errorf("retention kept and removed union does not equal considered set")
	}
	for _, id := range r.ConsideredSnapshotIDs {
		if _, inKeep := kept[id]; !inKeep {
			if _, inRemove := removed[id]; !inRemove {
				return fmt.Errorf("considered snapshot %q is unaccounted for", id)
			}
		}
	}
	if _, ok := kept[r.SnapshotID]; !ok {
		return fmt.Errorf("exact HEAD snapshot must be considered and kept")
	}
	if _, ok := removed[r.SnapshotID]; ok {
		return fmt.Errorf("exact HEAD snapshot must not be removed")
	}
	return r.StartedAt.Validate()
}

func validateSnapshotIDSet(kind string, ids []string, allowEmpty bool) error {
	if ids == nil {
		return fmt.Errorf("retention %s snapshot IDs must be a non-null array", kind)
	}
	if !allowEmpty && len(ids) == 0 {
		return fmt.Errorf("retention %s snapshot IDs must be non-empty", kind)
	}
	if !sort.StringsAreSorted(ids) {
		return fmt.Errorf("retention %s snapshot IDs must be sorted", kind)
	}
	for i, id := range ids {
		if err := ValidateFullResticID("retention "+kind+" snapshot ID", id); err != nil {
			return err
		}
		if i > 0 && ids[i-1] == id {
			return fmt.Errorf("retention %s snapshot IDs contain duplicate %q", kind, id)
		}
	}
	return nil
}

type RetentionResultStatus string

const (
	RetentionSucceeded RetentionResultStatus = "succeeded"
	RetentionFailed    RetentionResultStatus = "failed"
)

type RetentionResult struct {
	Version                  int                   `json:"version"`
	RepositoryScope          Scope                 `json:"repositoryScope"`
	Namespace                string                `json:"namespace"`
	PVC                      string                `json:"pvc"`
	MaintenanceID            MaintenanceID         `json:"maintenanceId"`
	Attempt                  int                   `json:"attempt"`
	CommitID                 string                `json:"commitId"`
	Status                   RetentionResultStatus `json:"status"`
	IntentSHA256             string                `json:"intentSha256"`
	CompletedAt              Timestamp             `json:"completedAt"`
	Error                    *string               `json:"error"`
	RepositoryID             string                `json:"repositoryId"`
	PostHEADGeneration       *uint64               `json:"postHeadGeneration"`
	PostCommitSHA256         *string               `json:"postCommitSha256"`
	PostSnapshotID           *string               `json:"postSnapshotId"`
	HEADSnapshotRediscovered *bool                 `json:"headSnapshotRediscovered"`
}

func (r RetentionResult) source() Source {
	return Source{Scope: r.RepositoryScope, Namespace: r.Namespace, PVC: r.PVC}
}

func (r RetentionResult) Validate() error {
	if err := validateVersion(r.Version); err != nil {
		return err
	}
	if err := r.source().Validate(); err != nil {
		return err
	}
	if err := r.MaintenanceID.Validate(); err != nil {
		return err
	}
	if err := ValidateRetentionAttempt(r.Attempt); err != nil {
		return err
	}
	if err := ValidateCommitID(r.CommitID); err != nil {
		return err
	}
	if err := validateSHA256(r.IntentSHA256); err != nil {
		return err
	}
	if err := r.CompletedAt.Validate(); err != nil {
		return err
	}
	if err := ValidateFullResticID("Restic repository ID", r.RepositoryID); err != nil {
		return err
	}
	if (r.PostHEADGeneration == nil) != (r.PostCommitSHA256 == nil) || (r.PostHEADGeneration == nil) != (r.PostSnapshotID == nil) {
		return fmt.Errorf("post-operation HEAD proof fields must be all null or all present")
	}
	if r.PostHEADGeneration != nil {
		if *r.PostHEADGeneration == 0 {
			return fmt.Errorf("post-operation HEAD generation must be at least 1")
		}
		if err := validateSHA256(*r.PostCommitSHA256); err != nil {
			return err
		}
		if err := ValidateFullResticID("post-operation Restic snapshot ID", *r.PostSnapshotID); err != nil {
			return err
		}
	}
	switch r.Status {
	case RetentionSucceeded:
		if r.Error != nil || r.PostHEADGeneration == nil || r.HEADSnapshotRediscovered == nil || !*r.HEADSnapshotRediscovered {
			return fmt.Errorf("succeeded retention requires null error and complete rediscovered HEAD proof")
		}
	case RetentionFailed:
		if r.Error == nil {
			return fmt.Errorf("failed retention requires error")
		}
		if err := validatePrintable("maintenance error", *r.Error, 1, MaxMaintenanceError); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported retention result status %q", r.Status)
	}
	return nil
}

func (r RetentionResult) VerifyIntent(intent RetentionIntent) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if err := intent.Validate(); err != nil {
		return err
	}
	hash, err := HashRetentionIntent(intent)
	if err != nil {
		return err
	}
	if r.source() != intent.source() || r.MaintenanceID != intent.MaintenanceID || r.Attempt != intent.Attempt || r.CommitID != intent.CommitID || r.IntentSHA256 != hash {
		return fmt.Errorf("retention result identity does not match intent")
	}
	started, _ := time.Parse(time.RFC3339Nano, string(intent.StartedAt))
	completed, _ := time.Parse(time.RFC3339Nano, string(r.CompletedAt))
	if completed.Before(started) {
		return fmt.Errorf("retention completion must not precede intent start")
	}
	if r.Status == RetentionSucceeded {
		if r.RepositoryID != intent.RepositoryID || *r.PostHEADGeneration != intent.HEADGeneration || *r.PostCommitSHA256 != intent.CommitSHA256 || *r.PostSnapshotID != intent.SnapshotID {
			return fmt.Errorf("succeeded retention post-operation proof does not match intent HEAD")
		}
	}
	return nil
}

func HashRetentionIntent(intent RetentionIntent) (string, error) {
	data, err := MarshalCanonical(intent)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func HashRetentionResult(result RetentionResult) (string, error) {
	data, err := MarshalCanonical(result)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func ParseRetentionIntent(data []byte) (RetentionIntent, error) {
	return parseCanonical[RetentionIntent](data)
}

func ParseRetentionResult(data []byte) (RetentionResult, error) {
	return parseCanonical[RetentionResult](data)
}
