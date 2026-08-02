package repositorystate

import (
	"encoding/json"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
)

const ResultVersion = 1

type Status string

const (
	StatusRepositoryMissing          Status = "repository-missing"
	StatusInitialized                Status = "initialized"
	StatusCommitted                  Status = "committed"
	StatusLegacyRegistrationRequired Status = "legacy-registration-required"
	StatusRepositoryStateMissing     Status = "repository-state-missing"
	StatusContradictory              Status = "contradictory"
	StatusRetentionPlanned           Status = "retention-planned"
)

type Result struct {
	Version           int              `json:"version"`
	Stage             pipeline.Stage   `json:"stage"`
	Outcome           pipeline.Outcome `json:"outcome"`
	RepositoryStatus  Status           `json:"repositoryStatus"`
	RepositoryID      string           `json:"repositoryId,omitempty"`
	CommitID          string           `json:"commitId,omitempty"`
	SnapshotID        string           `json:"snapshotId,omitempty"`
	HEADGeneration    uint64           `json:"headGeneration,omitempty"`
	CommitSHA256      string           `json:"commitSha256,omitempty"`
	MaintenanceStatus string           `json:"maintenanceStatus,omitempty"`
	Detail            string           `json:"detail,omitempty"`
}

func (r Result) Marshal() ([]byte, error) {
	return json.Marshal(r)
}
