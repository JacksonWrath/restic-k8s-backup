package repositorystate

import (
	"encoding/json"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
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
	Version                                 int                                `json:"version"`
	Stage                                   pipeline.Stage                     `json:"stage"`
	Outcome                                 pipeline.Outcome                   `json:"outcome"`
	RepositoryStatus                        Status                             `json:"repositoryStatus"`
	RepositoryScope                         repository.Scope                   `json:"repositoryScope,omitempty"`
	Namespace                               string                             `json:"namespace,omitempty"`
	PVC                                     string                             `json:"pvc,omitempty"`
	RepositoryID                            string                             `json:"repositoryId,omitempty"`
	CommitID                                string                             `json:"commitId,omitempty"`
	SnapshotID                              string                             `json:"snapshotId,omitempty"`
	HEADGeneration                          uint64                             `json:"headGeneration,omitempty"`
	CommitSHA256                            string                             `json:"commitSha256,omitempty"`
	BackupPipelineID                        string                             `json:"backupPipelineId,omitempty"`
	AcceptanceMode                          repository.AcceptanceMode          `json:"acceptanceMode,omitempty"`
	SnapshotIdentityVersion                 repository.SnapshotIdentityVersion `json:"snapshotIdentityVersion,omitempty"`
	VerificationStatus                      repository.VerificationStatus      `json:"verificationStatus,omitempty"`
	VerificationCompletedAt                 string                             `json:"verificationCompletedAt,omitempty"`
	LatestSuccessfulVerificationCommitID    string                             `json:"latestSuccessfulVerificationCommitId,omitempty"`
	LatestSuccessfulVerificationCompletedAt string                             `json:"latestSuccessfulVerificationCompletedAt,omitempty"`
	MaintenanceStatus                       string                             `json:"maintenanceStatus,omitempty"`
	Detail                                  string                             `json:"detail,omitempty"`
}

func (r Result) Marshal() ([]byte, error) {
	return json.Marshal(r)
}
