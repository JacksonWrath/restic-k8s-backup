package repositorystate

import (
	"encoding/json"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

const ResultVersion = 1

type Status string

const (
	StatusRepositoryMissing      Status = "repository-missing"
	StatusInitialized            Status = "initialized"
	StatusCommitted              Status = "committed"
	StatusRepositoryStateMissing Status = "repository-state-missing"
	StatusContradictory          Status = "contradictory"
	StatusRetentionPlanRejected  Status = "retention-plan-rejected"
	StatusRetentionIncomplete    Status = "retention-incomplete"
	StatusRetentionSucceeded     Status = "retention-succeeded"
	StatusRetentionFailed        Status = "retention-failed"
	StatusRetentionContradictory Status = "retention-contradictory"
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
	MaintenanceState                        MaintenanceState                   `json:"maintenanceState,omitempty"`
	MaintenanceID                           repository.MaintenanceID           `json:"maintenanceId,omitempty"`
	MaintenanceAttempt                      int                                `json:"maintenanceAttempt,omitempty"`
	RetentionStartedAt                      string                             `json:"retentionStartedAt,omitempty"`
	RetentionPolicy                         *repository.RetentionPolicy        `json:"retentionPolicy,omitempty"`
	IntentSHA256                            string                             `json:"intentSha256,omitempty"`
	RetentionResultSHA256                   string                             `json:"retentionResultSha256,omitempty"`
	PriorAttemptResultSHA256                string                             `json:"priorAttemptResultSha256,omitempty"`
	RetentionStatus                         repository.RetentionResultStatus   `json:"retentionStatus,omitempty"`
	RetentionCompletedAt                    string                             `json:"retentionCompletedAt,omitempty"`
	RetentionError                          string                             `json:"retentionError,omitempty"`
	PostHEADGeneration                      uint64                             `json:"postHeadGeneration,omitempty"`
	PostCommitSHA256                        string                             `json:"postCommitSha256,omitempty"`
	PostSnapshotID                          string                             `json:"postSnapshotId,omitempty"`
	HEADSnapshotRediscovered                *bool                              `json:"headSnapshotRediscovered,omitempty"`
	Detail                                  string                             `json:"detail,omitempty"`
}

func (r Result) Marshal() ([]byte, error) {
	return json.Marshal(r)
}
