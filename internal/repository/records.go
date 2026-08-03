package repository

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"time"
)

const RecordVersion = 1

type RepositoryIdentity struct {
	Version            int       `json:"version"`
	RepositoryScope    Scope     `json:"repositoryScope"`
	Namespace          string    `json:"namespace"`
	PVC                string    `json:"pvc"`
	Layout             Layout    `json:"layout"`
	ResticRepositoryID string    `json:"resticRepositoryId"`
	CreatedAt          Timestamp `json:"createdAt"`
}

func (r RepositoryIdentity) source() Source {
	return Source{Scope: r.RepositoryScope, Namespace: r.Namespace, PVC: r.PVC}
}

func (r RepositoryIdentity) Validate() error {
	if err := validateVersion(r.Version); err != nil {
		return err
	}
	if err := r.source().Validate(); err != nil {
		return err
	}
	if err := r.Layout.Validate(); err != nil {
		return err
	}
	if err := ValidateFullResticID("Restic repository ID", r.ResticRepositoryID); err != nil {
		return err
	}
	return r.CreatedAt.Validate()
}

type InitializationIntent struct {
	Version          int       `json:"version"`
	RepositoryScope  Scope     `json:"repositoryScope"`
	Namespace        string    `json:"namespace"`
	PVC              string    `json:"pvc"`
	Layout           Layout    `json:"layout"`
	InitializationID string    `json:"initializationId"`
	CreatedAt        Timestamp `json:"createdAt"`
}

func (r InitializationIntent) Validate() error {
	if err := validateVersion(r.Version); err != nil {
		return err
	}
	if err := (Source{Scope: r.RepositoryScope, Namespace: r.Namespace, PVC: r.PVC}).Validate(); err != nil {
		return err
	}
	if r.Layout != LayoutV2 {
		return fmt.Errorf("initialization intent layout must be %q", LayoutV2)
	}
	if err := ValidatePipelineID(r.InitializationID); err != nil {
		return err
	}
	return r.CreatedAt.Validate()
}

type AcceptanceMode string

const (
	AcceptancePipelinePolicy AcceptanceMode = "pipeline-policy"
)

type SnapshotIdentityVersion string

const (
	SnapshotIdentityTypedV1 SnapshotIdentityVersion = "typed-v1"
)

type VerificationStatus string

const (
	VerificationSucceeded   VerificationStatus = "succeeded"
	VerificationNotRequired VerificationStatus = "not-required"
)

type CommitVerification struct {
	Status      VerificationStatus `json:"status"`
	CompletedAt *Timestamp         `json:"completedAt"`
}

type Commit struct {
	Version                 int                     `json:"version"`
	RepositoryScope         Scope                   `json:"repositoryScope"`
	Namespace               string                  `json:"namespace"`
	PVC                     string                  `json:"pvc"`
	CommitID                string                  `json:"commitId"`
	BackupPipelineID        *string                 `json:"backupPipelineId"`
	AcceptanceMode          AcceptanceMode          `json:"acceptanceMode"`
	SnapshotIdentityVersion SnapshotIdentityVersion `json:"snapshotIdentityVersion"`
	SnapshotID              string                  `json:"snapshotId"`
	BackupCompletedAt       Timestamp               `json:"backupCompletedAt"`
	AcceptedAt              Timestamp               `json:"acceptedAt"`
	Verification            CommitVerification      `json:"verification"`
	LegacyRegistration      *struct{}               `json:"legacyRegistration"`
}

func (r Commit) source() Source {
	return Source{Scope: r.RepositoryScope, Namespace: r.Namespace, PVC: r.PVC}
}

func (r Commit) Validate() error {
	if err := validateVersion(r.Version); err != nil {
		return err
	}
	if err := r.source().Validate(); err != nil {
		return err
	}
	if err := ValidateCommitID(r.CommitID); err != nil {
		return err
	}
	if err := validateOptionalPipelineID(r.BackupPipelineID); err != nil {
		return err
	}
	if err := ValidateFullResticID("Restic snapshot ID", r.SnapshotID); err != nil {
		return err
	}
	if err := r.BackupCompletedAt.Validate(); err != nil {
		return err
	}
	if err := r.AcceptedAt.Validate(); err != nil {
		return err
	}
	backupTime, _ := time.Parse(time.RFC3339Nano, string(r.BackupCompletedAt))
	acceptedTime, _ := time.Parse(time.RFC3339Nano, string(r.AcceptedAt))
	if acceptedTime.Before(backupTime) {
		return fmt.Errorf("acceptedAt must not precede backupCompletedAt")
	}

	switch r.Verification.Status {
	case VerificationSucceeded:
		if r.Verification.CompletedAt == nil {
			return fmt.Errorf("succeeded verification requires completedAt")
		}
		if err := r.Verification.CompletedAt.Validate(); err != nil {
			return err
		}
		verificationTime, _ := time.Parse(time.RFC3339Nano, string(*r.Verification.CompletedAt))
		if verificationTime.Before(backupTime) || verificationTime.After(acceptedTime) {
			return fmt.Errorf("verification completedAt must be between backup completion and acceptance")
		}
	case VerificationNotRequired:
		if r.Verification.CompletedAt != nil {
			return fmt.Errorf("verification status %q requires null completedAt", r.Verification.Status)
		}
	default:
		return fmt.Errorf("unsupported verification status %q", r.Verification.Status)
	}

	if r.AcceptanceMode != AcceptancePipelinePolicy {
		return fmt.Errorf("unsupported acceptance mode %q", r.AcceptanceMode)
	}
	if r.SnapshotIdentityVersion != SnapshotIdentityTypedV1 {
		return fmt.Errorf("pipeline commit requires snapshot identity %q", SnapshotIdentityTypedV1)
	}
	if r.BackupPipelineID == nil || *r.BackupPipelineID != r.CommitID {
		return fmt.Errorf("pipeline commit IDs must equal the backup pipeline ID")
	}
	if r.LegacyRegistration != nil {
		return fmt.Errorf("pipeline commit cannot contain legacy registration state")
	}
	return nil
}

type SuccessfulVerification struct {
	CommitID    string    `json:"commitId"`
	CompletedAt Timestamp `json:"completedAt"`
}

type HEAD struct {
	Version                      int                     `json:"version"`
	RepositoryScope              Scope                   `json:"repositoryScope"`
	Namespace                    string                  `json:"namespace"`
	PVC                          string                  `json:"pvc"`
	Generation                   uint64                  `json:"generation"`
	CommitID                     string                  `json:"commitId"`
	SnapshotID                   string                  `json:"snapshotId"`
	CommitSHA256                 string                  `json:"commitSha256"`
	LatestSuccessfulVerification *SuccessfulVerification `json:"latestSuccessfulVerification"`
}

func (r HEAD) source() Source {
	return Source{Scope: r.RepositoryScope, Namespace: r.Namespace, PVC: r.PVC}
}

func (r HEAD) Validate() error {
	if err := validateVersion(r.Version); err != nil {
		return err
	}
	if err := r.source().Validate(); err != nil {
		return err
	}
	if r.Generation == 0 {
		return fmt.Errorf("HEAD generation must be at least 1")
	}
	if err := ValidateCommitID(r.CommitID); err != nil {
		return err
	}
	if err := ValidateFullResticID("Restic snapshot ID", r.SnapshotID); err != nil {
		return err
	}
	if err := validateSHA256(r.CommitSHA256); err != nil {
		return err
	}
	if r.LatestSuccessfulVerification != nil {
		if err := ValidateCommitID(r.LatestSuccessfulVerification.CommitID); err != nil {
			return err
		}
		if err := r.LatestSuccessfulVerification.CompletedAt.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (r HEAD) VerifyCommit(commit Commit) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if err := commit.Validate(); err != nil {
		return err
	}
	if r.source() != commit.source() || r.CommitID != commit.CommitID || r.SnapshotID != commit.SnapshotID {
		return fmt.Errorf("HEAD identity does not match selected commit")
	}
	hash, err := HashCommit(commit)
	if err != nil {
		return err
	}
	if r.CommitSHA256 != hash {
		return fmt.Errorf("HEAD commit SHA-256 does not match canonical commit")
	}
	if commit.Verification.Status == VerificationSucceeded {
		latest := r.LatestSuccessfulVerification
		if latest == nil || latest.CommitID != commit.CommitID || latest.CompletedAt != *commit.Verification.CompletedAt {
			return fmt.Errorf("HEAD latest successful verification does not match verified commit")
		}
	} else if r.LatestSuccessfulVerification != nil && r.LatestSuccessfulVerification.CommitID == commit.CommitID {
		return fmt.Errorf("HEAD cannot identify an unverified commit as successfully verified")
	}
	if r.LatestSuccessfulVerification != nil {
		latestTime, _ := time.Parse(time.RFC3339Nano, string(r.LatestSuccessfulVerification.CompletedAt))
		acceptedTime, _ := time.Parse(time.RFC3339Nano, string(commit.AcceptedAt))
		if latestTime.After(acceptedTime) {
			return fmt.Errorf("HEAD latest successful verification cannot follow current acceptance")
		}
	}
	return nil
}

func (r HEAD) VerifySuccessfulVerificationCommit(commit Commit) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if r.LatestSuccessfulVerification == nil {
		return fmt.Errorf("HEAD has no latest successful verification")
	}
	if err := commit.Validate(); err != nil {
		return err
	}
	latest := r.LatestSuccessfulVerification
	if r.source() != commit.source() || latest.CommitID != commit.CommitID || commit.Verification.Status != VerificationSucceeded || commit.Verification.CompletedAt == nil || latest.CompletedAt != *commit.Verification.CompletedAt {
		return fmt.Errorf("HEAD latest successful verification does not match verification commit")
	}
	return nil
}

func (r HEAD) VerifySuccessor(previous *HEAD) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if previous == nil {
		if r.Generation != 1 {
			return fmt.Errorf("first HEAD generation must be 1")
		}
		if r.LatestSuccessfulVerification != nil && r.LatestSuccessfulVerification.CommitID != r.CommitID {
			return fmt.Errorf("first HEAD cannot carry unrelated verification history")
		}
		return nil
	}
	if err := previous.Validate(); err != nil {
		return fmt.Errorf("invalid previous HEAD: %w", err)
	}
	if r.source() != previous.source() {
		return fmt.Errorf("HEAD successor source does not match previous HEAD")
	}
	if previous.Generation == ^uint64(0) || r.Generation != previous.Generation+1 {
		return fmt.Errorf("HEAD successor generation must increase by exactly one")
	}
	if r.CommitID == previous.CommitID {
		return fmt.Errorf("HEAD successor must select a new commit")
	}
	if r.LatestSuccessfulVerification != nil && r.LatestSuccessfulVerification.CommitID != r.CommitID && !equalSuccessfulVerification(r.LatestSuccessfulVerification, previous.LatestSuccessfulVerification) {
		return fmt.Errorf("HEAD successor must preserve prior verification history unless the current commit was verified")
	}
	return nil
}

func equalSuccessfulVerification(left, right *SuccessfulVerification) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

type LockOperation string

const (
	LockInitialize LockOperation = "initialize"
	LockCommit     LockOperation = "commit"
	LockRetention  LockOperation = "retention"
)

type WriterLock struct {
	Version         int           `json:"version"`
	RepositoryScope Scope         `json:"repositoryScope"`
	Namespace       string        `json:"namespace"`
	PVC             string        `json:"pvc"`
	Operation       LockOperation `json:"operation"`
	PipelineID      *string       `json:"pipelineId"`
	JobNamespace    string        `json:"jobNamespace"`
	JobName         string        `json:"jobName"`
	JobUID          string        `json:"jobUid"`
	AcquiredAt      Timestamp     `json:"acquiredAt"`
}

func (r WriterLock) Validate() error {
	if err := validateVersion(r.Version); err != nil {
		return err
	}
	if err := (Source{Scope: r.RepositoryScope, Namespace: r.Namespace, PVC: r.PVC}).Validate(); err != nil {
		return err
	}
	switch r.Operation {
	case LockInitialize, LockCommit, LockRetention:
		if r.PipelineID == nil {
			return fmt.Errorf("lock operation %q requires pipelineId", r.Operation)
		}
	default:
		return fmt.Errorf("unsupported lock operation %q", r.Operation)
	}
	if err := validateOptionalPipelineID(r.PipelineID); err != nil {
		return err
	}
	if err := validateDNSLabel("job namespace", r.JobNamespace, MaxNamespaceLength); err != nil {
		return err
	}
	if err := validateDNSSubdomain("job name", r.JobName, 253); err != nil {
		return err
	}
	if err := validateJobUID(r.JobUID); err != nil {
		return err
	}
	return r.AcquiredAt.Validate()
}

type Record interface {
	Validate() error
}

func MarshalCanonical(record Record) ([]byte, error) {
	if err := record.Validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(record)
	if err != nil {
		return nil, fmt.Errorf("marshal canonical repository record: %w", err)
	}
	return data, nil
}

func HashCommit(commit Commit) (string, error) {
	data, err := MarshalCanonical(commit)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func ParseRepositoryIdentity(data []byte) (RepositoryIdentity, error) {
	return parseCanonical[RepositoryIdentity](data)
}

func ParseInitializationIntent(data []byte) (InitializationIntent, error) {
	return parseCanonical[InitializationIntent](data)
}

func ParseCommit(data []byte) (Commit, error) {
	return parseCanonical[Commit](data)
}

func ParseHEAD(data []byte) (HEAD, error) {
	return parseCanonical[HEAD](data)
}

func ParseWriterLock(data []byte) (WriterLock, error) {
	return parseCanonical[WriterLock](data)
}

func parseCanonical[T Record](data []byte) (T, error) {
	var record T
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&record); err != nil {
		return record, fmt.Errorf("decode repository record: %w", err)
	}
	if err := requireEOF(decoder); err != nil {
		return record, err
	}
	canonical, err := MarshalCanonical(record)
	if err != nil {
		return record, err
	}
	if !bytes.Equal(data, canonical) {
		return record, fmt.Errorf("repository record is not canonical JSON")
	}
	return record, nil
}

func requireEOF(decoder *json.Decoder) error {
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("repository record contains trailing JSON")
		}
		return fmt.Errorf("decode trailing repository record data: %w", err)
	}
	return nil
}

func validateVersion(version int) error {
	if version != RecordVersion {
		return fmt.Errorf("unsupported repository record version %d", version)
	}
	return nil
}
