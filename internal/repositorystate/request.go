package repositorystate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

const RequestVersion = 2

type Operation string

const (
	OperationInspect           Operation = "inspect"
	OperationInitialize        Operation = "initialize"
	OperationCommit            Operation = "commit"
	OperationRetention         Operation = "retention"
	OperationRetentionDiscover Operation = "retention-discover"
	OperationRestoreResolve    Operation = "restore-resolve"
	OperationRestoreValidate   Operation = "restore-validate"
)

func (o Operation) Stage() pipeline.Stage {
	switch o {
	case OperationInspect:
		return pipeline.StageRepositoryInspect
	case OperationInitialize:
		return pipeline.StageRepositoryInit
	case OperationCommit:
		return pipeline.StageRepositoryCommit
	case OperationRetention, OperationRetentionDiscover:
		return pipeline.StageRetention
	case OperationRestoreResolve:
		return pipeline.StageRepositoryRestoreResolve
	case OperationRestoreValidate:
		return pipeline.StageRepositoryRestoreValidate
	default:
		return ""
	}
}

const RestoreRequestVersion = 1

type RestoreSelectorKind string

const (
	RestoreSelectorHEAD             RestoreSelectorKind = "head"
	RestoreSelectorExplicitSnapshot RestoreSelectorKind = "explicit-snapshot"
)

// RestoreRequest is the canonical durable request published on the source
// PVC before a Restore Job is created. Its field order is part of the public
// recovery contract.
type RestoreRequest struct {
	Version           int                 `json:"version"`
	RequestID         string              `json:"requestId"`
	Operation         pipeline.Operation  `json:"operation"`
	SelectorKind      RestoreSelectorKind `json:"selectorKind"`
	RequestedSelector string              `json:"requestedSelector"`
	RepositoryScope   repository.Scope    `json:"repositoryScope"`
	Namespace         string              `json:"namespace"`
	PVC               string              `json:"pvc"`
	RepositoryID      string              `json:"repositoryId"`
	HEADGeneration    uint64              `json:"headGeneration"`
	CommitID          string              `json:"commitId"`
	CommitSHA256      string              `json:"commitSha256"`
	HEADSnapshotID    string              `json:"headSnapshotId"`
	SnapshotID        string              `json:"snapshotId"`
}

func (r RestoreRequest) Source() repository.Source {
	return repository.Source{Scope: r.RepositoryScope, Namespace: r.Namespace, PVC: r.PVC}
}

func (r RestoreRequest) Validate() error {
	if r.Version != RestoreRequestVersion {
		return fmt.Errorf("unsupported durable restore request version %d", r.Version)
	}
	if err := repository.ValidatePipelineID(r.RequestID); err != nil {
		return fmt.Errorf("invalid restore request ID: %w", err)
	}
	if r.Operation != pipeline.OperationRestore && r.Operation != pipeline.OperationBootstrapRestore {
		return fmt.Errorf("unsupported restore request operation %q", r.Operation)
	}
	if err := validateRestoreSelector(r.SelectorKind, r.RequestedSelector); err != nil {
		return err
	}
	if r.Operation == pipeline.OperationBootstrapRestore && r.SelectorKind != RestoreSelectorHEAD {
		return fmt.Errorf("bootstrap restore requires the HEAD selector")
	}
	if err := r.Source().Validate(); err != nil {
		return err
	}
	if err := repository.ValidateFullResticID("restore repository ID", r.RepositoryID); err != nil {
		return err
	}
	if r.HEADGeneration == 0 {
		return fmt.Errorf("restore request HEAD generation must be at least 1")
	}
	if err := repository.ValidateCommitID(r.CommitID); err != nil {
		return err
	}
	if err := validateSHA256("restore request commit SHA-256", r.CommitSHA256); err != nil {
		return err
	}
	if err := repository.ValidateFullResticID("restore request HEAD snapshot ID", r.HEADSnapshotID); err != nil {
		return err
	}
	if err := repository.ValidateFullResticID("restore request selected snapshot ID", r.SnapshotID); err != nil {
		return err
	}
	switch r.SelectorKind {
	case RestoreSelectorHEAD:
		if r.SnapshotID != r.HEADSnapshotID {
			return fmt.Errorf("HEAD restore selection must equal the exact HEAD snapshot ID")
		}
	case RestoreSelectorExplicitSnapshot:
		if !strings.HasPrefix(r.SnapshotID, r.RequestedSelector) {
			return fmt.Errorf("selected restore snapshot does not match the requested hexadecimal prefix")
		}
	}
	return nil
}

func MarshalRestoreRequest(request RestoreRequest) ([]byte, error) {
	if err := request.Validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("marshal durable restore request: %w", err)
	}
	return data, nil
}

func ParseRestoreRequest(data []byte) (RestoreRequest, error) {
	var request RestoreRequest
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return RestoreRequest{}, fmt.Errorf("decode durable restore request: %w", err)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return RestoreRequest{}, fmt.Errorf("durable restore request contains trailing JSON")
		}
		return RestoreRequest{}, fmt.Errorf("decode trailing durable restore request data: %w", err)
	}
	canonical, err := MarshalRestoreRequest(request)
	if err != nil {
		return RestoreRequest{}, err
	}
	if !bytes.Equal(data, canonical) {
		return RestoreRequest{}, fmt.Errorf("durable restore request is not canonical JSON")
	}
	return request, nil
}

type RestoreInput struct {
	Operation         pipeline.Operation  `json:"operation"`
	SelectorKind      RestoreSelectorKind `json:"selectorKind"`
	RequestedSelector string              `json:"requestedSelector"`
	CanonicalRequest  *string             `json:"canonicalRequest"`
}

func (r RestoreInput) validate(operation Operation, outer Request) error {
	if r.Operation != pipeline.OperationRestore && r.Operation != pipeline.OperationBootstrapRestore {
		return fmt.Errorf("unsupported restore workflow operation %q", r.Operation)
	}
	if err := validateRestoreSelector(r.SelectorKind, r.RequestedSelector); err != nil {
		return err
	}
	if r.Operation == pipeline.OperationBootstrapRestore && r.SelectorKind != RestoreSelectorHEAD {
		return fmt.Errorf("bootstrap restore requires the HEAD selector")
	}
	switch operation {
	case OperationRestoreResolve:
		if r.CanonicalRequest != nil {
			return fmt.Errorf("restore resolve request requires null canonicalRequest")
		}
	case OperationRestoreValidate:
		if r.CanonicalRequest == nil {
			return fmt.Errorf("restore validate request requires canonicalRequest")
		}
		durable, err := ParseRestoreRequest([]byte(*r.CanonicalRequest))
		if err != nil {
			return err
		}
		if durable.RequestID != outer.PipelineID || durable.Source() != outer.Source() || durable.Operation != r.Operation ||
			durable.SelectorKind != r.SelectorKind || durable.RequestedSelector != r.RequestedSelector {
			return fmt.Errorf("canonical restore request disagrees with repository-state request identity or selector")
		}
	default:
		return fmt.Errorf("unsupported restore input operation %q", operation)
	}
	return nil
}

func validateRestoreSelector(kind RestoreSelectorKind, selector string) error {
	switch kind {
	case RestoreSelectorHEAD:
		if selector != "latest" {
			return fmt.Errorf("HEAD restore selector must be %q", "latest")
		}
	case RestoreSelectorExplicitSnapshot:
		if !lowerHex(selector) || len(selector) > 64 {
			return fmt.Errorf("explicit restore selector must be 1 through 64 lowercase hexadecimal characters")
		}
	default:
		return fmt.Errorf("unsupported restore selector kind %q", kind)
	}
	return nil
}

func lowerHex(value string) bool {
	if value == "" {
		return false
	}
	for _, character := range value {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

type ExpectedHEAD struct {
	Generation   uint64  `json:"generation"`
	CommitID     *string `json:"commitId"`
	CommitSHA256 *string `json:"commitSha256"`
}

func (e ExpectedHEAD) Validate() error {
	if e.Generation == 0 {
		if e.CommitID != nil || e.CommitSHA256 != nil {
			return fmt.Errorf("empty expected HEAD requires null commitId and commitSha256")
		}
		return nil
	}
	if e.CommitID == nil || e.CommitSHA256 == nil {
		return fmt.Errorf("non-empty expected HEAD requires commitId and commitSha256")
	}
	if err := repository.ValidateCommitID(*e.CommitID); err != nil {
		return err
	}
	if len(*e.CommitSHA256) != 64 {
		return fmt.Errorf("expected HEAD commit SHA-256 must contain 64 lowercase hexadecimal characters")
	}
	for _, value := range *e.CommitSHA256 {
		if (value < '0' || value > '9') && (value < 'a' || value > 'f') {
			return fmt.Errorf("expected HEAD commit SHA-256 must contain 64 lowercase hexadecimal characters")
		}
	}
	return nil
}

type RetentionInput struct {
	MaintenanceID            repository.MaintenanceID   `json:"maintenanceId"`
	Attempt                  int                        `json:"attempt"`
	StartedAt                repository.Timestamp       `json:"startedAt"`
	RepositoryID             string                     `json:"repositoryId"`
	HEADGeneration           uint64                     `json:"headGeneration"`
	CommitID                 string                     `json:"commitId"`
	CommitSHA256             string                     `json:"commitSha256"`
	SnapshotID               string                     `json:"snapshotId"`
	Policy                   repository.RetentionPolicy `json:"policy"`
	PriorAttemptResultSHA256 *string                    `json:"priorAttemptResultSha256"`
}

func (r RetentionInput) Validate() error {
	if err := r.MaintenanceID.Validate(); err != nil {
		return err
	}
	if err := repository.ValidateRetentionAttempt(r.Attempt); err != nil {
		return err
	}
	if err := r.StartedAt.Validate(); err != nil {
		return err
	}
	if err := repository.ValidateFullResticID("expected Restic repository ID", r.RepositoryID); err != nil {
		return err
	}
	if r.HEADGeneration == 0 {
		return fmt.Errorf("retention expected HEAD generation must be at least 1")
	}
	if err := repository.ValidateCommitID(r.CommitID); err != nil {
		return err
	}
	if err := validateSHA256("retention commit SHA-256", r.CommitSHA256); err != nil {
		return err
	}
	if err := repository.ValidateFullResticID("expected HEAD Restic snapshot ID", r.SnapshotID); err != nil {
		return err
	}
	if err := r.Policy.Validate(); err != nil {
		return err
	}
	if r.Attempt == 1 && r.PriorAttemptResultSHA256 != nil {
		return fmt.Errorf("retention attempt 1 requires null priorAttemptResultSha256")
	}
	if r.Attempt == 2 {
		if r.PriorAttemptResultSHA256 == nil {
			return fmt.Errorf("retention attempt 2 requires priorAttemptResultSha256")
		}
		if err := validateSHA256("prior retention result SHA-256", *r.PriorAttemptResultSHA256); err != nil {
			return err
		}
	}
	return nil
}

func validateSHA256(kind, value string) error {
	if len(value) != 64 {
		return fmt.Errorf("%s must contain 64 lowercase hexadecimal characters", kind)
	}
	for _, character := range value {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return fmt.Errorf("%s must contain 64 lowercase hexadecimal characters", kind)
		}
	}
	return nil
}

type Request struct {
	Version         int                   `json:"version"`
	Operation       Operation             `json:"operation"`
	RepositoryScope repository.Scope      `json:"repositoryScope"`
	Namespace       string                `json:"namespace"`
	PVC             string                `json:"pvc"`
	Layout          repository.Layout     `json:"layout"`
	PipelineID      string                `json:"pipelineId"`
	CreatedAt       *repository.Timestamp `json:"createdAt"`
	Commit          *repository.Commit    `json:"commit"`
	ExpectedHEAD    *ExpectedHEAD         `json:"expectedHead"`
	Retention       *RetentionInput       `json:"retention"`
	Restore         *RestoreInput         `json:"restore,omitempty"`
}

func (r Request) Source() repository.Source {
	return repository.Source{Scope: r.RepositoryScope, Namespace: r.Namespace, PVC: r.PVC}
}

func (r Request) Validate() error {
	if r.Version != RequestVersion {
		return fmt.Errorf("unsupported repository-state request version %d", r.Version)
	}
	if r.Operation.Stage() == "" {
		return fmt.Errorf("unsupported repository-state operation %q", r.Operation)
	}
	if err := r.Source().Validate(); err != nil {
		return err
	}
	if err := r.Layout.Validate(); err != nil {
		return err
	}
	if r.Layout != repository.LayoutV2 {
		return fmt.Errorf("repository-state requests support only v2 layout")
	}
	if err := repository.ValidatePipelineID(r.PipelineID); err != nil {
		return err
	}

	switch r.Operation {
	case OperationInspect:
		if r.CreatedAt != nil || r.Commit != nil || r.ExpectedHEAD != nil || r.Retention != nil || r.Restore != nil {
			return fmt.Errorf("inspect request requires null operation-specific fields")
		}
	case OperationRetentionDiscover:
		if r.CreatedAt != nil || r.Commit != nil || r.ExpectedHEAD != nil || r.Retention != nil || r.Restore != nil {
			return fmt.Errorf("retention-discover request requires null operation-specific fields")
		}
	case OperationInitialize:
		if r.Layout != repository.LayoutV2 {
			return fmt.Errorf("initialize request requires v2 layout")
		}
		if r.CreatedAt == nil || r.Commit != nil || r.ExpectedHEAD != nil || r.Retention != nil || r.Restore != nil {
			return fmt.Errorf("initialize request requires createdAt and null commit, expectedHead, and retention")
		}
		if err := r.CreatedAt.Validate(); err != nil {
			return err
		}
	case OperationCommit:
		if r.CreatedAt != nil || r.Commit == nil || r.ExpectedHEAD == nil || r.Retention != nil || r.Restore != nil {
			return fmt.Errorf("commit request requires commit and expectedHead with other operation fields null")
		}
		if err := r.Commit.Validate(); err != nil {
			return err
		}
		if r.Commit.RepositoryScope != r.RepositoryScope || r.Commit.Namespace != r.Namespace || r.Commit.PVC != r.PVC {
			return fmt.Errorf("commit source does not match repository-state request")
		}
		if r.Commit.AcceptanceMode == repository.AcceptancePipelinePolicy && (r.Commit.BackupPipelineID == nil || *r.Commit.BackupPipelineID != r.PipelineID) {
			return fmt.Errorf("pipeline commit does not match repository-state pipeline ID")
		}
		if err := r.ExpectedHEAD.Validate(); err != nil {
			return err
		}
	case OperationRetention:
		if r.CreatedAt != nil || r.Commit != nil || r.ExpectedHEAD != nil || r.Retention == nil || r.Restore != nil {
			return fmt.Errorf("retention request requires retention with other operation fields null")
		}
		if err := r.Retention.Validate(); err != nil {
			return err
		}
		if string(r.Retention.MaintenanceID) != r.PipelineID {
			return fmt.Errorf("retention maintenance ID must equal repository-state pipeline ID")
		}
	case OperationRestoreResolve, OperationRestoreValidate:
		if r.CreatedAt != nil || r.Commit != nil || r.ExpectedHEAD != nil || r.Retention != nil || r.Restore == nil {
			return fmt.Errorf("restore repository-state request requires restore with other operation fields null")
		}
		if err := r.Restore.validate(r.Operation, r); err != nil {
			return err
		}
	}
	return nil
}

func MarshalRequest(request Request) ([]byte, error) {
	if err := request.Validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("marshal repository-state request: %w", err)
	}
	return data, nil
}

func ParseRequest(data []byte) (Request, error) {
	var request Request
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return Request{}, fmt.Errorf("decode repository-state request: %w", err)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return Request{}, fmt.Errorf("repository-state request contains trailing JSON")
		}
		return Request{}, fmt.Errorf("decode trailing repository-state request data: %w", err)
	}
	canonical, err := MarshalRequest(request)
	if err != nil {
		return Request{}, err
	}
	if !bytes.Equal(data, canonical) {
		return Request{}, fmt.Errorf("repository-state request is not canonical JSON")
	}
	return request, nil
}
