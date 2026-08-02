package repositorystate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

const RequestVersion = 1

type Operation string

const (
	OperationInspect    Operation = "inspect"
	OperationInitialize Operation = "initialize"
	OperationCommit     Operation = "commit"
	OperationRetention  Operation = "retention"
)

func (o Operation) Stage() pipeline.Stage {
	switch o {
	case OperationInspect:
		return pipeline.StageRepositoryInspect
	case OperationInitialize:
		return pipeline.StageRepositoryInit
	case OperationCommit:
		return pipeline.StageRepositoryCommit
	case OperationRetention:
		return pipeline.StageRetention
	default:
		return ""
	}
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
	CommitID  string               `json:"commitId"`
	Attempt   int                  `json:"attempt"`
	StartedAt repository.Timestamp `json:"startedAt"`
}

func (r RetentionInput) Validate() error {
	if err := repository.ValidateCommitID(r.CommitID); err != nil {
		return err
	}
	if r.Attempt != 1 && r.Attempt != 2 {
		return fmt.Errorf("retention attempt must be 1 or 2")
	}
	return r.StartedAt.Validate()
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
	if err := repository.ValidatePipelineID(r.PipelineID); err != nil {
		return err
	}

	switch r.Operation {
	case OperationInspect:
		if r.CreatedAt != nil || r.Commit != nil || r.ExpectedHEAD != nil || r.Retention != nil {
			return fmt.Errorf("inspect request requires null operation-specific fields")
		}
	case OperationInitialize:
		if r.Layout != repository.LayoutV2 {
			return fmt.Errorf("initialize request requires v2 layout")
		}
		if r.CreatedAt == nil || r.Commit != nil || r.ExpectedHEAD != nil || r.Retention != nil {
			return fmt.Errorf("initialize request requires createdAt and null commit, expectedHead, and retention")
		}
		if err := r.CreatedAt.Validate(); err != nil {
			return err
		}
	case OperationCommit:
		if r.CreatedAt != nil || r.Commit == nil || r.ExpectedHEAD == nil || r.Retention != nil {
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
		if r.CreatedAt != nil || r.Commit != nil || r.ExpectedHEAD != nil || r.Retention == nil {
			return fmt.Errorf("retention request requires retention with other operation fields null")
		}
		if err := r.Retention.Validate(); err != nil {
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
