package pipeline

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

type Operation string

const (
	OperationBackup               Operation = "backup"
	OperationRestore              Operation = "restore"
	OperationBootstrapRestore     Operation = "bootstrap-restore"
	OperationBootstrapProbe       Operation = "bootstrap-probe"
	OperationRetentionMaintenance Operation = "retention-maintenance"
)

func IsRestoreOperation(operation Operation) bool {
	return operation == OperationRestore || operation == OperationBootstrapRestore
}

type Stage string

const (
	StageSnapshot                  Stage = "snapshot"
	StageClone                     Stage = "clone"
	StageBackup                    Stage = "backup"
	StageVerificationVolume        Stage = "verify-restore"
	StageVerification              Stage = "verify"
	StageRestore                   Stage = "restore"
	StageBootstrapProbe            Stage = "bootstrap-probe"
	StageRepositoryInspect         Stage = "repository-inspect"
	StageRepositoryInit            Stage = "repository-initialize"
	StageRepositoryCommit          Stage = "repository-commit"
	StageRepositoryRestoreResolve  Stage = "repository-restore-resolve"
	StageRepositoryRestoreValidate Stage = "repository-restore-validate"
	StageRetention                 Stage = "retention"
	StageNFS                       Stage = "nfs"
	StageCredentials               Stage = "credentials"
)

type Outcome string

const (
	OutcomeUnknown        Outcome = "unknown"
	OutcomeSucceeded      Outcome = "succeeded"
	OutcomeFailed         Outcome = "failed"
	OutcomeNoOp           Outcome = "no-op"
	OutcomeNeedsAttention Outcome = "needs-attention"
)

type Identity struct {
	PipelineID string
	SourcePVC  string
	Operation  Operation
}

func randomID() (string, error) {
	var value [8]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", fmt.Errorf("generate pipeline ID: %w", err)
	}
	return hex.EncodeToString(value[:]), nil
}

type IdentitySource struct {
	Now   func() time.Time
	NewID func() (string, error)
}

func NewIdentitySource() IdentitySource {
	return IdentitySource{Now: time.Now, NewID: randomID}
}

func (s IdentitySource) New(sourcePVC string, operation Operation) (Identity, error) {
	now := s.Now
	if now == nil {
		now = time.Now
	}
	newID := s.NewID
	if newID == nil {
		newID = randomID
	}

	id, err := newID()
	if err != nil {
		return Identity{}, err
	}
	startedAt := now().UTC()
	return Identity{
		PipelineID: strings.ToLower(startedAt.Format("20060102t150405.000000000z-")) + id,
		SourcePVC:  sourcePVC,
		Operation:  operation,
	}, nil
}
