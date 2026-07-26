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
	OperationBackup           Operation = "backup"
	OperationRestore          Operation = "restore"
	OperationBootstrapRestore Operation = "bootstrap-restore"
	OperationBootstrapProbe   Operation = "bootstrap-probe"
)

func IsRestoreOperation(operation Operation) bool {
	return operation == OperationRestore || operation == OperationBootstrapRestore
}

type Stage string

const (
	StageSnapshot           Stage = "snapshot"
	StageClone              Stage = "clone"
	StageBackup             Stage = "backup"
	StageVerificationVolume Stage = "verify-restore"
	StageVerification       Stage = "verify"
	StageRestore            Stage = "restore"
	StageBootstrapProbe     Stage = "bootstrap-probe"
	StageNFS                Stage = "nfs"
	StageCredentials        Stage = "credentials"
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
	StartedAt  time.Time
}

type Clock interface {
	Now() time.Time
}

type RealClock struct{}

func (RealClock) Now() time.Time {
	return time.Now()
}

type IDSource interface {
	NewID() (string, error)
}

type RandomIDSource struct{}

func (RandomIDSource) NewID() (string, error) {
	var value [8]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", fmt.Errorf("generate pipeline ID: %w", err)
	}
	return hex.EncodeToString(value[:]), nil
}

type IdentitySource struct {
	Clock Clock
	IDs   IDSource
}

func NewIdentitySource() IdentitySource {
	return IdentitySource{Clock: RealClock{}, IDs: RandomIDSource{}}
}

func (s IdentitySource) New(sourcePVC string, operation Operation) (Identity, error) {
	clock := s.Clock
	if clock == nil {
		clock = RealClock{}
	}
	ids := s.IDs
	if ids == nil {
		ids = RandomIDSource{}
	}

	id, err := ids.NewID()
	if err != nil {
		return Identity{}, err
	}
	startedAt := clock.Now().UTC()
	return Identity{
		PipelineID: strings.ToLower(startedAt.Format("20060102t150405.000000000z-")) + id,
		SourcePVC:  sourcePVC,
		Operation:  operation,
		StartedAt:  startedAt,
	}, nil
}
