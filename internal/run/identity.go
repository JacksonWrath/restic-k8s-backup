// Package run defines the shared, versioned contract used by the simplified
// orchestrator, Kubernetes facade, and Restic workers.
package run

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"time"
)

const (
	IDLength             = 43
	FullSnapshotIDLength = 64
)

var (
	idPattern         = regexp.MustCompile(`^[0-9]{8}t[0-9]{6}\.[0-9]{9}z-[0-9a-f]{16}$`)
	snapshotIDPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// ID identifies one backup or restore run. It is safe for use as a Kubernetes
// label value and retains the lexical form used by the pre-cutover runtime.
type ID string

func ParseID(value string) (ID, error) {
	if err := ValidateID(value); err != nil {
		return "", err
	}
	return ID(value), nil
}

func (id ID) Validate() error {
	return ValidateID(string(id))
}

func ValidateID(value string) error {
	if len(value) != IDLength || !idPattern.MatchString(value) {
		return fmt.Errorf("run ID must use YYYYMMDDtHHMMSS.NNNNNNNNNz-<16 lowercase hex>")
	}
	return nil
}

// ValidateSnapshotID accepts only a complete, lowercase Restic snapshot ID.
// Callers must not use prefixes or the special "latest" selector in place of
// an exact snapshot identity.
func ValidateSnapshotID(value string) error {
	if len(value) != FullSnapshotIDLength || !snapshotIDPattern.MatchString(value) {
		return fmt.Errorf("snapshot ID must be a full 64-character lowercase hexadecimal Restic ID")
	}
	return nil
}

// IDSource creates run IDs. Its dependencies are injectable so callers can
// test the generated identity without relying on a clock or random source.
type IDSource struct {
	Now   func() time.Time
	NewID func() (string, error)
}

func NewIDSource() IDSource {
	return IDSource{Now: time.Now, NewID: randomSuffix}
}

func (s IDSource) New() (ID, error) {
	now := s.Now
	if now == nil {
		now = time.Now
	}
	newID := s.NewID
	if newID == nil {
		newID = randomSuffix
	}

	suffix, err := newID()
	if err != nil {
		return "", fmt.Errorf("generate run ID: %w", err)
	}
	value := strings.ToLower(now().UTC().Format("20060102t150405.000000000z-")) + suffix
	return ParseID(value)
}

func randomSuffix() (string, error) {
	var value [8]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}
