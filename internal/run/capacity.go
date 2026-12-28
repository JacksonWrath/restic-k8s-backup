package run

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	AnnotationRestoreCapacity             = "backup.restic.io/restore-capacity"
	AnnotationVerificationCapacityWarning = "backup.restic.io/verification-capacity-warning"
	AnnotationRestoreCapacityProblem      = "backup.restic.io/restore-capacity-problem"
	AnnotationVerificationRetry           = "backup.restic.io/verification-retry"
	AnnotationVerificationCleanup         = "backup.restic.io/verification-cleanup"

	RestoreTargetENOSPC          = "restore_target_enospc"
	RestoreTargetUndersized      = "restore_target_undersized"
	VerificationLargerTargetUsed = "verification_larger_target_used"
)

// ParseCapacity accepts Kubernetes quantities representing positive whole bytes.
func ParseCapacity(raw string) (resource.Quantity, error) {
	// ParseQuantity can expand a decimal exponent into an arbitrarily large
	// integer or narrow it to int32. Reject scales that cannot possibly fit.
	if i := strings.IndexAny(raw, "eE"); i >= 0 && i+1 < len(raw) && raw[i:] != "Ei" {
		exp, err := strconv.ParseInt(raw[i+1:], 10, 32)
		if err != nil || exp > int64(len(raw))+19 || exp < -int64(len(raw)) {
			return resource.Quantity{}, fmt.Errorf("capacity exponent out of range")
		}
	}
	q, err := resource.ParseQuantity(raw)
	if err != nil {
		return resource.Quantity{}, fmt.Errorf("invalid capacity: %w", err)
	}
	return wholeBytes(q)
}

func wholeBytes(q resource.Quantity) (resource.Quantity, error) {
	// Kubernetes saturates oversized BinarySI values at MaxInt64. Value()
	// alone would also round up fractional bytes or overflow on large decimals.
	limit := q.CmpInt64(math.MaxInt64)
	if _, exact := q.AsScale(0); !exact || q.Sign() <= 0 || limit > 0 || (q.Format == resource.BinarySI && limit == 0) {
		return resource.Quantity{}, fmt.Errorf("capacity must be a positive whole number of bytes in range")
	}
	return *resource.NewQuantity(q.Value(), q.Format), nil
}

func ConfiguredCapacity(annotations map[string]string) (string, error) {
	raw, ok := annotations[AnnotationRestoreCapacity]
	if !ok {
		return "", nil
	}
	q, err := ParseCapacity(raw)
	if err != nil {
		return "", fmt.Errorf("%s: %w", AnnotationRestoreCapacity, err)
	}
	return q.String(), nil
}

// SameCapacity keeps automatic sizing distinct from any explicit request.
func SameCapacity(a, b string) bool {
	if a == "" || b == "" {
		return a == b
	}
	x, errX := ParseCapacity(a)
	y, errY := ParseCapacity(b)
	return errX == nil && errY == nil && x.Cmp(y) == 0
}

// RetryCapacity takes the greater of the first request and its bound capacity.
func RetryCapacity(initial resource.Quantity) (resource.Quantity, error) {
	q, err := wholeBytes(initial)
	if err != nil {
		return resource.Quantity{}, err
	}
	const mib = 1 << 20
	b := q.Value()
	growth := max(1+(b-1)/5, 8*mib)
	if b > math.MaxInt64-growth-(mib-1) {
		return resource.Quantity{}, fmt.Errorf("larger verification capacity out of range")
	}
	rounded := (b + growth + (mib - 1)) / mib * mib
	return *resource.NewQuantity(rounded, resource.BinarySI), nil
}

// CapacityWarning records one unresolved first-attempt shortfall. Verified
// holds the actual bound size only after the larger verification succeeds.
type CapacityWarning struct {
	RunID      ID     `json:"runID"`
	Configured string `json:"configured"`
	Initial    string `json:"initial"`
	Bound      string `json:"bound"`
	Retry      string `json:"retry"`
	Verified   string `json:"verified,omitempty"`
	SnapshotID string `json:"snapshotID"`
}

func (w CapacityWarning) Reason() string {
	if w.Verified != "" {
		return VerificationLargerTargetUsed
	}
	return RestoreTargetENOSPC
}

const maxCapacityWarningBytes = 512

func (w CapacityWarning) Encode() (string, error) {
	if err := w.RunID.Validate(); err != nil {
		return "", err
	}
	if err := ValidateSnapshotID(w.SnapshotID); err != nil {
		return "", err
	}
	initial, err := ParseCapacity(w.Initial)
	if err != nil || (w.Configured != "" && !SameCapacity(w.Configured, w.Initial)) {
		return "", fmt.Errorf("invalid initial verification request")
	}
	bound, err := ParseCapacity(w.Bound)
	if err != nil || bound.Cmp(initial) < 0 {
		return "", fmt.Errorf("invalid initial verification capacity")
	}
	retry, err := RetryCapacity(bound)
	if err != nil {
		if w.Retry != "" || w.Verified != "" {
			return "", err
		}
	} else if !SameCapacity(w.Retry, retry.String()) {
		return "", fmt.Errorf("invalid verification retry request")
	}
	if w.Verified != "" {
		verified, err := ParseCapacity(w.Verified)
		if err != nil || verified.Cmp(retry) < 0 {
			return "", fmt.Errorf("invalid verified capacity")
		}
	}
	encoded, err := json.Marshal(w)
	if err != nil {
		return "", err
	}
	if len(encoded) > maxCapacityWarningBytes {
		return "", fmt.Errorf("capacity warning exceeds %d bytes", maxCapacityWarningBytes)
	}
	return string(encoded), nil
}

func ParseCapacityWarning(raw string) (CapacityWarning, error) {
	var warning CapacityWarning
	if len(raw) > maxCapacityWarningBytes || json.Unmarshal([]byte(raw), &warning) != nil {
		return CapacityWarning{}, fmt.Errorf("invalid verification capacity warning")
	}
	canonical, err := warning.Encode()
	if err != nil || canonical != raw {
		return CapacityWarning{}, fmt.Errorf("invalid or noncanonical verification capacity warning")
	}
	return warning, nil
}
