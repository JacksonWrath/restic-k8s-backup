package run

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// ProblemReason is a persistent backup failure. Freshness conditions are
// calculated at scan time and must never become part of a marker.
type ProblemReason string

const (
	ProblemPVCValidationFailed        ProblemReason = "pvc_validation_failed"
	ProblemRepositoryInspectionFailed ProblemReason = "repository_inspection_failed"
	ProblemBaselineCheckFailed        ProblemReason = "baseline_check_failed"
	ProblemSnapshotFailed             ProblemReason = "snapshot_failed"
	ProblemCloneFailed                ProblemReason = "clone_failed"
	ProblemVerificationVolumeFailed   ProblemReason = "verification_volume_failed"
	ProblemRepositorySetupFailed      ProblemReason = "repository_setup_failed"
	ProblemBackupFailed               ProblemReason = "backup_failed"
	ProblemVerificationFailed         ProblemReason = "verification_failed"
	ProblemRetentionFailed            ProblemReason = "retention_failed"
	ProblemPruneFailed                ProblemReason = "prune_failed"
	ProblemWorkerFailed               ProblemReason = "worker_failed"
	ProblemWorkerResultFailed         ProblemReason = "worker_result_failed"
	ProblemMilestoneRecordingFailed   ProblemReason = "milestone_recording_failed"
	ProblemCleanupFailed              ProblemReason = "cleanup_failed"
)

func (reason ProblemReason) valid() bool {
	switch reason {
	case ProblemPVCValidationFailed, ProblemRepositoryInspectionFailed, ProblemBaselineCheckFailed,
		ProblemSnapshotFailed, ProblemCloneFailed, ProblemVerificationVolumeFailed,
		ProblemRepositorySetupFailed, ProblemBackupFailed, ProblemVerificationFailed,
		ProblemRetentionFailed, ProblemPruneFailed, ProblemWorkerFailed, ProblemWorkerResultFailed,
		ProblemMilestoneRecordingFailed, ProblemCleanupFailed:
		return true
	}
	return false
}

// All reasons together with a blocked run currently take 396 bytes.
const maxBackupProblemsBytes = 512

// BackupProblems records unresolved failures. A replay of BlockedRun cannot
// prove that a later backup recovered from them.
type BackupProblems struct {
	Reasons    []ProblemReason `json:"reasons"`
	BlockedRun string          `json:"blockedRun,omitempty"`
}

func (problems BackupProblems) normalized() (BackupProblems, error) {
	var valid BackupProblems
	var err error
	if problems.BlockedRun != "" {
		if ValidateID(problems.BlockedRun) == nil {
			valid.BlockedRun = problems.BlockedRun
		} else {
			err = fmt.Errorf("invalid blocked backup run")
		}
	}
	for _, reason := range problems.Reasons {
		if !reason.valid() {
			err = fmt.Errorf("unknown backup failure reason")
		} else if !slices.Contains(valid.Reasons, reason) {
			valid.Reasons = append(valid.Reasons, reason)
		}
	}
	slices.Sort(valid.Reasons)
	return valid, err
}

// Encode returns canonical JSON, or the empty string to omit an empty marker.
func (problems BackupProblems) Encode() (string, error) {
	valid, err := problems.normalized()
	if err != nil || len(valid.Reasons) == 0 {
		return "", err
	}
	encoded, err := json.Marshal(valid)
	if err != nil {
		return "", err
	}
	if len(encoded) > maxBackupProblemsBytes {
		return "", fmt.Errorf("backup problems exceed %d bytes", maxBackupProblemsBytes)
	}
	return string(encoded), nil
}

// ParseBackupProblems reads a present annotation. Even on error it returns
// independently valid reasons so the exporter can show them with invalid_state.
func ParseBackupProblems(value string) (BackupProblems, error) {
	var problems BackupProblems
	if len(value) > maxBackupProblemsBytes {
		return problems, fmt.Errorf("backup problems exceed %d bytes", maxBackupProblemsBytes)
	}
	decodeErr := json.NewDecoder(strings.NewReader(value)).Decode(&problems)
	valid, err := problems.normalized()
	if decodeErr != nil || err != nil || len(valid.Reasons) == 0 {
		return valid, fmt.Errorf("invalid backup problems annotation")
	}
	// Comparing with the canonical object also rejects unknown fields,
	// duplicate keys, trailing JSON and noncanonical reason lists.
	canonical, err := json.Marshal(valid)
	if err != nil || string(canonical) != value {
		return valid, fmt.Errorf("noncanonical backup problems annotation")
	}
	return valid, nil
}
