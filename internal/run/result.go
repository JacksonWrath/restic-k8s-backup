package run

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	ResultVersion              = 1
	TerminationLogPath         = "/dev/termination-log"
	MaxTerminationMessageBytes = 4096
	// This leaves room for worst-case JSON escaping and every required result
	// field while remaining below Kubernetes' 4096-byte message limit.
	MaxOverallErrorBytes = 512
)

// ComponentResult records one independently observable worker component. A
// zero value means the component was not attempted.
type ComponentResult struct {
	Attempted bool `json:"attempted"`
	Succeeded bool `json:"succeeded"`
}

// Result is the complete worker-to-orchestrator protocol. Error is bounded
// diagnostic text for logs only; it is never PVC milestone state.
type Result struct {
	Version                 int             `json:"version"`
	RunID                   ID              `json:"runId"`
	Operation               Operation       `json:"operation"`
	RepositorySetupFailed   bool            `json:"repositorySetupFailed,omitempty"`
	Backup                  ComponentResult `json:"backup"`
	BackupSnapshotID        string          `json:"backupSnapshotId,omitempty"`
	BackupCompletedAt       string          `json:"backupCompletedAt,omitempty"`
	Verification            ComponentResult `json:"verification"`
	VerificationCompletedAt string          `json:"verificationCompletedAt,omitempty"`
	Retention               ComponentResult `json:"retention"`
	Prune                   ComponentResult `json:"prune"`
	PruneCompletedAt        string          `json:"pruneCompletedAt,omitempty"`
	Restore                 ComponentResult `json:"restore"`
	RestoreSnapshotID       string          `json:"restoreSnapshotId,omitempty"`
	RestoreCompletedAt      string          `json:"restoreCompletedAt,omitempty"`
	ErrorCode               string          `json:"errorCode,omitempty"`
	Error                   string          `json:"error,omitempty"`
}

func (result Result) Validate() error {
	if result.Version != ResultVersion {
		return fmt.Errorf("worker result version must be %d", ResultVersion)
	}
	if err := result.RunID.Validate(); err != nil {
		return fmt.Errorf("worker result run ID: %w", err)
	}
	if err := result.Operation.Validate(); err != nil {
		return fmt.Errorf("worker result operation: %w", err)
	}
	if err := validateOverallError(result.Error); err != nil {
		return err
	}
	if result.RepositorySetupFailed && (result.Operation != OperationBackup || result.Backup.Attempted) {
		return fmt.Errorf("repository setup failure is only valid before a backup attempt")
	}

	if err := validateComponent("backup", result.Backup); err != nil {
		return err
	}
	if err := validateComponent("verification", result.Verification); err != nil {
		return err
	}
	if err := validateComponent("retention", result.Retention); err != nil {
		return err
	}
	if err := validateComponent("prune", result.Prune); err != nil {
		return err
	}
	if err := validateComponent("restore", result.Restore); err != nil {
		return err
	}
	if err := validateBackupSuccess(result.Backup, result.BackupSnapshotID, result.BackupCompletedAt); err != nil {
		return err
	}
	if err := validateCompletionSuccess("verification", result.Verification, result.VerificationCompletedAt); err != nil {
		return err
	}
	if err := validateCompletionSuccess("prune", result.Prune, result.PruneCompletedAt); err != nil {
		return err
	}
	if err := validateRestoreSuccess(result.Restore, result.RestoreSnapshotID, result.RestoreCompletedAt); err != nil {
		return err
	}

	switch result.Operation {
	case OperationBackup:
		if result.Restore.Attempted {
			return fmt.Errorf("backup result must not attempt restore")
		}
		if !result.Backup.Succeeded && (result.Verification.Attempted || result.Retention.Attempted || result.Prune.Attempted) {
			return fmt.Errorf("backup result cannot attempt later components after an unsuccessful backup")
		}
		if result.Verification.Attempted && !result.Verification.Succeeded && (result.Retention.Attempted || result.Prune.Attempted) {
			return fmt.Errorf("backup result cannot attempt retention or prune after a failed verification")
		}
	case OperationRestore:
		if result.Backup.Attempted || result.Verification.Attempted || result.Retention.Attempted || result.Prune.Attempted {
			return fmt.Errorf("restore result must not contain backup components")
		}
	}
	if result.ErrorCode != "" {
		if result.ErrorCode != RestoreTargetENOSPC || result.Error == "" {
			return fmt.Errorf("worker error code must describe a known failure with a diagnostic")
		}
		failed := result.Restore
		if result.Operation == OperationBackup {
			failed = result.Verification
		}
		if !failed.Attempted || failed.Succeeded {
			return fmt.Errorf("target exhaustion requires a failed verification or restore")
		}
	}
	return nil
}

// Encode serializes one validated JSON object suitable for Kubernetes'
// termination-message field.
func Encode(result Result) ([]byte, error) {
	if err := result.Validate(); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return nil, fmt.Errorf("marshal worker result: %w", err)
	}
	if len(encoded) > MaxTerminationMessageBytes {
		return nil, fmt.Errorf("worker result is %d bytes, exceeds termination-message limit of %d", len(encoded), MaxTerminationMessageBytes)
	}
	return encoded, nil
}

// WriteTerminationLog writes one bounded JSON object to the supplied
// termination-log writer.
func WriteTerminationLog(writer io.Writer, result Result) error {
	encoded, err := Encode(result)
	if err != nil {
		return err
	}
	if _, err := writer.Write(encoded); err != nil {
		return fmt.Errorf("write worker termination result: %w", err)
	}
	return nil
}

// Decode reads one bounded JSON object produced by a worker.
func Decode(encoded []byte) (Result, error) {
	if len(encoded) > MaxTerminationMessageBytes {
		return Result{}, fmt.Errorf("worker termination result is %d bytes, exceeds limit of %d", len(encoded), MaxTerminationMessageBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	var result Result
	if err := decoder.Decode(&result); err != nil {
		return Result{}, fmt.Errorf("decode worker termination result: %w", err)
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return Result{}, err
	}
	if err := result.Validate(); err != nil {
		return Result{}, err
	}
	// Only the exact worker encoding can authorize a further attempt. JSON
	// decoding alone tolerates duplicate fields and omitted component states.
	if result.ErrorCode != "" {
		expected, err := Encode(result)
		if err != nil || !bytes.Equal(encoded, expected) {
			return Result{}, fmt.Errorf("noncanonical worker failure evidence")
		}
	}
	return result, nil
}

func validateComponent(name string, component ComponentResult) error {
	if !component.Attempted {
		if component.Succeeded {
			return fmt.Errorf("%s result was not attempted but succeeded", name)
		}
	}
	return nil
}

func validateBackupSuccess(component ComponentResult, snapshotID, completedAt string) error {
	if !component.Succeeded {
		if snapshotID != "" || completedAt != "" {
			return fmt.Errorf("unsuccessful backup result must not have a snapshot ID or backupCompletedAt")
		}
		return nil
	}
	if err := ValidateSnapshotID(snapshotID); err != nil {
		return fmt.Errorf("successful backup result snapshot ID: %w", err)
	}
	return validateCompletedAt("backup", completedAt)
}

func validateCompletionSuccess(component string, result ComponentResult, completedAt string) error {
	if !result.Succeeded {
		if completedAt != "" {
			return fmt.Errorf("unsuccessful %s result must not have a completion time", component)
		}
		return nil
	}
	return validateCompletedAt(component, completedAt)
}

func validateRestoreSuccess(component ComponentResult, snapshotID, completedAt string) error {
	if !component.Succeeded {
		if snapshotID != "" || completedAt != "" {
			return fmt.Errorf("unsuccessful restore result must not have a snapshot ID or completion time")
		}
		return nil
	}
	if err := ValidateSnapshotID(snapshotID); err != nil {
		return fmt.Errorf("successful restore result snapshot ID: %w", err)
	}
	return validateCompletedAt("restore", completedAt)
}

func validateCompletedAt(component, value string) error {
	if value == "" {
		return fmt.Errorf("successful %s result is missing completion time", component)
	}
	if _, err := ParseMilestoneTime(value); err != nil {
		return fmt.Errorf("%s completion time %w", component, err)
	}
	return nil
}

// ParseMilestoneTime checks the shared worker and PVC timestamp format.
func ParseMilestoneTime(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || parsed.UTC().Format(time.RFC3339Nano) != value {
		return time.Time{}, fmt.Errorf("must be canonical UTC RFC3339Nano")
	}
	return parsed, nil
}

func validateOverallError(value string) error {
	if value == "" {
		return nil
	}
	if !utf8.ValidString(value) || len(value) > MaxOverallErrorBytes || strings.TrimSpace(value) != value {
		return fmt.Errorf("worker result error must be trimmed valid UTF-8 of at most %d bytes", MaxOverallErrorBytes)
	}
	for _, character := range value {
		if character < 0x20 || character == 0x7f {
			return fmt.Errorf("worker result error must not contain control characters")
		}
	}
	return nil
}

func ensureJSONEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); err == io.EOF {
		return nil
	} else if err == nil {
		return fmt.Errorf("worker termination result contains trailing JSON")
	} else {
		return fmt.Errorf("decode trailing worker termination data: %w", err)
	}
}
