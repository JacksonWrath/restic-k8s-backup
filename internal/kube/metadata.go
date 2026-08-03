package kube

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	LabelBackupEnabled             = "backup.restic.io/enabled"
	LabelManagedBy                 = "backup.restic.io/managed-by"
	LabelOrchestratedBy            = "backup.restic.io/orchestrated-by"
	LabelSourcePVC                 = "backup.restic.io/source-pvc"
	LabelOperation                 = "backup.restic.io/operation"
	LabelStage                     = "backup.restic.io/stage"
	LabelPipelineID                = "backup.restic.io/pipeline-id"
	LabelSnapshotName              = "backup.restic.io/snapshot-name"
	LabelClonePVCName              = "backup.restic.io/clone-pvc-name"
	LabelRestorePVCName            = "backup.restic.io/restore-pvc-name"
	LabelResticSnapshotID          = "backup.restic.io/restic-snapshot-id"
	LabelJobName                   = "backup.restic.io/job-name"
	LabelNFSPVName                 = "backup.restic.io/nfs-pv-name"
	LabelNFSPVCName                = "backup.restic.io/nfs-pvc-name"
	AnnotationTimestamp            = "backup.restic.io/timestamp"
	AnnotationOrchestratedBy       = "backup.restic.io/orchestrated-by-full"
	AnnotationSourcePVC            = "backup.restic.io/source-pvc-full"
	AnnotationSnapshotName         = "backup.restic.io/snapshot-name-full"
	AnnotationClonePVCName         = "backup.restic.io/clone-pvc-name-full"
	AnnotationRestorePVCName       = "backup.restic.io/restore-pvc-name-full"
	AnnotationResticSnapshotID     = "backup.restic.io/restic-snapshot-id-full"
	AnnotationRepositoryScope      = "backup.restic.io/repository-scope"
	AnnotationRepositoryStateInput = "backup.restic.io/repository-state-input"
	AnnotationRepositoryStateImage = "backup.restic.io/repository-state-image"

	AnnotationLastBackupRun                     = "backup.restic.io/last-backup-run"
	AnnotationLastBackupAt                      = "backup.restic.io/last-backup-timestamp"
	AnnotationLastBackupStatus                  = "backup.restic.io/last-backup-status"
	AnnotationLastRestoreValidation             = "backup.restic.io/last-restore-validation-timestamp"
	AnnotationSnapshotClass                     = "backup.restic.io/snapshot-class"
	AnnotationKeepDaily                         = "backup.restic.io/retention-keep-daily"
	AnnotationKeepWeekly                        = "backup.restic.io/retention-keep-weekly"
	AnnotationRestoreTrigger                    = "backup.restic.io/restore-trigger"
	AnnotationRestoreRequest                    = "backup.restic.io/restore-request"
	AnnotationRestoreRequestID                  = "backup.restic.io/restore-request-id"
	AnnotationLastRestoreTimestamp              = "backup.restic.io/last-restore-timestamp"
	AnnotationLastRestoreRequestID              = "backup.restic.io/last-restore-request-id"
	AnnotationLastRestoreSelectionKind          = "backup.restic.io/last-restore-selection-kind"
	AnnotationLastRestoreRepositoryScope        = "backup.restic.io/last-restore-repository-scope"
	AnnotationLastRestoreRepositoryID           = "backup.restic.io/last-restore-repository-id"
	AnnotationLastRestoreHEADGeneration         = "backup.restic.io/last-restore-head-generation"
	AnnotationLastRestoreCommit                 = "backup.restic.io/last-restore-commit"
	AnnotationLastRestoreCommitSHA256           = "backup.restic.io/last-restore-commit-sha256"
	AnnotationLastRestoreHEADSnapshot           = "backup.restic.io/last-restore-head-snapshot"
	AnnotationLastRestoreSnapshot               = "backup.restic.io/last-restore-snapshot"
	AnnotationLastRestoreStatus                 = "backup.restic.io/last-restore-status"
	AnnotationLastRestoreOperation              = "backup.restic.io/last-restore-operation"
	AnnotationLastRestoreError                  = "backup.restic.io/last-restore-error"
	AnnotationLastBackupSnapshot                = "backup.restic.io/last-backup-snapshot"
	AnnotationLastBackupRepositoryScope         = "backup.restic.io/last-backup-repository-scope"
	AnnotationLastBackupCommit                  = "backup.restic.io/last-backup-commit"
	AnnotationLastBackupAcceptanceMode          = "backup.restic.io/last-backup-acceptance-mode"
	AnnotationLastBackupSnapshotIdentityVersion = "backup.restic.io/last-backup-snapshot-identity-version"
	AnnotationLastBackupVerificationStatus      = "backup.restic.io/last-backup-verification-status"
	AnnotationLastAttemptTimestamp              = "backup.restic.io/last-attempt-timestamp"
	AnnotationLastAttemptStatus                 = "backup.restic.io/last-attempt-status"
	AnnotationLastAttemptOperation              = "backup.restic.io/last-attempt-operation"
	AnnotationLastAttemptPipelineID             = "backup.restic.io/last-attempt-pipeline-id"
	AnnotationLastRetentionMaintenanceID        = "backup.restic.io/last-retention-maintenance-id"
	AnnotationLastRetentionCommit               = "backup.restic.io/last-retention-commit"
	AnnotationLastRetentionAttempt              = "backup.restic.io/last-retention-attempt"
	AnnotationLastRetentionStartedAt            = "backup.restic.io/last-retention-started-at"
	AnnotationLastRetentionCompletedAt          = "backup.restic.io/last-retention-completed-at"
	AnnotationLastRetentionStatus               = "backup.restic.io/last-retention-status"
	AnnotationLastRetentionIntentSHA256         = "backup.restic.io/last-retention-intent-sha256"
	AnnotationLastRetentionError                = "backup.restic.io/last-retention-error"

	ManagedByValue = "restic-backup-orchestrator"
)

type Relationships struct {
	SnapshotName     string
	ClonePVCName     string
	RestorePVCName   string
	ResticSnapshotID string
	RepositoryScope  string
}

type Metadata struct {
	Labels      map[string]string
	Annotations map[string]string
}

type MetadataBuilder struct {
	OrchestratedBy string
	Now            func() time.Time
}

func (b MetadataBuilder) Build(identity pipeline.Identity, stage pipeline.Stage, related Relationships) Metadata {
	now := b.Now
	if now == nil {
		now = time.Now
	}
	labels := map[string]string{
		LabelManagedBy:      ManagedByValue,
		LabelOrchestratedBy: SafeLabelValue(defaultOrchestrator(b.OrchestratedBy)),
		LabelSourcePVC:      SafeLabelValue(identity.SourcePVC),
		LabelOperation:      string(identity.Operation),
		LabelStage:          string(stage),
		LabelPipelineID:     SafeLabelValue(identity.PipelineID),
	}
	annotations := map[string]string{
		AnnotationTimestamp:      strconv.FormatInt(now().Unix(), 10),
		AnnotationOrchestratedBy: defaultOrchestrator(b.OrchestratedBy),
		AnnotationSourcePVC:      identity.SourcePVC,
	}
	addRelationship(labels, annotations, LabelSnapshotName, AnnotationSnapshotName, related.SnapshotName)
	addRelationship(labels, annotations, LabelClonePVCName, AnnotationClonePVCName, related.ClonePVCName)
	addRelationship(labels, annotations, LabelRestorePVCName, AnnotationRestorePVCName, related.RestorePVCName)
	addRelationship(labels, annotations, LabelResticSnapshotID, AnnotationResticSnapshotID, related.ResticSnapshotID)
	if related.RepositoryScope != "" {
		annotations[AnnotationRepositoryScope] = related.RepositoryScope
	}
	return Metadata{Labels: labels, Annotations: annotations}
}

func SafeLabelValue(value string) string {
	if len(value) <= 63 && len(validation.IsValidLabelValue(value)) == 0 {
		return value
	}
	sum := sha256.Sum256([]byte(value))
	suffix := hex.EncodeToString(sum[:6])
	prefix := sanitizeLabelValue(value)
	maxPrefix := 63 - len(suffix) - 1
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	prefix = strings.Trim(prefix, "-_.")
	if prefix == "" {
		return suffix
	}
	return prefix + "-" + suffix
}

func addRelationship(labels, annotations map[string]string, labelKey, annotationKey, value string) {
	if value == "" {
		return
	}
	labels[labelKey] = SafeLabelValue(value)
	annotations[annotationKey] = value
}

func defaultOrchestrator(value string) string {
	if value == "" {
		return "backup-orchestrator"
	}
	return value
}

func sanitizeLabelValue(value string) string {
	var builder strings.Builder
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			builder.WriteRune(r)
		default:
			builder.WriteByte('-')
		}
	}
	return builder.String()
}
