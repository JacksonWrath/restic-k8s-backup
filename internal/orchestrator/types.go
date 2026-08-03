package orchestrator

import (
	"log/slog"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
)

const (
	backupEnabledLabel                          = kube.LabelBackupEnabled
	managedByLabel                              = kube.LabelManagedBy
	managedByValue                              = kube.ManagedByValue
	sourcePVCLabel                              = kube.LabelSourcePVC
	stageLabel                                  = kube.LabelStage
	lastBackupRunAnnotation                     = kube.AnnotationLastBackupRun
	lastBackupAtAnnotation                      = kube.AnnotationLastBackupAt
	lastBackupStatusAnnotation                  = kube.AnnotationLastBackupStatus
	lastRestoreValidationAt                     = kube.AnnotationLastRestoreValidation
	snapshotClassAnnotation                     = kube.AnnotationSnapshotClass
	keepDailyAnnotation                         = kube.AnnotationKeepDaily
	keepWeeklyAnnotation                        = kube.AnnotationKeepWeekly
	restoreTriggerAnnotation                    = kube.AnnotationRestoreTrigger
	lastRestoreTimestampAnnotation              = kube.AnnotationLastRestoreTimestamp
	lastRestoreSnapshotAnnotation               = kube.AnnotationLastRestoreSnapshot
	lastRestoreStatusAnnotation                 = kube.AnnotationLastRestoreStatus
	lastRestoreOperationAnnotation              = kube.AnnotationLastRestoreOperation
	lastBackupSnapshotAnnotation                = kube.AnnotationLastBackupSnapshot
	lastBackupRepositoryScopeAnnotation         = kube.AnnotationLastBackupRepositoryScope
	lastBackupCommitAnnotation                  = kube.AnnotationLastBackupCommit
	lastBackupAcceptanceModeAnnotation          = kube.AnnotationLastBackupAcceptanceMode
	lastBackupSnapshotIdentityVersionAnnotation = kube.AnnotationLastBackupSnapshotIdentityVersion
	lastBackupVerificationStatusAnnotation      = kube.AnnotationLastBackupVerificationStatus
	lastAttemptAtAnnotation                     = kube.AnnotationLastAttemptTimestamp
	lastAttemptStatusAnnotation                 = kube.AnnotationLastAttemptStatus
	lastAttemptOperationAnnotation              = kube.AnnotationLastAttemptOperation
	lastAttemptPipelineAnnotation               = kube.AnnotationLastAttemptPipelineID
	lastRetentionMaintenanceIDAnnotation        = kube.AnnotationLastRetentionMaintenanceID
	lastRetentionCommitAnnotation               = kube.AnnotationLastRetentionCommit
	lastRetentionAttemptAnnotation              = kube.AnnotationLastRetentionAttempt
	lastRetentionStartedAtAnnotation            = kube.AnnotationLastRetentionStartedAt
	lastRetentionCompletedAtAnnotation          = kube.AnnotationLastRetentionCompletedAt
	lastRetentionStatusAnnotation               = kube.AnnotationLastRetentionStatus
	lastRetentionIntentSHA256Annotation         = kube.AnnotationLastRetentionIntentSHA256
	lastRetentionErrorAnnotation                = kube.AnnotationLastRetentionError
)

type PVCSettings struct {
	SnapshotClass string
	KeepDaily     int
	KeepWeekly    int
}

type Orchestrator struct {
	kubeClient     *kube.Client
	config         config.Config
	logger         *slog.Logger
	identitySource pipeline.IdentitySource
}

// New returns a finite orchestrator service wired to the supplied Kubernetes
// client, configuration, and logger.
func New(kubeClient *kube.Client, cfg config.Config, logger *slog.Logger) *Orchestrator {
	return &Orchestrator{
		kubeClient:     kubeClient,
		config:         cfg,
		logger:         logger,
		identitySource: pipeline.NewIdentitySource(),
	}
}
