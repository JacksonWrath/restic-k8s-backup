package main

import (
	"log/slog"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

const (
	backupEnabledLabel             = "backup.restic.io/enabled"
	managedByLabel                 = "backup.restic.io/managed-by"
	managedByValue                 = "restic-backup-orchestrator"
	orchestratedByLabel            = "backup.restic.io/orchestrated-by"
	sourcePVCLabel                 = "backup.restic.io/source-pvc"
	stageLabel                     = "backup.restic.io/stage"
	snapshotNameLabel              = "backup.restic.io/snapshot-name"
	clonePVCNameLabel              = "backup.restic.io/clone-pvc-name"
	restorePVCNameLabel            = "backup.restic.io/restore-pvc-name"
	jobNameLabel                   = "backup.restic.io/job-name"
	timestampAnnotation            = "backup.restic.io/timestamp"
	lastBackupRunAnnotation        = "backup.restic.io/last-backup-run"
	lastBackupAtAnnotation         = "backup.restic.io/last-backup-timestamp"
	lastBackupStatusAnnotation     = "backup.restic.io/last-backup-status"
	lastRestoreValidationAt        = "backup.restic.io/last-restore-validation-timestamp"
	snapshotClassAnnotation        = "backup.restic.io/snapshot-class"
	keepDailyAnnotation            = "backup.restic.io/retention-keep-daily"
	keepWeeklyAnnotation           = "backup.restic.io/retention-keep-weekly"
	restoreTriggerAnnotation       = "backup.restic.io/restore-trigger"
	lastRestoreTimestampAnnotation = "backup.restic.io/last-restore-timestamp"
	lastRestoreSnapshotAnnotation  = "backup.restic.io/last-restore-snapshot"
	nfsPVNameLabel                 = "backup.restic.io/nfs-pv-name"
	nfsPVCNameLabel                = "backup.restic.io/nfs-pvc-name"
)

var volumeSnapshotGVR = schema.GroupVersionResource{
	Group:    "snapshot.storage.k8s.io",
	Version:  "v1",
	Resource: "volumesnapshots",
}

type BackupState string

const (
	StateSkipped                  BackupState = "Skipped"
	StateNoResources              BackupState = "NoResources"
	StateSnapshotOnly             BackupState = "SnapshotOnly"
	StateCloneOnly                BackupState = "CloneOnly"
	StateBackupJobActive          BackupState = "BackupJobActive"
	StateBackupJobCompleted       BackupState = "BackupJobCompleted"
	StateVerificationRestoreOnly  BackupState = "VerificationRestoreOnly"
	StateVerificationJobActive    BackupState = "VerificationJobActive"
	StateVerificationJobCompleted BackupState = "VerificationJobCompleted"
	StateRestoreJobActive         BackupState = "RestoreJobActive"
	StateRestoreJobCompleted      BackupState = "RestoreJobCompleted"
)

type PipelineState struct {
	State                      BackupState
	SnapshotName               string
	ClonePVCName               string
	NFSPVName                  string
	NFSPVCName                 string
	BackupJobName              string
	BackupJobSucceeded         bool
	VerificationRestorePVCName string
	VerificationJobName        string
	VerificationJobSucceeded   bool
}

type PVCSettings struct {
	SnapshotClass string
	KeepDaily     int
	KeepWeekly    int
}

type Orchestrator struct {
	k8sClient      kubernetes.Interface
	dynamicClient  dynamic.Interface
	config         config.Config
	logger         *slog.Logger
	resticPassword string
}
