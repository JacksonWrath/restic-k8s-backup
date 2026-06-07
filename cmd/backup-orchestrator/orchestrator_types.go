package main

import (
	"log/slog"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

const (
	backupEnabledLabel         = "backup.restic.io/enabled"
	orchestratedByLabel        = "backup.restic.io/orchestrated-by"
	sourcePVCLabel             = "backup.restic.io/source-pvc"
	stageLabel                 = "backup.restic.io/stage"
	snapshotNameLabel          = "backup.restic.io/snapshot-name"
	clonePVCNameLabel          = "backup.restic.io/clone-pvc-name"
	jobNameLabel               = "backup.restic.io/job-name"
	timestampAnnotation        = "backup.restic.io/timestamp"
	lastBackupRunAnnotation    = "backup.restic.io/last-backup-run"
	lastBackupAtAnnotation     = "backup.restic.io/last-backup-timestamp"
	lastBackupStatusAnnotation = "backup.restic.io/last-backup-status"
	snapshotClassAnnotation    = "backup.restic.io/snapshot-class"
	keepDailyAnnotation        = "backup.restic.io/retention-keep-daily"
	keepWeeklyAnnotation       = "backup.restic.io/retention-keep-weekly"
)

var volumeSnapshotGVR = schema.GroupVersionResource{
	Group:    "snapshot.storage.k8s.io",
	Version:  "v1",
	Resource: "volumesnapshots",
}

type BackupConfig struct {
	Namespace            string
	NfsPvcName           string
	DefaultSnapshotClass string
	ResticSecretName     string
	ResticSecretKey      string
	ResticImage          string
	ClusterName          string
	DefaultKeepDaily     int
	DefaultKeepWeekly    int
	MaxConcurrentJobs    int
	LogLevel             string
	DryRun               bool
	CurrentJobName       string
}

type BackupState string

const (
	StateSkipped      BackupState = "Skipped"
	StateNoResources  BackupState = "NoResources"
	StateSnapshotOnly BackupState = "SnapshotOnly"
	StateCloneOnly    BackupState = "CloneOnly"
	StateJobActive    BackupState = "JobActive"
	StateJobCompleted BackupState = "JobCompleted"
)

type PipelineState struct {
	State        BackupState
	SnapshotName string
	ClonePvcName string
	JobName      string
	JobSucceeded bool
}

type PVCSettings struct {
	SnapshotClass string
	KeepDaily     int
	KeepWeekly    int
}

type Orchestrator struct {
	k8sClient      kubernetes.Interface
	dynamicClient  dynamic.Interface
	config         BackupConfig
	logger         *slog.Logger
	resticPassword string
}
