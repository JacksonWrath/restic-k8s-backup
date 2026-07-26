package main

import (
	"log/slog"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
)

const (
	backupEnabledLabel             = kube.LabelBackupEnabled
	managedByLabel                 = kube.LabelManagedBy
	managedByValue                 = kube.ManagedByValue
	orchestratedByLabel            = kube.LabelOrchestratedBy
	sourcePVCLabel                 = kube.LabelSourcePVC
	operationLabel                 = kube.LabelOperation
	stageLabel                     = kube.LabelStage
	pipelineIDLabel                = kube.LabelPipelineID
	snapshotNameLabel              = kube.LabelSnapshotName
	clonePVCNameLabel              = kube.LabelClonePVCName
	restorePVCNameLabel            = kube.LabelRestorePVCName
	lastBackupRunAnnotation        = kube.AnnotationLastBackupRun
	lastBackupAtAnnotation         = kube.AnnotationLastBackupAt
	lastBackupStatusAnnotation     = kube.AnnotationLastBackupStatus
	lastRestoreValidationAt        = kube.AnnotationLastRestoreValidation
	snapshotClassAnnotation        = kube.AnnotationSnapshotClass
	keepDailyAnnotation            = kube.AnnotationKeepDaily
	keepWeeklyAnnotation           = kube.AnnotationKeepWeekly
	restoreTriggerAnnotation       = kube.AnnotationRestoreTrigger
	lastRestoreTimestampAnnotation = kube.AnnotationLastRestoreTimestamp
	lastRestoreSnapshotAnnotation  = kube.AnnotationLastRestoreSnapshot
)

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
	Identity                   pipeline.Identity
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
	kubeClient     *kube.Client
	config         config.Config
	logger         *slog.Logger
	resticPassword string
	identitySource pipeline.IdentitySource
}
