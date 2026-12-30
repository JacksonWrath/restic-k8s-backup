package run

import "fmt"

const (
	LabelEnabled   = "backup.restic.io/enabled"
	LabelManagedBy = "backup.restic.io/managed-by"
	LabelInstance  = "backup.restic.io/instance"
	LabelNamespace = "backup.restic.io/namespace"
	LabelRunID     = "backup.restic.io/run-id"
	LabelSourcePVC = "backup.restic.io/source-pvc"
	LabelOperation = "backup.restic.io/operation"

	ManagedByValue = "restic-k8s-backup"

	AnnotationForceBackup                 = "backup.restic.io/force-backup"
	AnnotationSnapshotClass               = "backup.restic.io/snapshot-class"
	AnnotationRetentionKeepDaily          = "backup.restic.io/retention-keep-daily"
	AnnotationRetentionKeepWeekly         = "backup.restic.io/retention-keep-weekly"
	AnnotationRestoreSnapshot             = "backup.restic.io/restore-snapshot"
	AnnotationRestoreAllowNonEmpty        = "backup.restic.io/restore-allow-non-empty"
	AnnotationCurrentRun                  = "backup.restic.io/current-run"
	AnnotationBackupProblems              = "backup.restic.io/backup-problems"
	AnnotationLastBackupRun               = "backup.restic.io/last-backup-run"
	AnnotationLastBackupCompletedAt       = "backup.restic.io/last-backup-completed-at"
	AnnotationLastVerificationCompletedAt = "backup.restic.io/last-verification-completed-at"
	AnnotationLastPruneCompletedAt        = "backup.restic.io/last-prune-completed-at"
	AnnotationLastRestoreSnapshot         = "backup.restic.io/last-restore-snapshot"
	AnnotationLastRestoreCompletedAt      = "backup.restic.io/last-restore-completed-at"
)

// Operation is the only kind of application work that may create an
// ephemeral worker. Kubernetes resource kind and validated relationships,
// rather than a resource-kind label, identify individual artifacts.
type Operation string

const (
	OperationBackup  Operation = "backup"
	OperationRestore Operation = "restore"
)

func (operation Operation) Validate() error {
	switch operation {
	case OperationBackup, OperationRestore:
		return nil
	default:
		return fmt.Errorf("operation must be %q or %q", OperationBackup, OperationRestore)
	}
}

func ParseOperation(value string) (Operation, error) {
	operation := Operation(value)
	if err := operation.Validate(); err != nil {
		return "", err
	}
	return operation, nil
}
