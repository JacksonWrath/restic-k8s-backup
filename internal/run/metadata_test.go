package run

import "testing"

func TestFrozenMetadataVocabulary(t *testing.T) {
	t.Parallel()

	if LabelManagedBy != "backup.restic.io/managed-by" || LabelInstance != "backup.restic.io/instance" || LabelRunID != "backup.restic.io/run-id" || LabelSourcePVC != "backup.restic.io/source-pvc" || LabelOperation != "backup.restic.io/operation" {
		t.Fatalf("resource label vocabulary changed")
	}
	if ManagedByValue != "restic-k8s-backup" {
		t.Fatalf("ManagedByValue = %q", ManagedByValue)
	}
	if LabelNamespace != "backup.restic.io/namespace" {
		t.Fatalf("LabelNamespace = %q", LabelNamespace)
	}
	if AnnotationForceBackup != "backup.restic.io/force-backup" || AnnotationRestoreSnapshot != "backup.restic.io/restore-snapshot" || AnnotationRestoreAllowNonEmpty != "backup.restic.io/restore-allow-non-empty" || AnnotationCurrentRun != "backup.restic.io/current-run" {
		t.Fatalf("PVC control annotation vocabulary changed")
	}
	if AnnotationLastBackupRun != "backup.restic.io/last-backup-run" || AnnotationLastBackupCompletedAt != "backup.restic.io/last-backup-completed-at" || AnnotationLastVerificationCompletedAt != "backup.restic.io/last-verification-completed-at" || AnnotationLastPruneCompletedAt != "backup.restic.io/last-prune-completed-at" || AnnotationLastRestoreSnapshot != "backup.restic.io/last-restore-snapshot" || AnnotationLastRestoreCompletedAt != "backup.restic.io/last-restore-completed-at" {
		t.Fatalf("PVC milestone annotation vocabulary changed")
	}
}

func TestOperationValidation(t *testing.T) {
	t.Parallel()

	for _, operation := range []Operation{OperationBackup, OperationRestore} {
		if err := operation.Validate(); err != nil {
			t.Errorf("Validate(%q) error = %v", operation, err)
		}
	}
	if _, err := ParseOperation("verify"); err == nil {
		t.Fatal("ParseOperation accepted an unsupported operation")
	}
}
