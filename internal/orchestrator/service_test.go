package orchestrator

import (
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	"testing"
	"time"
)

func TestBackupDueAndActiveWorkAreConservative(t *testing.T) {
	p := &corev1.PersistentVolumeClaim{}
	if !backupDue(p, time.Hour, time.Now()) {
		t.Fatal("no baseline must be due")
	}
	p.Annotations = map[string]string{run.AnnotationLastBackupCompletedAt: "not-a-time"}
	if backupDue(p, time.Hour, time.Now()) {
		t.Fatal("malformed milestone must not become due")
	}
	id, _ := run.ParseID("20260804t120000.000000000z-0123456789abcdef")
	workers := []kube.ManagedWorker{{Identity: kube.ManagedIdentity{RunID: id, SourcePVC: "data", Operation: run.OperationBackup}}}
	if !hasActiveWork("data", workers, nil) {
		t.Fatal("active worker did not block PVC")
	}
}
func TestRunResourceNamesCarryRunSuffix(t *testing.T) {
	id, _ := run.ParseID("20260804t120000.000000000z-0123456789abcdef")
	if got := resourceName("backup", "data", id); got != "backup-data-0123456789abcdef" {
		t.Fatal(got)
	}
}
