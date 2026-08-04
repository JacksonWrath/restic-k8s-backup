package orchestrator

import (
	"context"
	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"log/slog"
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
	if !hasActiveWorker("data", workers) {
		t.Fatal("active worker did not block PVC")
	}
}

func TestRunNamespaceActiveWorkerBlocksSamePVCBeforeInspection(t *testing.T) {
	id, _ := run.ParseID("20260804t120000.000000000z-0123456789abcdef")
	identity := kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: "data", Operation: run.OperationBackup}
	job, err := kube.BuildWorkerJob(kube.WorkerSpec{Name: "backup-data-0123456789abcdef", Namespace: "apps", Identity: identity, Image: "example/repo:v1", Args: []string{"backup"}, ActiveDeadline: time.Minute, ClonePVCName: "clone"})
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID("job")
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "apps", Labels: job.Labels, OwnerReferences: []metav1.OwnerReference{{UID: job.UID, Name: job.Name, Kind: "Job", Controller: ptrBool(true)}}}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Labels: map[string]string{run.LabelEnabled: "true"}}}
	client := fake.NewSimpleClientset(job, pod, pvc)
	o := New(kube.NewClient(client, nil), config.Config{ClusterName: "home", Mode: config.ModeNormal, MaxWorkers: 2}, slog.Default())
	if err := o.runNamespace(context.Background(), "apps", ptrInt(1)); err != nil {
		t.Fatal(err)
	}
	jobs, _ := client.BatchV1().Jobs("apps").List(context.Background(), metav1.ListOptions{})
	if len(jobs.Items) != 1 {
		t.Fatalf("active worker allowed new dispatch: %d", len(jobs.Items))
	}
}
func ptrBool(v bool) *bool { return &v }
func ptrInt(v int) *int    { return &v }
func TestRunResourceNamesCarryRunSuffix(t *testing.T) {
	id, _ := run.ParseID("20260804t120000.000000000z-0123456789abcdef")
	if got := resourceName("backup", "data", id); got != "backup-data-0123456789abcdef" {
		t.Fatal(got)
	}
}

func TestBackupPreflightRejectsMalformedMilestonesBeforeDispatch(t *testing.T) {
	o := &Orchestrator{config: config.Config{DefaultKeepDaily: 7, DefaultKeepWeekly: 4, DefaultSnapshotClass: "snap", PruneInterval: time.Hour}, now: time.Now}
	for _, annotations := range []map[string]string{{run.AnnotationLastBackupRun: "20260804t120000.000000000z-0123456789abcdef"}, {run.AnnotationLastRestoreSnapshot: "bad"}, {run.AnnotationForceBackup: "yes"}, {run.AnnotationRetentionKeepDaily: "1x"}, {run.AnnotationSnapshotClass: "INVALID"}} {
		p := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "data", Annotations: annotations}}
		if _, err := o.parseBackupState(p); err == nil {
			t.Fatalf("invalid state accepted: %v", annotations)
		}
	}
}
