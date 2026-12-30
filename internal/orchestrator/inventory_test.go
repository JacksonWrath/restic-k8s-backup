package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestInventoryAccountsForActiveBackupRestoreAndInspectionIncludingMissingPVC(t *testing.T) {
	backup, backupPod := workerFixture(t, "backup", "disabled", run.OperationBackup, false, "")
	restore, restorePod := workerFixture(t, "restore", "missing", run.OperationRestore, false, "")
	inspect, inspectPod := inspectionFixture(t, "inspect", "missing-inspection", run.OperationBackup, false, "")
	o := testOrchestrator(fake.NewSimpleClientset(backup, backupPod, restore, restorePod, inspect, inspectPod))
	inv, err := o.inventory(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	if inv.remaining != -2 {
		t.Fatalf("remaining=%d, want -2", inv.remaining)
	}
}

func TestInventoryRefreshRecalculatesBudgetWhenNewActivityAppears(t *testing.T) {
	client := fake.NewSimpleClientset()
	o := testOrchestrator(client)
	first, err := o.inventory(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	if first.remaining != 1 {
		t.Fatalf("first remaining=%d", first.remaining)
	}
	job, pod := inspectionFixture(t, "inspect", "data", run.OperationBackup, false, "")
	if _, err := client.BatchV1().Jobs("apps").Create(context.Background(), job, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().Pods("apps").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	second, err := o.inventory(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	if second.remaining != 0 {
		t.Fatalf("refreshed remaining=%d", second.remaining)
	}
}

func TestRunWorkSetBlocksPVCAcrossActiveWorkerAndInspection(t *testing.T) {
	for _, operation := range []run.Operation{run.OperationBackup, run.OperationRestore} {
		t.Run(string(operation), func(t *testing.T) {
			id := testRunID(t, "0123456789abcdef")
			job, pod := workerFixture(t, resourceName(string(operation), "data", id), "data", operation, false, "")
			pvc := enabledPVC("apps", "data")
			if operation == run.OperationRestore {
				job.Spec.Template.Annotations = map[string]string{kube.RestoreTargetUIDAnnotation: string(pvc.UID)}
			}
			client := fake.NewSimpleClientset(job, pod, pvc)
			o := testOrchestrator(client)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			defer cancel()
			if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("err=%v, want deadline while exact active worker remains", err)
			}
			if jobCount(t, client, "apps") != 1 {
				t.Fatal("active worker allowed dispatch")
			}
		})
	}
	job, pod := inspectionFixture(t, "inspect", "data", run.OperationBackup, false, "")
	client := fake.NewSimpleClientset(job, pod, enabledPVC("apps", "data"))
	o := testOrchestrator(client)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v, want deadline while exact active inspection remains", err)
	}
	if jobCount(t, client, "apps") != 1 {
		t.Fatal("active inspection allowed dispatch")
	}
}

func TestInventoryCapacityBlocksNewPVCAtZeroAndBelowCurrentActivity(t *testing.T) {
	for _, maximum := range []int{1, 0} {
		t.Run(fmt.Sprintf("maximum-%d", maximum), func(t *testing.T) {
			job, pod := workerFixture(t, "backup-busy", "busy", run.OperationBackup, false, "")
			client := fake.NewSimpleClientset(job, pod, enabledPVC("apps", "data"))
			o := testOrchestrator(client)
			o.config.MaxWorkers = maximum
			inv, err := o.inventory(context.Background(), []string{"apps"})
			if err != nil {
				t.Fatal(err)
			}
			if inv.remaining > 0 {
				t.Fatalf("remaining=%d permits dispatch", inv.remaining)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			defer cancel()
			if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("err=%v, want deadline while inventory-only worker consumes capacity", err)
			}
			if jobCount(t, client, "apps") != 1 {
				t.Fatal("capacity exhaustion allowed new inspection")
			}
		})
	}
}

func TestRunNamespaceContinuesIndependentPVCs(t *testing.T) {
	bad := enabledPVC("apps", "bad")
	bad.Annotations = map[string]string{run.AnnotationForceBackup: "invalid"}
	good := enabledPVC("apps", "good")
	client := fake.NewSimpleClientset(bad, good)
	o := testOrchestrator(client)
	o.ids = fixedIDs()
	if err := runCapturedWorkSet(context.Background(), o, "apps"); err == nil {
		t.Fatal("bad PVC did not report failure")
	}
	if jobCount(t, client, "apps") != 1 {
		t.Fatal("independent PVC did not receive inspection")
	}
}
