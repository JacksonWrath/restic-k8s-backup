package orchestrator

import (
	"context"
	"fmt"
	"testing"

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

func TestRunNamespaceBlocksPVCAcrossActiveWorkerAndInspection(t *testing.T) {
	for _, operation := range []run.Operation{run.OperationBackup, run.OperationRestore} {
		t.Run(string(operation), func(t *testing.T) {
			job, pod := workerFixture(t, "worker", "data", operation, false, "")
			client := fake.NewSimpleClientset(job, pod, enabledPVC("apps", "data"))
			o := testOrchestrator(client)
			inv, err := o.inventory(context.Background(), []string{"apps"})
			if err != nil {
				t.Fatal(err)
			}
			if err := o.runNamespace(context.Background(), "apps", inv); err != nil {
				t.Fatal(err)
			}
			if jobCount(t, client, "apps") != 1 {
				t.Fatal("active worker allowed dispatch")
			}
		})
	}
	job, pod := inspectionFixture(t, "inspect", "data", run.OperationBackup, false, "")
	client := fake.NewSimpleClientset(job, pod, enabledPVC("apps", "data"))
	o := testOrchestrator(client)
	inv, err := o.inventory(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.runNamespace(context.Background(), "apps", inv); err != nil {
		t.Fatal(err)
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
			if inv.canDispatch() {
				t.Fatalf("remaining=%d permits dispatch", inv.remaining)
			}
			if err := o.runNamespace(context.Background(), "apps", inv); err != nil {
				t.Fatal(err)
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
	inv, err := o.inventory(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.runNamespace(context.Background(), "apps", inv); err == nil {
		t.Fatal("bad PVC did not report failure")
	}
	if jobCount(t, client, "apps") != 1 {
		t.Fatal("independent PVC did not receive inspection")
	}
}
