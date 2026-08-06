package orchestrator

import (
	"context"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	"k8s.io/client-go/kubernetes/fake"
)

func TestUnreadableTerminalWorkerEvidencePreventsReplacement(t *testing.T) {
	job, pod := workerFixture(t, "backup-old", "data", run.OperationBackup, true, "not-json")
	client := fake.NewSimpleClientset(job, pod, enabledPVC("apps", "data"))
	o := testOrchestrator(client)
	inv, err := o.inventory(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.runNamespace(context.Background(), "apps", inv); err == nil {
		t.Fatal("unreadable terminal worker did not fail")
	}
	if jobCount(t, client, "apps") != 1 {
		t.Fatal("unreadable terminal worker was deleted or replaced")
	}
}

func TestTerminalReconciliationReturnsKnownFailureSeparately(t *testing.T) {
	id := testRunID(t, "0123456789abcdef")
	encoded, err := run.Encode(run.Result{Version: run.ResultVersion, RunID: id, Operation: run.OperationRestore, Restore: run.ComponentResult{Attempted: true}})
	if err != nil {
		t.Fatal(err)
	}
	job, pod := workerFixture(t, "restore-old", "data", run.OperationRestore, true, string(encoded))
	client := fake.NewSimpleClientset(job, pod)
	o := testOrchestrator(client)
	managed, err := o.kube.ListManagedWork(context.Background(), "apps", kube.WorkerSelector{Instance: "home"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := o.reconcileTerminalWorkers(context.Background(), enabledPVC("apps", "data"), managed.Workers)
	if result.evidence != terminalEvidenceKnown || err == nil {
		t.Fatalf("result=%v err=%v", result, err)
	}
}
