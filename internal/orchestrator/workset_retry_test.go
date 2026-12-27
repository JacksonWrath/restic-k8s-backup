package orchestrator

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

func TestWorkSetLiveHandoffKeepsOnlySlotAheadOfTerminalRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, client := retryFixture(t, true)
	o.config.MaxWorkers = 1
	claims := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
	jobs := batchv1.SchemeGroupVersion.WithResource("jobs")
	var live *batchv1.Job
	// The terminal first attempt sorts first. Its projection can proceed
	// while the second worker is active, but cannot use that worker's slot.
	for _, name := range []string{"data", "live"} {
		source := enabledPVC("apps", name)
		id, err := o.ids.New()
		if err != nil {
			t.Fatal(err)
		}
		source.Annotations = map[string]string{run.AnnotationCurrentRun: string(id), run.AnnotationRestoreCapacity: "8Mi"}
		if name == "data" {
			err = client.Tracker().Update(claims, source, "apps")
		} else {
			err = client.Tracker().Create(claims, source, "apps")
		}
		if err != nil {
			t.Fatal(err)
		}
		state, err := o.parseBackupState(source)
		if err != nil {
			t.Fatal(err)
		}
		if err := o.createBackup(ctx, source, id, true, state); err != nil {
			t.Fatal(err)
		}
		if name == "live" {
			live, err = client.BatchV1().Jobs("apps").Get(ctx, resourceName("backup", name, id), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			active := live.DeepCopy()
			active.Status = batchv1.JobStatus{Active: 1}
			if err := client.Tracker().Update(jobs, active, "apps"); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Delay the controller's final failure condition until the terminal
	// sibling has durably requested its own continuation.
	finished := false
	client.PrependReactor("get", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if finished || action.(k8stesting.GetAction).GetName() != live.Name {
			return false, nil, nil
		}
		obj, err := client.Tracker().Get(claims, "apps", "data")
		if err != nil {
			return true, nil, err
		}
		if obj.(*corev1.PersistentVolumeClaim).Annotations[run.AnnotationVerificationRetry] != "" {
			finished = true
			if err := client.Tracker().Update(jobs, live, "apps"); err != nil {
				return true, nil, err
			}
		}
		return false, nil, nil
	})
	client.ClearActions()
	err := runCapturedWorkSet(ctx, o, "apps")
	if err == nil || errors.Is(err, context.DeadlineExceeded) || !finished {
		t.Fatalf("expected two capacity warnings, got %v", err)
	}
	var order []string
	liveClone := resourceName("clone", "live", run.ID(live.Labels[run.LabelRunID]))
	cleaned := false
	for _, action := range client.Actions() {
		if action.Matches("delete", "persistentvolumeclaims") && action.(k8stesting.DeleteAction).GetName() == liveClone {
			cleaned = true
		}
		if action.Matches("create", "jobs") {
			job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
			if job.Spec.Template.Spec.Containers[0].Args[0] != restic.VerifyRetryCommand {
				t.Fatalf("unexpected new Job %s", job.Name)
			}
			if job.Labels[run.LabelSourcePVC] == "data" && !cleaned {
				t.Fatal("terminal sibling dispatched before the live retry released its clone")
			}
			order = append(order, job.Labels[run.LabelSourcePVC])
		}
	}
	if !sameStrings(order, []string{"live", "data"}) || jobCount(t, client, "apps") != 0 {
		t.Fatalf("retry order %v, expected live then data with full cleanup: %v", order, err)
	}
}

func TestWorkSetNoopRefusesNewPendingRetry(t *testing.T) {
	o, client := retryFixture(t, true)
	ctx := context.Background()
	pvc := pvcForTest(t, client)
	pvc.Annotations[run.AnnotationLastBackupRun] = string(testRunID(t, "0123456789abcdef"))
	pvc.Annotations[run.AnnotationLastBackupCompletedAt] = backupCompletion
	claims := client.CoreV1().PersistentVolumeClaims("apps")
	if _, err := claims.Update(ctx, pvc, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	items, namespaces, err := o.captureWorkSet(ctx, []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	pvc.Annotations[run.AnnotationVerificationRetry] = "{}"
	if _, err := claims.Update(ctx, pvc, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	client.ClearActions()
	if err := o.runWorkSet(ctx, namespaces, items); err == nil || !strings.Contains(err.Error(), "verification retry state changed") {
		t.Fatalf("new retry silently skipped: %v", err)
	}
	for _, action := range client.Actions() {
		switch action.GetVerb() {
		case "create", "delete", "patch", "update":
			t.Fatalf("unexpected mutation %s %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
}
