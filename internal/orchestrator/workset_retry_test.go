package orchestrator

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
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

func TestWorkSetRetryReservationOnRecoveryReadFailure(t *testing.T) {
	for _, phase := range []string{"active", "terminal"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			o, c, job, pod := interruptedLiveRetry(t, ctx)
			o.config.MaxWorkers = 1
			if err := c.Tracker().Create(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), enabledPVC("apps", "other"), "apps"); err != nil {
				t.Fatal(err)
			}
			result := capacityResult(run.ID(job.Labels[run.LabelRunID]), true)
			if phase == "terminal" {
				markWorkerTerminal(t, c, job, pod, result, true)
			}
			injected := errors.New("failed to refresh retry source")
			c.PrependReactor("get", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() != "data" {
					return false, nil, nil
				}
				// The Job can finish between inventory and the failed read.
				if phase == "active" {
					markWorkerTerminal(t, c, job, pod, result, true)
				}
				return true, nil, injected
			})
			c.PrependReactor("create", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("unexpected dispatch")
			})
			c.ClearActions()
			if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, injected) || ctx.Err() != nil {
				t.Fatalf("expected blocked retry recovery: %v", err)
			}
			for _, a := range c.Actions() {
				if a.Matches("create", "jobs") || a.Matches("delete", "jobs") {
					t.Fatalf("unexpected Job %s while retry evidence is unresolved", a.GetVerb())
				}
			}
		})
	}
}

func TestWorkSetBlockedLiveRetryReservesOnlyOneSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	o, c, job, _ := interruptedLiveRetry(t, ctx)
	o.config.MaxWorkers = 2
	claims := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
	for _, name := range []string{"other", "third"} {
		if err := c.Tracker().Create(claims, enabledPVC("apps", name), "apps"); err != nil {
			t.Fatal(err)
		}
	}
	injected := errors.New("lost active retry observation")
	c.PrependReactor("get", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.GetAction).GetName() == job.Name {
			return true, nil, injected
		}
		return false, nil, nil
	})
	installControlledWorkSetJobs(t, c, func(j *batchv1.Job) (bool, bool, string, error) {
		if j.Spec.Template.Spec.Containers[0].Args[0] == restic.InspectionCommand {
			return true, true, absentInspectionMessage(j), nil
		}
		return true, true, backupMessage(j, true), nil
	})
	if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, injected) || ctx.Err() != nil {
		t.Fatalf("active retry must leave one usable slot: %v", err)
	}
	for _, name := range []string{"other", "third"} {
		p, err := c.CoreV1().PersistentVolumeClaims("apps").Get(ctx, name, metav1.GetOptions{})
		if err != nil || p.Annotations[run.AnnotationLastBackupRun] == "" {
			t.Fatalf("missing independent backup for %s: %v", name, err)
		}
	}
}

func TestWorkSetBackupAfterRecovery(t *testing.T) {
	for _, tc := range []struct {
		kind, schedule string
		wantBackup     bool
	}{
		{"restore", "due", true}, {"restore", "forced", true}, {"restore", "recent", false},
		{"failed restore", "forced", false},
		{"retry", "due", true}, {"retry", "forced", true}, {"retry", "recent", false},
		{"first worker", "due", true},
	} {
		t.Run(tc.kind+"/"+tc.schedule, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			var o *Orchestrator
			var c *fake.Clientset
			id := testRunID(t, "0123456789abcdef")
			snapshot := restoreSnapshotNewest
			switch tc.kind {
			case "retry":
				var job *batchv1.Job
				var pod *corev1.Pod
				o, c, job, pod = interruptedLiveRetry(t, ctx)
				id = run.ID(job.Labels[run.LabelRunID])
				markWorkerTerminal(t, c, job, pod, capacityResult(id, true), true)
				snapshot = strings.Repeat("c", 64)
			case "first worker":
				o, c = retryFixture(t, true)
				p := pvcForTest(t, c)
				p.Annotations[run.AnnotationCurrentRun] = string(id)
				if _, err := c.CoreV1().PersistentVolumeClaims("apps").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
				state, err := o.parseBackupState(p)
				if err != nil {
					t.Fatal(err)
				}
				if err := o.createBackup(ctx, p, id, true, state); err != nil {
					t.Fatal(err)
				}
				snapshot = strings.Repeat("c", 64)
			default:
				o, c = retryFixture(t, true)
				success := tc.kind == "restore"
				job, pod := workerFixture(t, resourceName("restore", "data", id), "data", run.OperationRestore, true, string(mustRestoreResult(t, success)))
				job.Spec.Template.Annotations = map[string]string{kube.RestoreTargetUIDAnnotation: string(pvcForTest(t, c).UID)}
				if success {
					job.Status = batchv1.JobStatus{Succeeded: 1}
					pod.Status.Phase = corev1.PodSucceeded
				}
				if err := c.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), job, "apps"); err != nil {
					t.Fatal(err)
				}
				if err := c.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, "apps"); err != nil {
					t.Fatal(err)
				}
			}
			p := pvcForTest(t, c)
			if tc.kind != "retry" && tc.schedule != "due" {
				p.Annotations[run.AnnotationLastBackupRun] = string(testRunID(t, "1111111111111111"))
				p.Annotations[run.AnnotationLastBackupCompletedAt] = backupCompletion
			}
			if tc.schedule == "forced" {
				p.Annotations[run.AnnotationForceBackup] = "true"
			} else if tc.schedule == "due" {
				later := o.now().Add(o.config.BackupInterval)
				o.now = func() time.Time { return later }
			}
			if _, err := c.CoreV1().PersistentVolumeClaims("apps").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			var commands []string
			installControlledWorkSetJobs(t, c, func(j *batchv1.Job) (bool, bool, string, error) {
				command := j.Spec.Template.Spec.Containers[0].Args[0]
				commands = append(commands, command)
				switch command {
				case restic.InspectionCommand:
					result := inspectionResult(repository.InspectionRepositoryReadable, restoreLookup(snapshot), nil)
					result.RunID = run.ID(j.Labels[run.LabelRunID])
					result.NewestComplete.Snapshot.RunID = id
					msg, err := repository.EncodeInspectionResult(result)
					return true, true, string(msg), err
				case "backup":
					return true, true, backupMessage(j, true), nil
				case restic.VerifyRetryCommand:
					return true, true, capacityResult(id, true), nil
				}
				return false, false, "", errors.New("unexpected worker")
			})
			err := runCapturedWorkSet(ctx, o, "apps")
			if ctx.Err() != nil || (err == nil) != (tc.kind == "restore") ||
				((tc.kind == "retry" || tc.kind == "first worker") && !strings.Contains(err.Error(), run.VerificationLargerTargetUsed)) {
				t.Fatalf("unexpected recovery status: %v", err)
			}
			a := pvcForTest(t, c).Annotations
			var want []string
			if tc.kind == "first worker" {
				want = append(want, restic.VerifyRetryCommand)
			}
			if tc.wantBackup {
				want = append(want, restic.InspectionCommand, "backup")
			}
			if !sameStrings(commands, want) || jobCount(t, c, "apps") != 0 || a[run.AnnotationVerificationRetry] != "" ||
				(tc.wantBackup && (a[run.AnnotationLastBackupRun] == p.Annotations[run.AnnotationLastBackupRun] || a[run.AnnotationForceBackup] != "")) {
				t.Fatalf("commands %v, want %v after recovery: %v, %v", commands, want, a, err)
			}
		})
	}
}

func TestWorkSetFreshRetryDoesNotRepeatDueBackup(t *testing.T) {
	o, c := retryFixture(t, true)
	// Even a newly accepted backup can be due again by the time its
	// verification finishes. The next invocation handles that interval.
	later := o.now().Add(o.config.BackupInterval)
	o.now = func() time.Time { return later }
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := runCapturedWorkSet(ctx, o, "apps"); err == nil || !strings.Contains(err.Error(), run.VerificationLargerTargetUsed) {
		t.Fatalf("expected larger target warning, got %v", err)
	}
	checkRetry(t, c, true)
	inspections := 0
	for _, action := range c.Actions() {
		if action.Matches("create", "jobs") && action.(k8stesting.CreateAction).GetObject().(*batchv1.Job).Spec.Template.Spec.Containers[0].Args[0] == restic.InspectionCommand {
			inspections++
		}
	}
	if inspections != 1 {
		t.Fatalf("expected one inspection, got %d", inspections)
	}
}
