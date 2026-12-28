package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestRetryRejectsChangedInputsBeforeFirstPod(t *testing.T) {
	for _, change := range []string{"verify-more", "clone", "terminating-source"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			o, c, job, pod := interruptedLiveRetry(t, ctx)
			before := pvcForTest(t, c)
			id := run.ID(job.Labels[run.LabelRunID])
			pods := corev1.SchemeGroupVersion.WithResource("pods")
			if err := c.Tracker().Delete(pods, pod.Namespace, pod.Name); err != nil {
				t.Fatal(err)
			}
			job.Status = batchv1.JobStatus{}
			if err := c.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), job, job.Namespace); err != nil {
				t.Fatal(err)
			}
			// Let the exact Job wait observe zero Pods before the input changes.
			polls := 0
			c.PrependReactor("get", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() != job.Name {
					return false, nil, nil
				}
				polls++
				if polls != 2 {
					return false, nil, nil
				}
				claims := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
				changed := before.DeepCopy()
				if change == "terminating-source" {
					now := metav1.Now()
					changed.DeletionTimestamp = &now
				} else {
					obj, err := c.Tracker().Get(claims, before.Namespace, resourceName(change, before.Name, id))
					if err != nil {
						return true, nil, err
					}
					changed = obj.(*corev1.PersistentVolumeClaim).DeepCopy()
					changed.UID = "replacement"
					changed.Spec.VolumeName = "replacement-pv"
				}
				if err := c.Tracker().Update(claims, changed, changed.Namespace); err != nil {
					return true, nil, err
				}
				if err := c.Tracker().Create(pods, pod, pod.Namespace); err != nil {
					return true, nil, err
				}
				markWorkerTerminal(t, c, job, pod, capacityResult(id, true), true)
				return false, nil, nil
			})
			c.ClearActions()
			err := runCapturedWorkSet(ctx, o, before.Namespace)
			after := pvcForTest(t, c).Annotations
			if err == nil || polls < 2 || after[run.AnnotationLastVerificationCompletedAt] != "" || after[run.AnnotationLastPruneCompletedAt] != "" {
				t.Fatalf("accepted retry after %s changed: polls=%d verified=%q prune=%q err=%v", change, polls, after[run.AnnotationLastVerificationCompletedAt], after[run.AnnotationLastPruneCompletedAt], err)
			}
			for _, key := range []string{run.AnnotationLastBackupRun, run.AnnotationLastBackupCompletedAt, run.AnnotationVerificationCapacityWarning, run.AnnotationVerificationRetry} {
				if after[key] == "" || after[key] != before.Annotations[key] {
					t.Fatalf("%s changed after input mismatch", key)
				}
			}
			if _, err := c.Tracker().Get(pods, pod.Namespace, pod.Name); err != nil || jobCount(t, c, job.Namespace) != 1 {
				t.Fatalf("lost terminal worker evidence: %v", err)
			}
			for _, a := range c.Actions() {
				if a.GetVerb() == "create" || a.GetVerb() == "delete" {
					t.Fatalf("unexpected %s %s after input mismatch", a.GetVerb(), a.GetResource().Resource)
				}
			}
		})
	}
}

func TestVerificationPinnedDeletionDeadline(t *testing.T) {
	for _, target := range []string{"verify", "clone"} {
		t.Run("first-pass-cleanup/"+target, func(t *testing.T) {
			testFirstPassCleanup(t, target, "stall")
		})
	}
	for _, tc := range []struct{ phase, resource, prefix string }{
		{"retry-preparation", "jobs", "backup-data-"},
		{"retry-preparation", "pods", "backup-data-"},
		{"retry-preparation", "persistentvolumeclaims", "verify-data-"},
		{"retry-cleanup", "persistentvolumeclaims", "verify-more-data-"},
	} {
		t.Run(tc.phase+"/"+tc.resource, func(t *testing.T) {
			o, c := retryFixture(t, true)
			o.config.RecordBackupProblems = true
			o.config.WorkerActiveDeadline = 100 * time.Millisecond
			interrupted := errors.New("interrupted before first deletion")
			restart := tc.phase == "retry-preparation"
			if restart {
				o.config.WorkerActiveDeadline = 2 * time.Second
			}
			stall := true
			c.PrependReactor("delete", tc.resource, func(a k8stesting.Action) (bool, runtime.Object, error) {
				if !stall || !strings.HasPrefix(a.(k8stesting.DeleteAction).GetName(), tc.prefix) {
					return false, nil, nil
				}
				if restart {
					restart = false
					return true, nil, interrupted
				}
				return true, nil, nil
			})
			if restart {
				if err := runCapturedWorkSet(t.Context(), o, "apps"); !errors.Is(err, interrupted) {
					t.Fatal(err)
				}
				// A resumed handoff has only the unspent part of the original deadline.
				now := o.now().Add(o.config.WorkerActiveDeadline - 100*time.Millisecond)
				o.now = func() time.Time { return now }
			}
			checkTimeout := func() {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				err := runCapturedWorkSet(ctx, o, "apps")
				if ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected bounded deletion wait, caller=%v result=%v", ctx.Err(), err)
				}
			}
			checkTimeout()
			p := pvcForTest(t, c)
			a := p.Annotations
			id := run.ID(a[run.AnnotationLastBackupRun])
			assertProblems(t, p, id, run.ProblemCleanupFailed)
			if a[run.AnnotationLastBackupCompletedAt] != backupCompletion || a[run.AnnotationCurrentRun] != "" {
				t.Fatalf("lost completed backup after stalled cleanup: %v", a)
			}
			resolved := tc.phase == "retry-cleanup"
			scratch := "verify"
			if resolved {
				scratch = "verify-more"
			}
			for _, prefix := range []string{"clone", scratch} {
				if _, err := c.CoreV1().PersistentVolumeClaims(p.Namespace).Get(t.Context(), resourceName(prefix, p.Name, id), metav1.GetOptions{}); err != nil {
					t.Fatalf("missing %s after stalled cleanup: %v", prefix, err)
				}
			}
			var r verificationRetry
			if err := json.Unmarshal([]byte(a[run.AnnotationVerificationRetry]), &r); err != nil {
				t.Fatal(err)
			}
			w, err := run.ParseCapacityWarning(a[run.AnnotationVerificationCapacityWarning])
			if err != nil || r.Resolved != resolved || (w.Verified == "16Mi") != resolved || (a[run.AnnotationLastVerificationCompletedAt] == backupCompletion) != resolved {
				t.Fatalf("wrong handoff state after timeout: resolved=%t warning=%+v err=%v", r.Resolved, w, err)
			}
			o.now = func() time.Time { return r.PrepareUntil.Add(time.Second) }
			if resolved {
				checkTimeout()
			}
			stall = false
			err = runCapturedWorkSet(t.Context(), o, "apps")
			if resolved {
				if err == nil || !strings.Contains(err.Error(), run.VerificationLargerTargetUsed) {
					t.Fatalf("lost capacity warning after cleanup: %v", err)
				}
				checkRetry(t, c, true)
				return
			}
			after := pvcForTest(t, c).Annotations
			if !errors.Is(err, context.DeadlineExceeded) || after[run.AnnotationVerificationRetry] != "" || after[run.AnnotationVerificationCapacityWarning] != a[run.AnnotationVerificationCapacityWarning] {
				t.Fatalf("expired preparation not safely retired: %v, %v", after, err)
			}
			if _, launched := createdJob(t, c, p.Namespace, resourceName("verify-retry", p.Name, id)); launched || jobCount(t, c, p.Namespace) != 0 {
				t.Fatal("launched another retry or left a Job after expiration")
			}
		})
	}
}

func TestFirstPassCleanupRecovery(t *testing.T) {
	t.Run("persist-pins", func(t *testing.T) {
		testFirstPassCleanup(t, "record", "transient")
	})
	t.Run("pod/transient", func(t *testing.T) {
		testFirstPassCleanup(t, "pod", "transient")
	})
	for _, target := range []string{"verify", "clone"} {
		for _, obstruction := range []string{"transient", "replacement"} {
			t.Run(target+"/"+obstruction, func(t *testing.T) {
				testFirstPassCleanup(t, target, obstruction)
			})
		}
	}
}

func testFirstPassCleanup(t *testing.T, target, obstruction string) {
	t.Helper()
	source := enabledPVC("apps", "data")
	if target == "clone" || target == "record" {
		// An interrupted clean verification cannot resolve an older warning.
		w := run.CapacityWarning{RunID: testRunID(t, "1111111111111111"), Initial: "8Mi", Bound: "8Mi", Retry: "16Mi", SnapshotID: strings.Repeat("a", 64)}
		raw, err := w.Encode()
		if err != nil {
			t.Fatal(err)
		}
		source.Annotations = map[string]string{run.AnnotationVerificationCapacityWarning: raw}
	}
	c, dynamic := fake.NewSimpleClientset(source), newDynamicClient()
	markSnapshotsReady(dynamic)
	markPVCsBound(c)
	installControlledWorkSetJobs(t, c, func(job *batchv1.Job) (bool, bool, string, error) {
		if job.Spec.Template.Spec.Containers[0].Args[0] == "backup" {
			return true, true, backupMessage(job, true), nil
		}
		return true, true, absentInspectionMessage(job), nil
	})
	c.PrependReactor("delete", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if strings.HasPrefix(a.(k8stesting.DeleteAction).GetName(), "backup-data-") {
			obj, err := c.Tracker().Get(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), source.Namespace, source.Name)
			if err != nil {
				return true, nil, err
			}
			annotations := obj.(*corev1.PersistentVolumeClaim).Annotations
			if annotations[run.AnnotationVerificationCleanup] == "" || annotations[run.AnnotationLastVerificationCompletedAt] != backupCompletion {
				return true, nil, errors.New("deleting worker before persisting cleanup pins and milestones")
			}
		}
		return false, nil, nil
	})
	interrupted := errors.New("temporary deletion failure")
	block := true
	if target == "record" {
		c.PrependReactor("patch", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
			var patch struct{ Metadata metav1.ObjectMeta }
			if err := json.Unmarshal(a.(k8stesting.PatchAction).GetPatch(), &patch); err != nil {
				return true, nil, err
			}
			if block && patch.Metadata.Annotations[run.AnnotationVerificationCleanup] != "" {
				return true, nil, interrupted
			}
			return false, nil, nil
		})
	}
	resource, prefix := "persistentvolumeclaims", target+"-data-"
	if target == "pod" {
		resource, prefix = "pods", "backup-data-"
	}
	c.PrependReactor("delete", resource, func(a k8stesting.Action) (bool, runtime.Object, error) {
		if !block || !strings.HasPrefix(a.(k8stesting.DeleteAction).GetName(), prefix) {
			return false, nil, nil
		}
		if obstruction == "stall" {
			return true, nil, nil
		}
		return true, nil, interrupted
	})
	invoke := func() error {
		t.Helper()
		o := testOrchestratorWithDynamic(c, dynamic)
		o.config.RecordBackupProblems = true
		o.config.VerificationInterval = 24 * time.Hour
		o.config.WorkerActiveDeadline = 100 * time.Millisecond
		o.pollInterval = time.Millisecond
		o.now = func() time.Time { at, _ := run.ParseMilestoneTime(backupCompletion); return at.Add(time.Minute) }
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := runCapturedWorkSet(ctx, o, "apps")
		if ctx.Err() != nil {
			t.Fatalf("caller deadline reached during cleanup: %v", err)
		}
		return err
	}
	want := interrupted
	if obstruction == "stall" {
		want = context.DeadlineExceeded
	}
	if err := invoke(); !errors.Is(err, want) {
		t.Fatalf("expected cleanup interruption, got %v", err)
	}
	p := pvcForTest(t, c)
	a := p.Annotations
	id := fullRunID(t, a[run.AnnotationLastBackupRun])
	assertProblems(t, p, id, run.ProblemCleanupFailed)
	if a[run.AnnotationLastBackupCompletedAt] != backupCompletion || a[run.AnnotationLastVerificationCompletedAt] != backupCompletion ||
		a[run.AnnotationLastPruneCompletedAt] != backupCompletion || a[run.AnnotationCurrentRun] != "" || a[run.AnnotationVerificationRetry] != "" ||
		a[run.AnnotationVerificationCapacityWarning] != source.Annotations[run.AnnotationVerificationCapacityWarning] || (a[run.AnnotationVerificationCleanup] == "") != (target == "record") {
		t.Fatalf("unexpected first-pass milestones or cleanup state: %v", a)
	}
	claims := c.CoreV1().PersistentVolumeClaims(p.Namespace)
	assertRemaining := func(finished bool) {
		t.Helper()
		check := func(name string, present bool, err error) {
			t.Helper()
			if (present && err != nil) || (!present && !apierrors.IsNotFound(err)) {
				t.Fatalf("expected %s present=%t: %v", name, present, err)
			}
		}
		jobName := resourceName("backup", p.Name, id)
		_, err := c.BatchV1().Jobs(p.Namespace).Get(t.Context(), jobName, metav1.GetOptions{})
		check("Job", !finished && target == "record", err)
		_, err = c.CoreV1().Pods(p.Namespace).Get(t.Context(), jobName+"-pod", metav1.GetOptions{})
		check("Pod", !finished && (target == "pod" || target == "record"), err)
		for _, prefix := range []string{"verify", "clone"} {
			_, err := claims.Get(t.Context(), resourceName(prefix, p.Name, id), metav1.GetOptions{})
			check(prefix, !finished && (prefix == "clone" || target != "clone"), err)
		}
		_, err = dynamic.Tracker().Get(testSnapshotGVR, p.Namespace, resourceName("snapshot", p.Name, id))
		check("snapshot", !finished, err)
	}
	assertRemaining(false)
	c.ClearActions()
	if obstruction == "stall" {
		if err := invoke(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("restarted cleanup did not wait for deletion: %v", err)
		}
		assertRemaining(false)
	}
	block = false
	if obstruction == "replacement" {
		claim, err := claims.Get(t.Context(), resourceName(target, p.Name, id), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		claim.UID = "replacement"
		if _, err = claims.Update(t.Context(), claim, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		a[run.AnnotationForceBackup] = "true"
		if _, err = claims.Update(t.Context(), p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err = invoke(); err == nil {
			t.Fatal("accepted a replacement during cleanup")
		}
		assertRemaining(false)
	} else {
		if err := invoke(); err != nil {
			t.Fatal(err)
		}
		assertRemaining(true)
		delete(a, run.AnnotationVerificationCleanup)
	}
	if after := pvcForTest(t, c).Annotations; !maps.Equal(a, after) {
		t.Fatalf("unexpected changes during cleanup replay: got %v, want %v", after, a)
	}
	for _, action := range c.Actions() {
		if action.GetVerb() == "create" || (obstruction == "replacement" && action.GetVerb() == "delete") {
			t.Fatalf("unexpected %s %s during cleanup replay", action.GetVerb(), action.GetResource().Resource)
		}
	}
}
