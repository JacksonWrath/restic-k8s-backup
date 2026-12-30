package orchestrator

import (
	"context"
	"encoding/json"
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

// Interrupt the first exact wait, after creation and the Job UID patch but
// before the retry worker has produced any termination evidence.
func interruptedLiveRetry(t *testing.T, ctx context.Context) (*Orchestrator, *fake.Clientset, *batchv1.Job, *corev1.Pod) {
	t.Helper()
	o, c := retryFixture(t, true)
	installControlledWorkSetJobs(t, c, func(job *batchv1.Job) (bool, bool, string, error) {
		switch job.Spec.Template.Spec.Containers[0].Args[0] {
		case restic.InspectionCommand:
			return true, true, absentInspectionMessage(job), nil
		case "backup":
			return true, false, capacityResult(run.ID(job.Labels[run.LabelRunID]), false), nil
		case restic.VerifyRetryCommand:
			return false, false, "", nil
		default:
			return false, false, "", errors.New("unexpected worker")
		}
	})
	interrupted := errors.New("interrupted while observing retry")
	stopped := false
	c.PrependReactor("get", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		name := a.(k8stesting.GetAction).GetName()
		if !stopped && strings.HasPrefix(name, "verify-retry-") {
			// A lookup before dispatch must still see the absent Job.
			if _, err := c.Tracker().Get(a.GetResource(), a.GetNamespace(), name); err != nil {
				return true, nil, err
			}
			stopped = true
			return true, nil, interrupted
		}
		return false, nil, nil
	})
	if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, interrupted) {
		t.Fatalf("expected interrupted wait, got %v", err)
	}
	p := pvcForTest(t, c)
	var r verificationRetry
	if err := json.Unmarshal([]byte(p.Annotations[run.AnnotationVerificationRetry]), &r); err != nil {
		t.Fatal(err)
	}
	name := resourceName("verify-retry", p.Name, r.RunID)
	job, err := c.BatchV1().Jobs(p.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod, err := c.CoreV1().Pods(p.Namespace).Get(ctx, name+"-pod", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if r.Job == "" || r.Job != job.UID || r.Resolved || job.Status.Active != 1 || pod.Status.Phase != corev1.PodRunning ||
		p.Annotations[run.AnnotationVerificationCapacityWarning] == "" || p.Annotations[run.AnnotationLastVerificationCompletedAt] != "" {
		t.Fatalf("expected an unresolved pinned live retry, got %v", p.Annotations)
	}
	return o, c, job, pod
}

func TestVerificationRetryReattachesLivePinnedJob(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, c, job, pod := interruptedLiveRetry(t, ctx)
	// Require the resumed wait to observe the active Job before it finishes.
	polls := 0
	c.PrependReactor("get", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.GetAction).GetName() == job.Name {
			polls++
			if polls == 2 {
				markWorkerTerminal(t, c, job, pod, capacityResult(run.ID(job.Labels[run.LabelRunID]), true), true)
			}
		}
		return false, nil, nil
	})
	if err := runCapturedWorkSet(ctx, o, "apps"); err == nil || !strings.Contains(err.Error(), run.VerificationLargerTargetUsed) {
		t.Fatalf("expected a larger-target warning on reattachment, got %v", err)
	}
	checkRetry(t, c, true)
}

func TestVerificationRetryLostPinnedJobAndPod(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, c, job, pod := interruptedLiveRetry(t, ctx)
	o.config.RecordBackupProblems = true
	warning := pvcForTest(t, c).Annotations[run.AnnotationVerificationCapacityWarning]
	if err := c.Tracker().Delete(batchv1.SchemeGroupVersion.WithResource("jobs"), job.Namespace, job.Name); err != nil {
		t.Fatal(err)
	}
	if err := c.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), pod.Namespace, pod.Name); err != nil {
		t.Fatal(err)
	}
	if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, kube.ErrPinnedWorkerGone) {
		t.Fatalf("expected missing pinned worker, got %v", err)
	}
	// A later wake must not reopen the retry or infer success from the backup.
	if err := runCapturedWorkSet(ctx, o, "apps"); err != nil {
		t.Fatal(err)
	}
	checkRetry(t, c, false)
	p := pvcForTest(t, c)
	assertProblems(t, p, run.ID(job.Labels[run.LabelRunID]), run.ProblemWorkerResultFailed)
	if p.Annotations[run.AnnotationVerificationCapacityWarning] != warning {
		t.Fatal("lost original capacity evidence")
	}
}

func TestRetryProtectsReferenceFromStaleProjection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, c, job, _ := interruptedLiveRetry(t, ctx)
	p := pvcForTest(t, c)
	id := run.ID(job.Labels[run.LabelRunID])
	// An inspection started against current-run before the handoff might
	// report exactly the same snapshot time. It cannot own cleanup now.
	stale := p.DeepCopy()
	delete(stale.Annotations, run.AnnotationVerificationRetry)
	stale.Annotations[run.AnnotationCurrentRun] = string(id)
	if err := o.recordBackupMilestones(ctx, stale, id, backupCompletion, nil); err == nil {
		t.Fatal("stale projection authorized cleanup of the live retry")
	}
	if pvcForTest(t, c).Annotations[run.AnnotationVerificationRetry] != p.Annotations[run.AnnotationVerificationRetry] {
		t.Fatal("stale projection altered handoff")
	}
}

func TestRetryRechecksReferenceAfterProvisioning(t *testing.T) {
	o, c := retryFixture(t, true)
	claims := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
	var replaced string
	c.PrependReactor("create", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
		pvc := a.(k8stesting.CreateAction).GetObject().(*corev1.PersistentVolumeClaim)
		if !strings.HasPrefix(pvc.Name, "verify-more-") {
			return false, nil, nil
		}
		replaced = resourceName("clone", "data", run.ID(pvc.Labels[run.LabelRunID]))
		obj, err := c.Tracker().Get(claims, pvc.Namespace, replaced)
		if err != nil {
			return true, nil, err
		}
		clone := obj.(*corev1.PersistentVolumeClaim).DeepCopy()
		clone.UID = "replacement"
		if err = c.Tracker().Update(claims, clone, clone.Namespace); err != nil {
			return true, nil, err
		}
		return false, nil, nil
	})
	if err := runCapturedWorkSet(context.Background(), o, "apps"); err == nil || !strings.Contains(err.Error(), "pin") {
		t.Fatalf("expected changed reference, got %v", err)
	}
	p := pvcForTest(t, c)
	id := run.ID(p.Annotations[run.AnnotationLastBackupRun])
	if _, created := createdJob(t, c, "apps", resourceName("verify-retry", "data", id)); created || p.Annotations[run.AnnotationVerificationRetry] == "" {
		t.Fatal("retry dispatched or evidence lost despite clone replacement")
	}
	if _, err := c.Tracker().Get(claims, p.Namespace, replaced); err != nil {
		t.Fatalf("replacement PVC not preserved: %v", err)
	}
}

func TestRestoreIdentityGuards(t *testing.T) {
	for _, change := range []string{"target", "snapshot", "unchanged"} {
		t.Run(change, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{run.AnnotationRestoreCapacityProblem: run.RestoreTargetENOSPC, run.AnnotationRestoreSnapshot: restoreSnapshotNewest}
			id := testRunID(t, "0123456789abcdef")
			result := restoreResult(id, true)
			if change == "snapshot" {
				result.RestoreSnapshotID = restoreSnapshotExact
			}
			msg, err := run.Encode(result)
			if err != nil {
				t.Fatal(err)
			}
			job, pod := workerFixture(t, resourceName("restore", "data", id), "data", run.OperationRestore, true, string(msg))
			job.Spec.Template.Annotations = map[string]string{kube.RestoreTargetUIDAnnotation: string(pvc.UID)}
			job.Status = batchv1.JobStatus{Succeeded: 1}
			pod.Status.Phase = corev1.PodSucceeded
			if change == "target" {
				pvc.UID = "another-target"
			}
			c := fake.NewSimpleClientset(pvc, job, pod)
			err = runCapturedWorkSet(context.Background(), restoreOrchestrator(c), "apps")
			a := pvcForTest(t, c).Annotations
			if change == "unchanged" {
				if err != nil || a[run.AnnotationRestoreCapacityProblem] != "" || a[run.AnnotationLastRestoreSnapshot] != restoreSnapshotNewest {
					t.Fatalf("unchanged recovery failed: %v, %v", err, a)
				}
				return
			}
			if err == nil || jobCount(t, c, "apps") != 1 || a[run.AnnotationRestoreCapacityProblem] != run.RestoreTargetENOSPC || a[run.AnnotationLastRestoreSnapshot] != "" {
				t.Fatalf("accepted mismatched %s: %v, %v", change, err, a)
			}
		})
	}
}

func TestRestoreRefusesLateMountWithoutRefundingConsent(t *testing.T) {
	p := enabledPVC("apps", "data")
	p.Annotations = map[string]string{run.AnnotationRestoreAllowNonEmpty: "true"}
	c := fake.NewSimpleClientset(p)
	o := restoreOrchestrator(c)
	c.PrependReactor("patch", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
		pod := mountingPod(p.Namespace, "late-mount", p.Name)
		pod.Status.Phase = corev1.PodRunning
		if err := c.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, p.Namespace); err != nil {
			return true, nil, err
		}
		return false, nil, nil
	})
	inspection := restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{})
	ref, err := repositoryRef(o.config.ClusterName, p.Namespace, p.Name)
	if err != nil {
		t.Fatal(err)
	}
	auth, err := o.authorizeRestoreWorker(context.Background(), p, ref, "", inspection)
	if err == nil || auth.Name != "" || pvcForTest(t, c).Annotations[run.AnnotationRestoreAllowNonEmpty] != "" {
		t.Fatalf("authorization after late mount: %v, %v", auth, err)
	}
}

func TestRetryDeadlineSurvivesInterruption(t *testing.T) {
	o, c := retryFixture(t, true)
	o.config.RecordBackupProblems = true
	ctx := context.Background()
	interrupted := errors.New("interrupted scratch creation")
	creates := 0
	c.PrependReactor("create", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
		pvc := a.(k8stesting.CreateAction).GetObject().(*corev1.PersistentVolumeClaim)
		if strings.HasPrefix(pvc.Name, "verify-more-") {
			creates++
			return true, nil, interrupted
		}
		return false, nil, nil
	})
	if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, interrupted) {
		t.Fatal(err)
	}
	p := pvcForTest(t, c)
	id := run.ID(p.Annotations[run.AnnotationLastBackupRun])
	if p.Annotations[run.AnnotationVerificationRetry] == "" {
		t.Fatal("lost handoff on ambiguous create")
	}
	expired := o.now().Add(o.config.WorkerActiveDeadline + time.Second)
	o.now = func() time.Time { return expired }
	if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected original preparation deadline, got %v", err)
	}
	p = pvcForTest(t, c)
	assertProblems(t, p, id, run.ProblemVerificationVolumeFailed)
	if _, dispatched := createdJob(t, c, "apps", resourceName("verify-retry", p.Name, id)); dispatched ||
		creates != 1 || p.Annotations[run.AnnotationVerificationRetry] != "" || p.Annotations[run.AnnotationVerificationCapacityWarning] == "" {
		t.Fatalf("expired preparation retried or lost evidence: %v", p.Annotations)
	}
}

func TestRetryMaintenanceFailurePreservesVerifiedMilestone(t *testing.T) {
	o, c := retryFixture(t, true)
	o.config.RecordBackupProblems = true
	installControlledWorkSetJobs(t, c, func(job *batchv1.Job) (bool, bool, string, error) {
		id := run.ID(job.Labels[run.LabelRunID])
		switch job.Spec.Template.Spec.Containers[0].Args[0] {
		case restic.InspectionCommand:
			return true, true, absentInspectionMessage(job), nil
		case "backup":
			return true, false, capacityResult(id, false), nil
		case restic.VerifyRetryCommand:
			result := backupWorkerResult(id, true, run.ComponentResult{Attempted: true, Succeeded: true}, run.ComponentResult{})
			result.BackupSnapshotID = strings.Repeat("c", 64)
			result.Retention.Succeeded = false
			result.Error = "retention failed"
			message, err := run.Encode(result)
			return true, false, string(message), err
		}
		return false, false, "", errors.New("unexpected worker")
	})
	if err := runCapturedWorkSet(context.Background(), o, "apps"); err == nil || !strings.Contains(err.Error(), run.VerificationLargerTargetUsed) {
		t.Fatalf("missing parent warning: %v", err)
	}
	p := pvcForTest(t, c)
	w, err := run.ParseCapacityWarning(p.Annotations[run.AnnotationVerificationCapacityWarning])
	if err != nil || w.Verified != "16Mi" || w.SnapshotID != strings.Repeat("c", 64) ||
		p.Annotations[run.AnnotationLastVerificationCompletedAt] != backupCompletion || p.Annotations[run.AnnotationLastPruneCompletedAt] != "" {
		t.Fatalf("wrong component milestones: %v, %v", p.Annotations, err)
	}
	assertProblems(t, p, w.RunID, run.ProblemRetentionFailed)
}
