package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func capacityResult(id run.ID, success bool) string {
	result := backupWorkerResult(id, true, run.ComponentResult{Attempted: true, Succeeded: success}, run.ComponentResult{Attempted: success, Succeeded: success})
	if success {
		result.BackupSnapshotID = strings.Repeat("c", 64)
	} else {
		result.ErrorCode = run.RestoreTargetENOSPC
		result.Error = "bounded restore diagnostic"
	}
	raw, err := run.Encode(result)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func retryFixture(t *testing.T, retrySuccess bool) (*Orchestrator, *fake.Clientset) {
	t.Helper()
	p := enabledPVC("apps", "data")
	p.Annotations = map[string]string{run.AnnotationRestoreCapacity: "8Mi"}
	c := fake.NewSimpleClientset(p)
	dynamic := newDynamicClient()
	markSnapshotsReady(dynamic)
	markPVCsBound(c)
	o := testOrchestratorWithDynamic(c, dynamic)
	o.pollInterval = time.Millisecond
	o.config.VerificationInterval = 24 * time.Hour
	o.now = func() time.Time { at, _ := run.ParseMilestoneTime(backupCompletion); return at.Add(time.Minute) }
	installControlledWorkSetJobs(t, c, func(job *batchv1.Job) (bool, bool, string, error) {
		switch job.Spec.Template.Spec.Containers[0].Args[0] {
		case restic.InspectionCommand:
			return true, true, absentInspectionMessage(job), nil
		case "backup":
			return true, false, capacityResult(run.ID(job.Labels[run.LabelRunID]), false), nil
		case restic.VerifyRetryCommand:
			return true, retrySuccess, capacityResult(run.ID(job.Labels[run.LabelRunID]), retrySuccess), nil
		default:
			return false, false, "", fmt.Errorf("unexpected worker %s", job.Name)
		}
	})
	return o, c
}

func checkRetry(t *testing.T, c *fake.Clientset, success bool) {
	t.Helper()
	p := pvcForTest(t, c)
	a := p.Annotations
	w, err := run.ParseCapacityWarning(a[run.AnnotationVerificationCapacityWarning])
	if err != nil || w.Initial != "8Mi" || w.Bound != "8Mi" || w.Retry != "16Mi" || w.Configured != "8Mi" || (w.Verified == "16Mi") != success {
		t.Fatalf("warning %+v, %v, annotations %v", w, err, a)
	}
	if a[run.AnnotationLastBackupRun] != string(w.RunID) || a[run.AnnotationLastBackupCompletedAt] != backupCompletion || a[run.AnnotationVerificationRetry] != "" || a[run.AnnotationCurrentRun] != "" ||
		(a[run.AnnotationLastVerificationCompletedAt] == backupCompletion) != success || (a[run.AnnotationLastPruneCompletedAt] == backupCompletion) != success {
		t.Fatalf("milestones %v", a)
	}
	if (w.SnapshotID == strings.Repeat("c", 64)) != success {
		t.Fatalf("final snapshot %s", w.SnapshotID)
	}
	var backup, retry int
	sizes := map[string]string{}
	for _, a := range c.Actions() {
		if a.Matches("create", "persistentvolumeclaims") {
			claim := a.(k8stesting.CreateAction).GetObject().(*corev1.PersistentVolumeClaim)
			q := claim.Spec.Resources.Requests[corev1.ResourceStorage]
			sizes[claim.Name] = q.String()
		}
		if !a.Matches("create", "jobs") {
			continue
		}
		job := a.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
		container := job.Spec.Template.Spec.Containers[0]
		switch container.Args[0] {
		case "backup":
			backup++
		case restic.VerifyRetryCommand:
			retry++
			if job.Labels[run.LabelRunID] != string(w.RunID) || environmentValue(container.Env, "RESTIC_WORKER_SNAPSHOT") != strings.Repeat("b", 64) || environmentValue(container.Env, "RESTIC_WORKER_BACKUP_COMPLETED_AT") != backupCompletion || environmentValue(container.Env, "RESTIC_WORKER_INITIALIZE") != "" {
				t.Fatalf("wrong retry contract %+v", container)
			}
			for _, v := range job.Spec.Template.Spec.Volumes {
				if v.Name == kube.CloneVolumeName && (v.PersistentVolumeClaim.ClaimName != resourceName("clone", p.Name, w.RunID) || !v.PersistentVolumeClaim.ReadOnly) {
					t.Fatalf("wrong clone %+v", v)
				}
			}
		}
	}
	if backup != 1 || retry != 1 || jobCount(t, c, "apps") != 0 {
		t.Fatalf("backup=%d retry=%d jobs=%d", backup, retry, jobCount(t, c, "apps"))
	}
	for prefix, want := range map[string]string{"clone": "10Gi", "verify": "8Mi", "verify-more": "16Mi"} {
		name := resourceName(prefix, p.Name, w.RunID)
		if sizes[name] != want {
			t.Fatalf("sizes %v, want %s for %s", sizes, want, name)
		}
		if _, err := c.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("temporary PVC %s survived: %v", name, err)
		}
	}
}

func TestCapacityRetryLifecycle(t *testing.T) {
	for _, success := range []bool{true, false} {
		t.Run(fmt.Sprint(success), func(t *testing.T) {
			o, c := retryFixture(t, success)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err := runCapturedWorkSet(ctx, o, "apps")
			if err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("want capacity alert, got %v", err)
			}
			t.Log(err)
			checkRetry(t, c, success)
			before := pvcForTest(t, c).Annotations[run.AnnotationVerificationCapacityWarning]
			if err = runCapturedWorkSet(ctx, o, "apps"); err != nil {
				t.Fatal(err)
			}
			if pvcForTest(t, c).Annotations[run.AnnotationVerificationCapacityWarning] != before {
				t.Fatal("no-op cleared capacity warning")
			}
		})
	}
}

func TestCapacityRetryInterruptedProjection(t *testing.T) {
	for _, stage := range []string{"handoff", "pvc", "job", "result", "cleanup"} {
		t.Run(stage, func(t *testing.T) {
			o, c := retryFixture(t, true)
			o.config.MaxWorkers = 1
			if err := c.Tracker().Create(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), enabledPVC("apps", "other"), "apps"); err != nil {
				t.Fatal(err)
			}
			injected := errors.New("interrupted retry patch")
			other := errors.New("independent inspection dispatched")
			c.PrependReactor("create", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
				job := a.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
				if job.Labels[run.LabelSourcePVC] == "other" {
					return true, nil, other
				}
				return false, nil, nil
			})
			stopped := false
			c.PrependReactor("patch", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
				var obj struct {
					Metadata metav1.ObjectMeta `json:"metadata"`
				}
				if err := json.Unmarshal(action.(k8stesting.PatchAction).GetPatch(), &obj); err != nil {
					panic(err)
				}
				raw, found := obj.Metadata.Annotations[run.AnnotationVerificationRetry]
				if stopped || !found {
					return false, nil, nil
				}
				var r verificationRetry
				if raw != "" {
					if err := json.Unmarshal([]byte(raw), &r); err != nil {
						panic(err)
					}
				}
				if (stage == "handoff" && r.FirstJob != "") || (stage == "pvc" && r.Target.UID != "") || (stage == "job" && r.Job != "") || (stage == "result" && r.Resolved) || (stage == "cleanup" && raw == "") {
					stopped = true
					return true, nil, injected
				}
				return false, nil, nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := runCapturedWorkSet(ctx, o, "apps")
			p := pvcForTest(t, c)
			var r verificationRetry
			if stage == "handoff" {
				if p.Annotations[run.AnnotationVerificationRetry] != "" || p.Annotations[run.AnnotationCurrentRun] == "" {
					t.Fatalf("unexpected handoff after failed patch: %v", p.Annotations)
				}
			} else if json.Unmarshal([]byte(p.Annotations[run.AnnotationVerificationRetry]), &r) != nil || r.Resolved != (stage == "cleanup") {
				t.Fatalf("unexpected retry state: %v", p.Annotations)
			}
			if !errors.Is(err, injected) || ctx.Err() != nil {
				t.Fatalf("expected interrupted patch at %s without stalling: %v", stage, err)
			}
			if errors.Is(err, other) {
				t.Fatal("independent inspection took the slot of an unresolved retry")
			}
			if stage == "result" && jobCount(t, c, "apps") != 1 {
				t.Fatal("lost valid retry worker after projection failure")
			}
			o.config.DefaultKeepWeekly = 9
			o.config.PruneInterval = 100 * time.Hour
			o.config.VerificationInterval = 0
			if err = runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, other) || !strings.Contains(err.Error(), run.VerificationLargerTargetUsed) {
				t.Fatalf("expected capacity warning and slot reuse after recovery: %v", err)
			}
			checkRetry(t, c, true)
		})
	}
}

func TestWarningScheduleAndResolution(t *testing.T) {
	o, c := retryFixture(t, true)
	ctx := context.Background()
	if err := runCapturedWorkSet(ctx, o, "apps"); err == nil {
		t.Fatal("expected warning")
	}
	p := pvcForTest(t, c)
	raw := p.Annotations[run.AnnotationVerificationCapacityWarning]
	w, err := run.ParseCapacityWarning(raw)
	if err != nil {
		t.Fatal(err)
	}
	// Failing both attempts at a newly requested size must stay due even
	// with a recent successful timestamp inherited from a different size.
	failed, unresolved := p.DeepCopy(), w
	unresolved.Verified = ""
	failed.Annotations[run.AnnotationVerificationCapacityWarning], err = unresolved.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if state, err := o.parseBackupState(failed); err != nil || !state.verificationDue {
		t.Fatalf("unresolved shortfall deferred despite failed retry: %v", err)
	}
	for _, tc := range []struct {
		configured                         string
		automatic, healthy, disabled, want bool
	}{
		{"", false, false, false, true}, {"8192Ki", false, false, false, false}, {"16Mi", false, false, false, true},
		{"16Mi", false, true, false, false}, {"16Mi", false, false, true, false}, {"16Mi", true, false, false, true},
	} {
		pv := p.DeepCopy()
		x := w
		if tc.automatic {
			x.Configured = ""
		}
		pv.Annotations[run.AnnotationVerificationCapacityWarning], err = x.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if tc.healthy {
			delete(pv.Annotations, run.AnnotationVerificationCapacityWarning)
		}
		if tc.configured != "" {
			pv.Annotations[run.AnnotationRestoreCapacity] = tc.configured
		} else {
			delete(pv.Annotations, run.AnnotationRestoreCapacity)
		}
		o.config.VerificationInterval = 24 * time.Hour
		if tc.disabled {
			o.config.VerificationInterval = 0
		}
		state, e := o.parseBackupState(pv)
		if e != nil || state.verificationDue != tc.want {
			t.Errorf("case %+v: due=%t err=%v", tc, state.verificationDue, e)
		}
	}
	o.config.VerificationInterval = 24 * time.Hour
	// A later unverified backup may clear other failures but not the warning.
	var verified []string
	installControlledWorkSetJobs(t, c, func(job *batchv1.Job) (bool, bool, string, error) {
		if job.Spec.Template.Spec.Containers[0].Args[0] == restic.InspectionCommand {
			request, _ := inspectionRequestFromJob(job)
			r := inspectionResult(repository.InspectionRepositoryReadable, restoreLookup(w.SnapshotID), nil)
			r.RunID = request.RunID
			r.NewestComplete.Snapshot.RunID = w.RunID
			msg, err := repository.EncodeInspectionResult(r)
			return true, true, string(msg), err
		}
		verified = append(verified, environmentValue(job.Spec.Template.Spec.Containers[0].Env, "RESTIC_WORKER_VERIFY"))
		if len(verified) == 2 {
			// The Job froze 16Mi. An operator now asks for 17Mi.
			claims := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
			obj, err := c.Tracker().Get(claims, "apps", "data")
			if err != nil {
				return false, false, "", err
			}
			changed := obj.(*corev1.PersistentVolumeClaim).DeepCopy()
			changed.Annotations[run.AnnotationRestoreCapacity] = "17Mi"
			if err := c.Tracker().Update(claims, changed, "apps"); err != nil {
				return false, false, "", err
			}
		}
		return true, true, backupMessage(job, true), nil
	})
	for _, quantity := range []string{"8Mi", "16Mi"} {
		p = pvcForTest(t, c)
		p.Annotations[run.AnnotationRestoreCapacity] = quantity
		p.Annotations[run.AnnotationForceBackup] = "true"
		if _, err = c.CoreV1().PersistentVolumeClaims("apps").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err = runCapturedWorkSet(ctx, o, "apps"); err != nil {
			t.Fatal(err)
		}
		got := pvcForTest(t, c).Annotations
		if quantity == "8Mi" && got[run.AnnotationVerificationCapacityWarning] != raw {
			t.Fatal("warning changed without verification")
		}
		if quantity == "16Mi" && (got[run.AnnotationVerificationCapacityWarning] != raw || got[run.AnnotationRestoreCapacity] != "17Mi") {
			t.Fatalf("stale verification cleared the warning or reset the override: %v", got)
		}
	}
	if err := runCapturedWorkSet(ctx, o, "apps"); err != nil || len(verified) != 2 {
		t.Fatalf("setting edit started an unscheduled backup: %v, %v", err, verified)
	}
	next := o.now().Add(o.config.BackupInterval)
	o.now = func() time.Time { return next }
	if err := runCapturedWorkSet(ctx, o, "apps"); err != nil {
		t.Fatal(err)
	}
	got := pvcForTest(t, c).Annotations
	if _, marked := got[run.AnnotationVerificationCapacityWarning]; marked || got[run.AnnotationRestoreCapacity] != "17Mi" {
		t.Fatalf("scheduled first-pass verification failed to resolve the warning: %v", got)
	}
	if strings.Join(verified, ",") != "false,true,true" {
		t.Fatalf("wrong due decisions %v", verified)
	}
}

func TestRestoreCapacityBeforeConsentAndPartialWrite(t *testing.T) {
	ctx := context.Background()
	p := enabledPVC("apps", "data")
	p.Annotations = map[string]string{run.AnnotationRestoreCapacity: "11Gi", run.AnnotationRestoreAllowNonEmpty: "true"}
	c := fake.NewSimpleClientset(p)
	o := restoreOrchestrator(c)
	o.pollInterval = time.Millisecond
	var issued int
	installControlledWorkSetJobs(t, c, func(job *batchv1.Job) (bool, bool, string, error) {
		if job.Spec.Template.Spec.Containers[0].Args[0] == restic.InspectionCommand {
			request, _ := inspectionRequestFromJob(job)
			r := restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{})
			r.RunID = request.RunID
			msg, err := repository.EncodeInspectionResult(r)
			return true, true, string(msg), err
		}
		issued++
		r := restoreResult(run.ID(job.Labels[run.LabelRunID]), issued > 1)
		if issued == 1 {
			r.ErrorCode = run.RestoreTargetENOSPC
			r.Error = "restore stopped"
		}
		msg, err := run.Encode(r)
		return true, issued > 1, string(msg), err
	})
	if err := runCapturedWorkSet(ctx, o, "apps"); err == nil || !strings.Contains(err.Error(), run.RestoreTargetUndersized) {
		t.Fatalf("incorrect preflight refusal %v", err)
	}
	p = pvcForTest(t, c)
	if issued != 0 || p.Annotations[run.AnnotationRestoreCapacityProblem] != run.RestoreTargetUndersized || p.Annotations[run.AnnotationRestoreAllowNonEmpty] != "true" {
		t.Fatalf("lost consent: %v", p.Annotations)
	}
	p.Annotations[run.AnnotationRestoreCapacity] = "10Gi"
	if _, err := c.CoreV1().PersistentVolumeClaims("apps").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := runCapturedWorkSet(ctx, o, "apps"); err == nil {
		t.Fatal("expected failed restore")
	}
	p = pvcForTest(t, c)
	if issued != 1 || p.Annotations[run.AnnotationRestoreCapacityProblem] != run.RestoreTargetENOSPC || p.Annotations[run.AnnotationRestoreAllowNonEmpty] != "" || p.Annotations[run.AnnotationLastRestoreCompletedAt] != "" {
		t.Fatalf("partial restore: issued=%d %v", issued, p.Annotations)
	}
	// Explicit reauthorization and another restore-only invocation are separate.
	p.Annotations[run.AnnotationRestoreAllowNonEmpty] = "true"
	if _, err := c.CoreV1().PersistentVolumeClaims("apps").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := runCapturedWorkSet(ctx, o, "apps"); err != nil {
		t.Fatal(err)
	}
	p = pvcForTest(t, c)
	if issued != 2 || p.Annotations[run.AnnotationRestoreCapacityProblem] != "" || p.Annotations[run.AnnotationLastRestoreCompletedAt] == "" {
		t.Fatalf("failed recovery %v", p.Annotations)
	}
}

func TestRetryProvisioningRefusal(t *testing.T) {
	o, c := retryFixture(t, true)
	o.config.RecordBackupProblems = true
	c.PrependReactor("create", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
		claim := a.(k8stesting.CreateAction).GetObject().(*corev1.PersistentVolumeClaim)
		if strings.HasPrefix(claim.Name, "verify-more-") {
			return true, nil, apierrors.NewForbidden(corev1.Resource("persistentvolumeclaims"), claim.Name, errors.New("quota"))
		}
		return false, nil, nil
	})
	if err := runCapturedWorkSet(context.Background(), o, "apps"); err == nil || !strings.Contains(err.Error(), "quota") {
		t.Fatalf("expected quota failure, got %v", err)
	}
	p := pvcForTest(t, c)
	id := run.ID(p.Annotations[run.AnnotationLastBackupRun])
	assertProblems(t, p, id, run.ProblemVerificationVolumeFailed)
	if _, created := createdJob(t, c, "apps", resourceName("verify-retry", "data", id)); created || p.Annotations[run.AnnotationVerificationRetry] != "" || p.Annotations[run.AnnotationVerificationCapacityWarning] == "" {
		t.Fatal("retry launched or lost warning after provisioning failure")
	}
}
