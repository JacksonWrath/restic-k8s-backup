package orchestrator

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func assertProblems(t *testing.T, pvc *corev1.PersistentVolumeClaim, blocked run.ID, reasons ...run.ProblemReason) {
	t.Helper()
	got, present := pvc.Annotations[run.AnnotationBackupProblems]
	want, err := (run.BackupProblems{Reasons: reasons, BlockedRun: string(blocked)}).Encode()
	if err != nil || present != (len(reasons) > 0) || got != want {
		t.Fatalf("marker=%q, want %q, err=%v", got, want, err)
	}
}

func TestBackupWorkerProblems(t *testing.T) {
	success := run.ComponentResult{Attempted: true, Succeeded: true}
	failure := run.ComponentResult{Attempted: true}
	skipped := run.ComponentResult{}
	id := testRunID(t, "0123456789abcdef")
	complete := backupWorkerResult(id, true, success, success)
	retained := backupWorkerResult(id, true, success, skipped)
	noRetention := retained
	noRetention.Retention = skipped
	retentionFailed := retained
	retentionFailed.Retention = failure
	withError := complete
	withError.Error = "worker error"
	for _, tc := range []struct {
		name         string
		result       run.Result
		jobSucceeded bool
		reason       run.ProblemReason
	}{
		{"complete", complete, true, ""},
		{"failed job despite complete result", complete, false, run.ProblemWorkerFailed},
		{"error on successful job", withError, true, run.ProblemWorkerResultFailed},
		{"no attempt", run.Result{}, false, run.ProblemWorkerFailed},
		{"missing backup", run.Result{}, true, run.ProblemWorkerResultFailed},
		{"repository setup", run.Result{RepositorySetupFailed: true}, false, run.ProblemRepositorySetupFailed},
		{"backup", backupWorkerResult(id, false, skipped, skipped), false, run.ProblemBackupFailed},
		{"verification skips maintenance", backupWorkerResult(id, true, failure, skipped), false, run.ProblemVerificationFailed},
		{"retention skips prune", retentionFailed, false, run.ProblemRetentionFailed},
		{"prune", backupWorkerResult(id, true, success, failure), false, run.ProblemPruneFailed},
		{"missing retention", noRetention, true, run.ProblemWorkerResultFailed},
		{"missing verification", backupWorkerResult(id, true, skipped, success), true, run.ProblemWorkerResultFailed},
		{"missing prune", retained, true, run.ProblemWorkerResultFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job, _ := terminalBackupFixture(t, "backup", id, "", true, true)
			got := backupWorkerProblems(kube.ManagedWorker{Job: job, Succeeded: tc.jobSucceeded}, tc.result)
			var want []run.ProblemReason
			if tc.reason != "" {
				want = []run.ProblemReason{tc.reason}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

func TestProblemsSurviveNoopAndPartialSuccessUntilCleanBackup(t *testing.T) {
	ctx := context.Background()
	pvc := enabledPVC("apps", "data")
	pvc.UID = "source"
	client := fake.NewSimpleClientset(pvc)
	dynamic := newDynamicClient()
	o := testOrchestratorWithDynamic(client, dynamic)
	o.config.RecordBackupProblems = true
	o.now = func() time.Time { return time.Date(2026, 8, 4, 13, 15, 0, 0, time.UTC) }
	success := run.ComponentResult{Attempted: true, Succeeded: true}
	failure := run.ComponentResult{Attempted: true}
	for i, tail := range []string{"0123456789abcdef", "1111111111111111", "2222222222222222"} {
		id := testRunID(t, tail)
		source := pvcForTest(t, client)
		if source.Annotations == nil {
			source.Annotations = map[string]string{}
		}
		source.Annotations[run.AnnotationCurrentRun] = string(id)
		if _, err := client.CoreV1().PersistentVolumeClaims("apps").Update(ctx, source, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		result := backupWorkerResult(id, true, success, success)
		switch i {
		case 0:
			result = backupWorkerResult(id, true, failure, run.ComponentResult{})
		case 1:
			result = backupWorkerResult(id, true, success, run.ComponentResult{})
			result.Retention = failure
		}
		data, err := run.Encode(result)
		if err != nil {
			t.Fatal(err)
		}
		name := resourceName("backup", "data", id)
		job, pod := terminalBackupFixture(t, name, id, string(data), true, true)
		if i == 2 {
			job.Status.Failed, job.Status.Succeeded = 0, 1
			pod.Status.Phase = corev1.PodSucceeded
		}
		if _, err := client.BatchV1().Jobs("apps").Create(ctx, job, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := client.CoreV1().Pods("apps").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		seedBackupArtifacts(t, client, dynamic, source, id, true)
		client.ClearActions()
		// The reattached worker requested verification even though it is now disabled.
		if err := runCapturedWorkSet(ctx, o, "apps"); (err != nil) != (i < 2) {
			t.Fatalf("pass %d: %v", i, err)
		}
		fresh := pvcForTest(t, client)
		if fresh.Annotations[run.AnnotationLastBackupRun] != string(id) || jobCount(t, client, "apps") != 0 {
			t.Fatal("backup milestone or cleanup missing")
		}
		assertBackupArtifactsGone(t, client, dynamic, id)
		var patches []string
		lastDelete, lastPatch := 0, 0
		for k, a := range client.Actions() {
			if a.GetVerb() == "delete" {
				lastDelete = k
			}
			if a.Matches("patch", "persistentvolumeclaims") {
				patches = append(patches, string(a.(k8stesting.PatchAction).GetPatch()))
				lastPatch = k
			}
		}
		if i < 2 && (len(patches) != 1 || lastPatch >= lastDelete || !strings.Contains(patches[0], run.AnnotationBackupProblems) || !strings.Contains(patches[0], run.AnnotationLastBackupRun)) {
			t.Fatalf("failed result not projected atomically: %v", patches)
		}
		switch i {
		case 0:
			assertProblems(t, fresh, id, run.ProblemVerificationFailed)
			o.config.RecordBackupProblems = false
			if err := runCapturedWorkSet(ctx, o, "apps"); err != nil {
				t.Fatal(err)
			}
			assertProblems(t, pvcForTest(t, client), id, run.ProblemVerificationFailed)
		case 1:
			assertProblems(t, fresh, id, run.ProblemVerificationFailed, run.ProblemRetentionFailed)
		case 2:
			assertProblems(t, fresh, "")
			if len(patches) != 2 || lastPatch <= lastDelete || strings.Contains(patches[0], run.AnnotationBackupProblems) || !strings.Contains(patches[1], run.AnnotationBackupProblems) {
				t.Fatalf("clear did not follow cleanup: %v", patches)
			}
		}
	}
}

func TestProblemsBeforeWorker(t *testing.T) {
	ctx := context.Background()
	for _, enabled := range []bool{false, true} {
		pvc := enabledPVC("apps", "data")
		pvc.Annotations = map[string]string{run.AnnotationRetentionKeepDaily: "invalid"}
		c := fake.NewSimpleClientset(pvc)
		o := testOrchestrator(c)
		o.config.RecordBackupProblems = enabled
		for i := 0; i < 2; i++ {
			if err := runCapturedWorkSet(ctx, o, "apps"); err == nil {
				t.Fatal("accepted invalid retention")
			}
		}
		patches := 0
		for _, a := range c.Actions() {
			if a.Matches("patch", "persistentvolumeclaims") {
				patches++
			}
		}
		if enabled {
			assertProblems(t, pvcForTest(t, c), "", run.ProblemPVCValidationFailed)
			if patches != 1 {
				t.Fatalf("duplicate writes: %d", patches)
			}
		} else if patches != 0 {
			t.Fatal("wrote marker without opt-in")
		}
	}
	id := testRunID(t, "0123456789abcdef")
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationLastBackupRun: string(id), run.AnnotationLastBackupCompletedAt: oldCompletion}
	c := fake.NewSimpleClientset(pvc)
	o := testOrchestrator(c)
	o.config.RecordBackupProblems = true
	state, err := o.parseBackupState(pvc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.prepareDueBackup(ctx, pvcWork{pvc: pvc}, pvc, state, inspectionResult(repository.InspectionRepositoryAbsent, repository.InspectionLookup{}, nil)); err == nil {
		t.Fatal("accepted missing repository")
	}
	assertProblems(t, pvcForTest(t, c), id, run.ProblemBaselineCheckFailed)
}

func TestClearProblemsPreconditions(t *testing.T) {
	ctx := context.Background()
	id := testRunID(t, "0123456789abcdef")
	result := backupWorkerResult(id, true, run.ComponentResult{}, run.ComponentResult{})
	for _, tc := range []struct {
		name                string
		change              func(*corev1.PersistentVolumeClaim)
		conflict, wantError bool
	}{
		{"changed marker", func(p *corev1.PersistentVolumeClaim) {
			p.Annotations[run.AnnotationBackupProblems] = `{"reasons":["prune_failed"]}`
		}, true, true},
		{"recreated", func(p *corev1.PersistentVolumeClaim) { p.UID = "other" }, true, true},
		{"new current run", func(p *corev1.PersistentVolumeClaim) { p.Annotations[run.AnnotationCurrentRun] = string(id) }, false, true},
		{"different timestamp", func(p *corev1.PersistentVolumeClaim) {
			p.Annotations[run.AnnotationLastBackupCompletedAt] = oldCompletion
		}, false, true},
		{"different run", func(p *corev1.PersistentVolumeClaim) { p.Annotations[run.AnnotationLastBackupRun] = "another" }, false, true},
		{"already cleared", func(p *corev1.PersistentVolumeClaim) { delete(p.Annotations, run.AnnotationBackupProblems) }, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			pvc.UID = "source"
			pvc.Annotations = map[string]string{run.AnnotationLastBackupRun: string(id), run.AnnotationLastBackupCompletedAt: result.BackupCompletedAt, run.AnnotationBackupProblems: `{"reasons":["backup_failed"]}`}
			changed := pvc.DeepCopy()
			tc.change(changed)
			client := fake.NewSimpleClientset(changed)
			if tc.conflict {
				client = fake.NewSimpleClientset(pvc)
				resource := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
				client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
					if err := client.Tracker().Update(resource, changed, "apps"); err != nil {
						t.Fatal(err)
					}
					return true, nil, apierrors.NewConflict(resource.GroupResource(), "data", errors.New("changed"))
				})
			}
			o := testOrchestrator(client)
			if err := o.clearProblems(ctx, pvc, result); (err != nil) != tc.wantError {
				t.Fatalf("clear: %v", err)
			}
			if pvcForTest(t, client).Annotations[run.AnnotationBackupProblems] != changed.Annotations[run.AnnotationBackupProblems] {
				t.Fatal("changed marker was erased")
			}
		})
	}
}

func TestFailedMarkerWritePreservesWorkerWithoutMilestone(t *testing.T) {
	ctx := context.Background()
	id := testRunID(t, "0123456789abcdef")
	result := backupWorkerResult(id, false, run.ComponentResult{}, run.ComponentResult{})
	data, err := run.Encode(result)
	if err != nil {
		t.Fatal(err)
	}
	job, pod := workerFixture(t, resourceName("backup", "data", id), "data", run.OperationBackup, true, string(data))
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(id)}
	c := fake.NewSimpleClientset(pvc, job, pod)
	d := newDynamicClient()
	seedBackupArtifacts(t, c, d, pvc, id, false)
	o := testOrchestratorWithDynamic(c, d)
	o.config.RecordBackupProblems = true
	failure := errors.New("marker write rejected")
	c.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, failure })
	if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, failure) {
		t.Fatalf("got %v", err)
	}
	for _, a := range append(c.Actions(), d.Actions()...) {
		if a.GetVerb() == "delete" || a.Matches("create", "jobs") {
			t.Fatal("deleted evidence or attempted repository fallback")
		}
	}
}

func TestReplayAndRestoreCannotClearProblems(t *testing.T) {
	ctx := context.Background()
	id := testRunID(t, "0123456789abcdef")
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationLastBackupRun: string(id), run.AnnotationLastBackupCompletedAt: backupCompletion}
	c := fake.NewSimpleClientset(pvc)
	o := testOrchestrator(c)
	o.config.RecordBackupProblems = true
	if err := o.recordProblems(ctx, pvc, id, run.ProblemCleanupFailed); err != nil {
		t.Fatal(err)
	}
	fresh := pvcForTest(t, c)
	if err := o.clearProblems(ctx, fresh, backupWorkerResult(id, true, run.ComponentResult{}, run.ComponentResult{})); err != nil {
		t.Fatal(err)
	}
	o.config.Mode = config.ModeRestoreOnly
	if _, err := o.recordRestore(ctx, fresh, fresh, restoreResult(id, true), true); err != nil {
		t.Fatal(err)
	}
	assertProblems(t, pvcForTest(t, c), id, run.ProblemCleanupFailed)
}
