package orchestrator

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/retry"
)

func TestUnreadableTerminalWorkerEvidencePreventsReplacement(t *testing.T) {
	job, pod := workerFixture(t, "backup-old", "data", run.OperationBackup, true, "not-json")
	client := fake.NewSimpleClientset(job, pod, enabledPVC("apps", "data"))
	o := testOrchestrator(client)
	if err := runCapturedWorkSet(context.Background(), o, "apps"); err == nil {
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
	pvc := enabledPVC("apps", "data")
	client := fake.NewSimpleClientset(job, pod, pvc)
	o := testOrchestrator(client)
	managed, err := o.kube.ListManagedWork(context.Background(), "apps", kube.WorkerSelector{Instance: "home"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := o.finishRestore(context.Background(), pvcWork{pvc: pvc}, managed.Workers[0], false, true)
	if err == nil || jobCount(t, client, "apps") != 0 {
		t.Fatalf("result=%v err=%v", result, err)
	}
}

func TestWorkerObservationFailureBlocksRepositoryFallback(t *testing.T) {
	id := testRunID(t, "0123456789abcdef")
	job, pod := workerFixture(t, "backup-old", "data", run.OperationBackup, true, "")
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(id)}
	client := fake.NewSimpleClientset(job, pod, pvc)
	o := testOrchestrator(client)
	managed, err := o.kube.ListManagedWork(context.Background(), "apps", kube.WorkerSelector{Instance: "home"})
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("pod list unavailable")
	client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, failure
	})
	outcome, err := o.finishBackup(context.Background(), pvcWork{pvc: pvc}, managed.Workers[0], nil)
	if !errors.Is(err, failure) || outcome.unreadable {
		t.Fatalf("unexpected outcome=%v err=%v", outcome, err)
	}
}

func TestTerminalBackupProjectionRaces(t *testing.T) {
	id := testRunID(t, "0123456789abcdef")
	other := string(testRunID(t, "fedcba9876543210"))
	success := run.ComponentResult{Attempted: true, Succeeded: true}
	result := backupWorkerResult(id, true, success, success)
	identical := map[string]string{
		run.AnnotationLastBackupRun: string(id), run.AnnotationLastBackupCompletedAt: result.BackupCompletedAt,
		run.AnnotationLastVerificationCompletedAt: result.VerificationCompletedAt, run.AnnotationLastPruneCompletedAt: result.PruneCompletedAt,
	}
	for _, tc := range []struct {
		name           string
		change         map[string]string
		clearCurrent   bool
		beforeRead     bool
		beforeExactGet bool
		alwaysConflict bool
		wantErr        bool
		wantPatches    int
	}{
		{name: "unrelated conflict", change: map[string]string{"unrelated": "preserve"}, wantPatches: 2},
		{name: "identical result during patch", change: identical, clearCurrent: true, wantPatches: 1},
		{name: "identical result before fresh read", change: identical, clearCurrent: true, beforeRead: true},
		{name: "identical result between reads", change: identical, clearCurrent: true, beforeExactGet: true},
		{name: "partial earlier projection", change: map[string]string{run.AnnotationLastBackupRun: string(id), run.AnnotationLastBackupCompletedAt: result.BackupCompletedAt}, clearCurrent: true, beforeRead: true, wantPatches: 1},
		{name: "different current run during patch", change: map[string]string{run.AnnotationCurrentRun: other}, wantErr: true, wantPatches: 1},
		{name: "different current run with identical milestone", change: map[string]string{run.AnnotationCurrentRun: other, run.AnnotationLastBackupRun: string(id), run.AnnotationLastBackupCompletedAt: result.BackupCompletedAt}, beforeRead: true, wantErr: true},
		{name: "changed baseline with same current run", change: map[string]string{run.AnnotationLastBackupRun: other, run.AnnotationLastBackupCompletedAt: recentCompletion}, wantErr: true, wantPatches: 1},
		{name: "different finalized run", change: map[string]string{run.AnnotationLastBackupRun: other, run.AnnotationLastBackupCompletedAt: recentCompletion}, clearCurrent: true, wantErr: true, wantPatches: 1},
		{name: "different completion for same run", change: map[string]string{run.AnnotationLastBackupRun: string(id), run.AnnotationLastBackupCompletedAt: recentCompletion}, clearCurrent: true, wantErr: true, wantPatches: 1},
		{name: "missing durable result", clearCurrent: true, beforeRead: true, wantErr: true},
		{name: "newer verification milestone", change: map[string]string{run.AnnotationLastVerificationCompletedAt: recentCompletion}, wantErr: true, wantPatches: 1},
		{name: "newer prune milestone", change: map[string]string{run.AnnotationLastPruneCompletedAt: recentCompletion}, wantErr: true, wantPatches: 1},
		{name: "conflict budget exhausted preserves evidence", alwaysConflict: true, wantErr: true, wantPatches: retry.DefaultRetry.Steps},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := run.Encode(result)
			if err != nil {
				t.Fatal(err)
			}
			worker, pod := terminalBackupFixture(t, "backup-terminal", result.RunID, string(encoded), true, true)
			worker.Status.Failed, worker.Status.Succeeded = 0, 1
			pod.Status.Phase = corev1.PodSucceeded
			pvc := enabledPVC("apps", "data")
			pvc.ResourceVersion = "7"
			pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(id)}
			client := fake.NewSimpleClientset(pvc, worker, pod)
			dynamic := newDynamicClient()
			seedBackupArtifacts(t, client, dynamic, pvc, id, true)
			resource := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
			change := func() {
				object, err := client.Tracker().Get(resource, "apps", "data")
				if err != nil {
					t.Fatal(err)
				}
				fresh := object.(*corev1.PersistentVolumeClaim).DeepCopy()
				fresh.ResourceVersion = "8"
				if tc.clearCurrent {
					delete(fresh.Annotations, run.AnnotationCurrentRun)
				}
				for key, value := range tc.change {
					fresh.Annotations[key] = value
				}
				if err := client.Tracker().Update(resource, fresh, "apps"); err != nil {
					t.Fatal(err)
				}
			}
			if tc.beforeRead {
				change() // The supplied PVC is deliberately stale.
			}
			gets, patches := 0, 0
			client.PrependReactor("get", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
				if action.(k8stesting.GetAction).GetName() == "data" {
					gets++
					if tc.beforeExactGet && gets == 2 {
						change()
					}
				}
				return false, nil, nil
			})
			client.PrependReactor("patch", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
				patches++
				if !tc.beforeRead && !tc.beforeExactGet && (patches == 1 || tc.alwaysConflict) {
					change()
					return true, nil, apierrors.NewConflict(resource.GroupResource(), "data", errors.New("modified"))
				}
				return false, nil, nil
			})
			client.PrependReactor("delete", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
				object, err := client.Tracker().Get(resource, "apps", "data")
				if err != nil {
					t.Fatal(err)
				}
				a := object.(*corev1.PersistentVolumeClaim).Annotations
				for key, want := range identical {
					if a[key] != want {
						t.Fatalf("cleanup preceded durable milestone %s: %q", key, a[key])
					}
				}
				if _, found := a[run.AnnotationCurrentRun]; found {
					t.Fatal("cleanup preceded current-run removal")
				}
				return false, nil, nil
			})
			o := testOrchestratorWithDynamic(client, dynamic)
			managed, err := o.kube.ListManagedWork(context.Background(), "apps", kube.WorkerSelector{Instance: "home"})
			if err != nil {
				t.Fatal(err)
			}
			reconciled, err := o.finishBackup(context.Background(), pvcWork{pvc: pvc}, managed.Workers[0], nil)
			if (err != nil) != tc.wantErr || patches != tc.wantPatches {
				t.Fatalf("patches=%d, reconciliation=%#v, err=%v", patches, reconciled, err)
			}
			if tc.wantErr {
				if reconciled.unreadable {
					t.Fatalf("unsafe projection was accepted: %#v", reconciled)
				}
				for _, action := range client.Actions() {
					if action.GetVerb() == "delete" {
						t.Fatalf("projection failure deleted evidence: %v", action)
					}
				}
				if jobCount(t, client, "apps") != 1 {
					t.Fatal("projection failure removed the worker")
				}
				for _, name := range []string{resourceName("clone", "data", id), resourceName("verify", "data", id)} {
					if _, err := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), name, metav1.GetOptions{}); err != nil {
						t.Fatalf("projection failure removed %s: %v", name, err)
					}
				}
			} else {
				if reconciled.unreadable || jobCount(t, client, "apps") != 0 {
					t.Fatalf("safe projection was not cleaned: %#v", reconciled)
				}
				assertBackupArtifactsGone(t, client, dynamic, id)
				// A repeated consumer must not need a second write.
				if err := o.projectBackupMilestones(context.Background(), pvc, result); err != nil || patches != tc.wantPatches {
					t.Fatalf("identical projection was not idempotent: patches=%d, err=%v", patches, err)
				}
			}
			if got := pvcForTest(t, client).Annotations["unrelated"]; got != tc.change["unrelated"] {
				t.Fatalf("unrelated annotation changed: %q", got)
			}
		})
	}
}

func TestProblemConflictUnionsReasonsWithMilestones(t *testing.T) {
	ctx := context.Background()
	id := testRunID(t, "0123456789abcdef")
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(id)}
	client := fake.NewSimpleClientset(pvc)
	o := testOrchestrator(client)
	o.config.RecordBackupProblems = true
	patches := 0
	client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		patches++
		if patches > 1 {
			return false, nil, nil
		}
		concurrent := pvc.DeepCopy()
		concurrent.Annotations[run.AnnotationBackupProblems] = `{"reasons":["cleanup_failed"]}`
		resource := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
		if err := client.Tracker().Update(resource, concurrent, "apps"); err != nil {
			t.Fatal(err)
		}
		return true, nil, apierrors.NewConflict(resource.GroupResource(), "data", errors.New("changed marker"))
	})
	result := backupWorkerResult(id, true, run.ComponentResult{Attempted: true}, run.ComponentResult{})
	for range 2 {
		if err := o.projectBackupMilestones(ctx, pvc, result, run.ProblemVerificationFailed); err != nil {
			t.Fatal(err)
		}
	}
	fresh := pvcForTest(t, client)
	if patches != 2 || fresh.Annotations[run.AnnotationLastBackupRun] != string(id) || fresh.Annotations[run.AnnotationCurrentRun] != "" {
		t.Fatalf("patches=%d, state=%v", patches, fresh.Annotations)
	}
	assertProblems(t, fresh, id, run.ProblemVerificationFailed, run.ProblemCleanupFailed)
}

func TestIncompleteProofPreservesMarkerAndBackupMilestone(t *testing.T) {
	ctx := context.Background()
	id := testRunID(t, "0123456789abcdef")
	for _, tc := range []struct {
		name                               string
		failedPod, missingPrune, interrupt bool
	}{
		{name: "contradictory Pod", failedPod: true},
		{name: "due prune omitted", missingPrune: true},
		{name: "interrupted after cleanup", interrupt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := backupWorkerResult(id, true, run.ComponentResult{}, run.ComponentResult{})
			encoded, err := run.Encode(result)
			if err != nil {
				t.Fatal(err)
			}
			job, pod := terminalBackupFixture(t, resourceName("backup", "data", id), id, string(encoded), false, tc.missingPrune)
			job.Status.Failed, job.Status.Succeeded = 0, 1
			if !tc.failedPod {
				pod.Status.Phase = corev1.PodSucceeded
			}
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(id), run.AnnotationBackupProblems: `{"reasons":["cleanup_failed"]}`}
			client := fake.NewSimpleClientset(pvc, job, pod)
			d := newDynamicClient()
			seedBackupArtifacts(t, client, d, pvc, id, false)
			o := testOrchestratorWithDynamic(client, d)
			if tc.interrupt {
				client.PrependReactor("patch", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
					patch := string(action.(k8stesting.PatchAction).GetPatch())
					if strings.Contains(patch, run.AnnotationBackupProblems) {
						return true, nil, context.Canceled
					}
					return false, nil, nil
				})
			}
			worker := kube.ManagedWorker{Job: job, Terminal: true, Succeeded: true, Identity: kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: pvc.Name, Operation: run.OperationBackup}}
			outcome, err := o.finishBackup(ctx, pvcWork{pvc: pvc}, worker, nil)
			if !tc.interrupt {
				err = errors.Join(err, outcome.failure)
			}
			if err == nil || (tc.interrupt && (!errors.Is(err, context.Canceled) || outcome.unreadable)) {
				t.Fatalf("outcome=%v err=%v", outcome, err)
			}
			fresh := pvcForTest(t, client)
			if fresh.Annotations[run.AnnotationLastBackupRun] != string(id) || jobCount(t, client, "apps") != 0 {
				t.Fatal("lost backup milestone or skipped cleanup")
			}
			assertBackupArtifactsGone(t, client, d, id)
			if tc.interrupt {
				assertProblems(t, fresh, "", run.ProblemCleanupFailed)
			} else {
				assertProblems(t, fresh, id, run.ProblemCleanupFailed, run.ProblemWorkerResultFailed)
			}
		})
	}
}
