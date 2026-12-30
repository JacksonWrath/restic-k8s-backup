package orchestrator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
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
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const (
	backupCompletion = "2026-08-04T13:00:00Z"
	recentCompletion = "2026-08-04T13:30:00Z"
	oldCompletion    = "2026-08-04T10:00:00Z"
)

func TestBackupBaselineTable(t *testing.T) {
	complete := repository.InspectionLookup{Found: true, Snapshot: inspectionSnapshot(testRunID(t, "0123456789abcdef"), true, backupCompletion)}
	current := &repository.InspectionLookup{Found: true, Snapshot: inspectionSnapshot(testRunID(t, "fedcba9876543210"), false, backupCompletion)}
	withBaseline := backupState{hasBackup: true}
	withoutBaseline := backupState{}
	for _, tc := range []struct {
		name      string
		result    repository.InspectionResult
		state     backupState
		replacing bool
		wantInit  bool
		wantErr   bool
	}{
		{name: "absent without baseline initializes", result: inspectionResult(repository.InspectionRepositoryAbsent, repository.InspectionLookup{}, nil), state: withoutBaseline, wantInit: true},
		{name: "absent with backup baseline fails", result: inspectionResult(repository.InspectionRepositoryAbsent, repository.InspectionLookup{}, nil), state: withBaseline, wantErr: true},
		{name: "absent with restore baseline fails", result: inspectionResult(repository.InspectionRepositoryAbsent, repository.InspectionLookup{}, nil), state: backupState{hasRestore: true}, wantErr: true},
		{name: "complete repository with baseline backs up", result: inspectionResult(repository.InspectionRepositoryReadable, complete, nil), state: withBaseline},
		{name: "complete repository without baseline requires restore", result: inspectionResult(repository.InspectionRepositoryReadable, complete, nil), state: withoutBaseline, wantErr: true},
		{name: "ordinary readable empty is refused", result: inspectionResult(repository.InspectionRepositoryReadable, repository.InspectionLookup{}, nil), state: withoutBaseline, wantErr: true},
		{name: "exact incomplete current may replace", result: inspectionResult(repository.InspectionRepositoryReadable, repository.InspectionLookup{}, current), state: withoutBaseline, replacing: true},
		{name: "inspection error fails closed", result: inspectionErrorResult(), state: withoutBaseline, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			init, err := validateBackupBaseline(tc.result, tc.state, tc.replacing)
			if (err != nil) != tc.wantErr || init != tc.wantInit {
				t.Fatalf("init=%t err=%v", init, err)
			}
		})
	}
}

func TestBackupStateAndDueTransitions(t *testing.T) {
	now := time.Date(2026, 8, 4, 14, 0, 0, 0, time.UTC)
	o := testOrchestrator(fake.NewSimpleClientset())
	o.now = func() time.Time { return now }
	for _, tc := range []struct {
		name        string
		annotations map[string]string
		wantDue     bool
	}{
		{name: "first backup", wantDue: true},
		{name: "not due", annotations: map[string]string{run.AnnotationLastBackupRun: string(testRunID(t, "0123456789abcdef")), run.AnnotationLastBackupCompletedAt: recentCompletion}},
		{name: "elapsed backup interval", annotations: map[string]string{run.AnnotationLastBackupRun: string(testRunID(t, "0123456789abcdef")), run.AnnotationLastBackupCompletedAt: oldCompletion}, wantDue: true},
		{name: "backup after restore", annotations: map[string]string{run.AnnotationLastRestoreSnapshot: strings.Repeat("a", 64), run.AnnotationLastRestoreCompletedAt: backupCompletion}, wantDue: true},
		{name: "force backup", annotations: map[string]string{run.AnnotationLastBackupRun: string(testRunID(t, "0123456789abcdef")), run.AnnotationLastBackupCompletedAt: recentCompletion, run.AnnotationForceBackup: "true"}, wantDue: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, err := o.parseBackupState(&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Annotations: tc.annotations}})
			if err != nil {
				t.Fatal(err)
			}
			got := state.force || !state.hasBackup || !o.now().UTC().Before(state.backupAt.Add(o.config.BackupInterval))
			if got != tc.wantDue {
				t.Fatalf("due=%t", got)
			}
		})
	}
}

func TestBackupPreparationPassesIndependentDueValues(t *testing.T) {
	for _, tc := range []struct {
		name         string
		verification bool
		prune        bool
	}{
		{name: "verification and prune due", verification: true, prune: true},
		{name: "verification and prune not due"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			client := fake.NewSimpleClientset(pvc)
			dynamic := newDynamicClient()
			markSnapshotsReady(dynamic)
			markPVCsBound(client)
			o := testOrchestratorWithDynamic(client, dynamic)
			o.pollInterval = time.Millisecond
			id := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
			state := backupState{snapshotClass: "snap", policy: run.RetentionPolicy{KeepDaily: 3, KeepWeekly: 2}, verificationDue: tc.verification, pruneDue: tc.prune}
			if err := o.createBackup(context.Background(), pvc, id, false, state); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{resourceName("clone", "data", id), resourceName("verify", "data", id)} {
				claim, err := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), name, metav1.GetOptions{})
				if err != nil {
					if !tc.verification && strings.HasPrefix(name, "verify-") {
						continue
					}
					t.Fatal(err)
				}
				got := claim.Spec.Resources.Requests[corev1.ResourceStorage]
				if want := apiresource.MustParse("10Gi"); got.Cmp(want) != 0 {
					t.Fatalf("%s storage request = %s, want snapshot restoreSize %s", name, got.String(), want.String())
				}
			}
			job, err := client.BatchV1().Jobs("apps").Get(context.Background(), resourceName("backup", "data", id), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for key, want := range map[string]string{"RESTIC_WORKER_VERIFY": fmt.Sprint(tc.verification), "RESTIC_WORKER_PRUNE": fmt.Sprint(tc.prune), "RESTIC_WORKER_KEEP_DAILY": "3", "RESTIC_WORKER_KEEP_WEEKLY": "2"} {
				if got := environmentValue(job.Spec.Template.Spec.Containers[0].Env, key); got != want {
					t.Fatalf("%s=%q, want %q", key, got, want)
				}
			}
		})
	}
}

func TestBackupForcePatchIsExactAndOneShot(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*fake.Clientset)
		wantErr   bool
	}{
		{name: "success"},
		{name: "patch mismatch", configure: func(client *fake.Clientset) {
			gets := 0
			client.PrependReactor("get", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
				gets++
				if gets == 2 { // GetPVC refresh, then exact compare-and-patch read.
					object, err := client.Tracker().Get(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), "apps", "data")
					if err != nil {
						return true, nil, err
					}
					changed := object.(*corev1.PersistentVolumeClaim).DeepCopy()
					changed.Annotations[run.AnnotationForceBackup] = "changed"
					if err := client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), changed, "apps"); err != nil {
						return true, nil, err
					}
				}
				return false, nil, nil
			})
		}, wantErr: true},
		{name: "patch failure", configure: func(client *fake.Clientset) {
			client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("patch failed") })
		}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newRun := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{run.AnnotationForceBackup: "true"}
			job, pod := terminalInspection(t, "inspect", "data", "", inspectionResult(repository.InspectionRepositoryAbsent, repository.InspectionLookup{}, nil))
			client := fake.NewSimpleClientset(pvc, job, pod)
			installTerminalWorkerCreate(t, client, backupWorkerResult(newRun, true, run.ComponentResult{}, run.ComponentResult{Attempted: true, Succeeded: true}), true)
			if tc.configure != nil {
				tc.configure(client)
			}
			dynamic := newDynamicClient()
			markSnapshotsReady(dynamic)
			markPVCsBound(client)
			o := testOrchestratorWithDynamic(client, dynamic)
			o.ids = fixedIDs()
			o.pollInterval = time.Millisecond
			err := runCapturedWorkSet(context.Background(), o, "apps")
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v", err)
			}
			updated, getErr := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), "data", metav1.GetOptions{})
			if getErr != nil {
				t.Fatal(getErr)
			}
			if tc.wantErr {
				if _, found := updated.Annotations[run.AnnotationCurrentRun]; found || jobCount(t, client, "apps") != 0 {
					t.Fatal("failed force patch created backup state or worker")
				}
				if _, found := updated.Annotations[run.AnnotationForceBackup]; !found {
					t.Fatal("failed exact patch consumed force authorization")
				}
				return
			}
			if _, found := updated.Annotations[run.AnnotationForceBackup]; found {
				t.Fatal("force authorization was not consumed")
			}
			if updated.Annotations[run.AnnotationCurrentRun] != "" || updated.Annotations[run.AnnotationLastBackupRun] != string(newRun) || jobCount(t, client, "apps") != 0 {
				t.Fatal("force backup was not drained through terminal projection and cleanup")
			}
		})
	}
}

func TestBackupAuthorizationPreservesRequestsThatArriveAfterInspection(t *testing.T) {
	for _, tc := range []struct {
		name, key, value string
		onConflict       bool
	}{
		{"other run", run.AnnotationCurrentRun, string(testRunID(t, "fedcba9876543210")), false},
		{"force before refresh", run.AnnotationForceBackup, "true", false},
		{"force during patch", run.AnnotationForceBackup, "true", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			changed := pvc.DeepCopy()
			changed.Annotations = map[string]string{tc.key: tc.value}
			client := fake.NewSimpleClientset(changed)
			if tc.onConflict {
				client = fake.NewSimpleClientset(pvc)
				resource := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
				client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
					if changed.ResourceVersion != "" {
						return false, nil, nil
					}
					changed.ResourceVersion = "2"
					if err := client.Tracker().Update(resource, changed, "apps"); err != nil {
						return true, nil, err
					}
					return true, nil, apierrors.NewConflict(resource.GroupResource(), pvc.Name, errors.New("new request"))
				})
			}
			dynamic := newDynamicClient()
			o := testOrchestratorWithDynamic(client, dynamic)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			absent := inspectionResult(repository.InspectionRepositoryAbsent, repository.InspectionLookup{}, nil)
			state, err := o.parseBackupState(pvc)
			if err != nil {
				t.Fatal(err)
			}
			_, err = o.prepareDueBackup(ctx, pvcWork{pvc: pvc}, pvc, state, absent)
			got := pvcForTest(t, client).Annotations
			if !errors.Is(err, kube.ErrPVCAnnotationPrecondition) || len(got) != 1 || got[tc.key] != tc.value || len(dynamic.Actions()) != 0 {
				t.Fatalf("stale authorization: annotations=%v, snapshot actions=%d, err=%v", got, len(dynamic.Actions()), err)
			}
		})
	}
}

func TestBackupCurrentRunTransitions(t *testing.T) {
	current := testRunID(t, "0123456789abcdef")
	newRun := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	for _, tc := range []struct {
		name   string
		lookup repository.InspectionLookup
		newest repository.InspectionLookup
	}{
		{name: "complete current run finalizes from exact snapshot time", lookup: repository.InspectionLookup{Found: true, Snapshot: inspectionSnapshot(current, true, oldCompletion)}, newest: repository.InspectionLookup{Found: true, Snapshot: inspectionSnapshot(current, true, oldCompletion)}},
		{name: "incomplete current run is cleaned and replaced once", lookup: repository.InspectionLookup{}, newest: repository.InspectionLookup{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
			lookup := tc.lookup
			result := inspectionResult(repository.InspectionRepositoryReadable, tc.newest, &lookup)
			inspect, inspectPod := terminalInspection(t, "inspect-current", "data", current, result)
			client := fake.NewSimpleClientset(pvc, inspect, inspectPod)
			installTerminalWorkerCreate(t, client, backupWorkerResult(newRun, true, run.ComponentResult{}, run.ComponentResult{Attempted: true, Succeeded: true}), true)
			dynamic := newDynamicClient()
			seedBackupArtifacts(t, client, dynamic, pvc, current, true)
			markSnapshotsReady(dynamic)
			markPVCsBound(client)
			o := testOrchestratorWithDynamic(client, dynamic)
			o.ids = fixedIDs()
			o.now = func() time.Time { return time.Date(2026, 8, 4, 14, 0, 0, 0, time.UTC) }
			o.pollInterval = time.Millisecond
			if tc.lookup.Found {
				o.config.BackupInterval = 24 * time.Hour
			}
			if err := runCapturedWorkSet(context.Background(), o, "apps"); err != nil {
				t.Fatal(err)
			}
			updated := pvcForTest(t, client)
			if tc.lookup.Found {
				if got := updated.Annotations[run.AnnotationLastBackupCompletedAt]; got != oldCompletion {
					t.Fatalf("backup completion=%q, want exact snapshot time %q", got, oldCompletion)
				}
			}
			if updated.Annotations[run.AnnotationCurrentRun] != "" {
				t.Fatalf("current run was not terminally resolved: %q", updated.Annotations[run.AnnotationCurrentRun])
			}
			assertBackupArtifactsGone(t, client, dynamic, current)
			if !tc.lookup.Found && updated.Annotations[run.AnnotationLastBackupRun] != string(newRun) {
				t.Fatalf("replacement backup was not drained: %#v", updated.Annotations)
			}
		})
	}
}

func TestUnreadableCurrentRunInspectionPreservesEvidence(t *testing.T) {
	current := testRunID(t, "0123456789abcdef")
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
	inspect, inspectPod := terminalInspection(t, "inspect-error", "data", current, inspectionErrorResult())
	client := fake.NewSimpleClientset(pvc, inspect, inspectPod)
	dynamic := newDynamicClient()
	seedBackupArtifacts(t, client, dynamic, pvc, current, true)
	o := testOrchestratorWithDynamic(client, dynamic)
	o.config.RecordBackupProblems = true
	if err := runCapturedWorkSet(context.Background(), o, "apps"); err == nil {
		t.Fatal("unreadable current-run inspection was accepted")
	}
	if pvcForTest(t, client).Annotations[run.AnnotationCurrentRun] != string(current) {
		t.Fatal("unreadable inspection cleared current run")
	}
	for _, name := range []string{resourceName("clone", "data", current), resourceName("verify", "data", current)} {
		if _, err := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), name, metav1.GetOptions{}); err != nil {
			t.Fatalf("unreadable inspection deleted %s: %v", name, err)
		}
	}
	assertProblems(t, pvcForTest(t, client), current, run.ProblemRepositoryInspectionFailed)
}

func TestTerminalBackupResultTransitions(t *testing.T) {
	current := testRunID(t, "0123456789abcdef")
	verificationFailed := backupWorkerResult(current, true, run.ComponentResult{Attempted: true}, run.ComponentResult{})
	verificationFailed.Error = "restore exact snapshot for verification: restic restore: exit status 1: read-only file system"
	for _, tc := range []struct {
		name                  string
		result                run.Result
		jobFailed             bool
		wantBackupMilestone   bool
		wantVerification      bool
		wantPrune             bool
		wantInvocationFailure bool
	}{
		{name: "terminal success", result: backupWorkerResult(current, true, run.ComponentResult{Attempted: true, Succeeded: true}, run.ComponentResult{Attempted: true, Succeeded: true}), wantBackupMilestone: true, wantVerification: true, wantPrune: true},
		{name: "later component failure still projects backup", result: verificationFailed, jobFailed: true, wantBackupMilestone: true, wantInvocationFailure: true},
		{name: "backup failure projects no milestone", result: backupWorkerResult(current, false, run.ComponentResult{}, run.ComponentResult{}), jobFailed: true, wantInvocationFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := run.Encode(tc.result)
			if err != nil {
				t.Fatal(err)
			}
			worker, pod := terminalBackupFixture(t, "backup-terminal", tc.result.RunID, string(encoded), tc.result.Verification.Attempted, tc.result.Prune.Attempted)
			if !tc.jobFailed {
				worker.Status.Failed, worker.Status.Succeeded = 0, 1
				pod.Status.Phase = corev1.PodSucceeded
			}
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
			client := fake.NewSimpleClientset(worker, pod, pvc)
			dynamic := newDynamicClient()
			seedBackupArtifacts(t, client, dynamic, pvc, current, true)
			o := testOrchestratorWithDynamic(client, dynamic)
			var logs bytes.Buffer
			o.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))
			managed, err := o.kube.ListManagedWork(context.Background(), "apps", kube.WorkerSelector{Instance: "home"})
			if err != nil {
				t.Fatal(err)
			}
			finished, err := o.finishBackup(context.Background(), pvcWork{pvc: pvc}, managed.Workers[0], nil)
			err = errors.Join(err, finished.failure)
			if (err != nil) != tc.wantInvocationFailure {
				t.Fatalf("err=%v", err)
			}
			updated := pvcForTest(t, client)
			if tc.result.Error != "" {
				for _, want := range []string{"terminal worker failed", "pvc=data", "run_id=" + string(current), tc.result.Error} {
					if !strings.Contains(logs.String(), want) {
						t.Errorf("missing %q in failure log %q", want, logs.String())
					}
				}
				for key, value := range updated.Annotations {
					if strings.Contains(value, tc.result.Error) {
						t.Errorf("annotation %s contains the worker error", key)
					}
				}
			}
			_, gotBackup := updated.Annotations[run.AnnotationLastBackupCompletedAt]
			if gotBackup != tc.wantBackupMilestone {
				t.Fatalf("backup milestone=%t", gotBackup)
			}
			_, gotVerification := updated.Annotations[run.AnnotationLastVerificationCompletedAt]
			if gotVerification != tc.wantVerification {
				t.Fatalf("verification milestone=%t", gotVerification)
			}
			_, gotPrune := updated.Annotations[run.AnnotationLastPruneCompletedAt]
			if gotPrune != tc.wantPrune {
				t.Fatalf("prune milestone=%t", gotPrune)
			}
			if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), worker.Name, metav1.GetOptions{}); err == nil {
				t.Fatal("consumed terminal backup Job survived cleanup")
			}
			if _, err := client.CoreV1().Pods("apps").Get(context.Background(), pod.Name, metav1.GetOptions{}); err == nil {
				t.Fatal("consumed terminal backup Pod survived cleanup")
			}
			assertWorkerDeletedBeforeTemporaryPVCs(t, client.Actions(), worker.Name, pod.Name)
			assertBackupArtifactsGone(t, client, dynamic, current)
		})
	}
}

func TestMissingOrInvalidTerminalBackupResultRecoversOnlyThroughInspection(t *testing.T) {
	current := testRunID(t, "0123456789abcdef")
	for _, tc := range []struct {
		name     string
		message  string
		complete bool
	}{
		{name: "missing result", message: "", complete: true},
		{name: "invalid result", message: "not-json", complete: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workerName := resourceName("backup", "data", current)
			worker, workerPod := workerFixture(t, workerName, "data", run.OperationBackup, true, tc.message)
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
			lookup := repository.InspectionLookup{}
			newest := repository.InspectionLookup{}
			if tc.complete {
				lookup = repository.InspectionLookup{Found: true, Snapshot: inspectionSnapshot(current, true, oldCompletion)}
				newest = lookup
			}
			inspect, inspectPod := terminalInspection(t, "inspect-recovery", "data", current, inspectionResult(repository.InspectionRepositoryReadable, newest, &lookup))
			client := fake.NewSimpleClientset(worker, workerPod, pvc, inspect, inspectPod)
			dynamic := newDynamicClient()
			seedBackupArtifacts(t, client, dynamic, pvc, current, true)
			markSnapshotsReady(dynamic)
			markPVCsBound(client)
			o := testOrchestratorWithDynamic(client, dynamic)
			o.config.RecordBackupProblems = true
			o.ids = fixedIDs()
			o.now = func() time.Time { return time.Date(2026, 8, 4, 14, 0, 0, 0, time.UTC) }
			o.pollInterval = time.Millisecond
			if err := runCapturedWorkSet(context.Background(), o, "apps"); err == nil {
				t.Fatal("uncertain terminal evidence must still report an invocation failure")
			}
			updated := pvcForTest(t, client)
			if tc.complete {
				marker, err := run.ParseBackupProblems(updated.Annotations[run.AnnotationBackupProblems])
				if err != nil || !slices.Contains(marker.Reasons, run.ProblemWorkerResultFailed) {
					t.Fatalf("repository recovery lost failure: %v, %v", marker, err)
				}
			}
			if tc.complete {
				if updated.Annotations[run.AnnotationLastBackupCompletedAt] != oldCompletion {
					t.Fatal("exact repository recovery did not finalize backup")
				}
			} else if updated.Annotations[run.AnnotationCurrentRun] == string(current) {
				t.Fatal("incomplete run was not safely replaced after inspection")
			}
			assertBackupArtifactsGone(t, client, dynamic, current)
			if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), worker.Name, metav1.GetOptions{}); err == nil {
				t.Fatal("repository-resolved terminal worker Job survived cleanup")
			}
			if _, err := client.CoreV1().Pods("apps").Get(context.Background(), workerPod.Name, metav1.GetOptions{}); err == nil {
				t.Fatal("repository-resolved terminal worker Pod survived cleanup")
			}
			assertWorkerDeletedBeforeTemporaryPVCs(t, client.Actions(), worker.Name, workerPod.Name)
		})
	}
}

func TestKnownBackupResultWithFailedProjectionBlocksRepositoryFallback(t *testing.T) {
	current := testRunID(t, "0123456789abcdef")
	result := backupWorkerResult(current, true, run.ComponentResult{}, run.ComponentResult{Attempted: true, Succeeded: true})
	encoded, err := run.Encode(result)
	if err != nil {
		t.Fatal(err)
	}
	worker, pod := terminalBackupFixture(t, resourceName("backup", "data", current), current, string(encoded), false, true)
	worker.Status.Failed, worker.Status.Succeeded = 0, 1
	pod.Status.Phase = corev1.PodSucceeded
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
	snapshot := inspectionSnapshot(current, true, result.BackupCompletedAt)
	snapshot.ID = result.BackupSnapshotID
	lookup := repository.InspectionLookup{Found: true, Snapshot: snapshot}
	inspection, inspectionPod := terminalInspection(t, "inspect-recovery", "data", current, inspectionResult(repository.InspectionRepositoryReadable, lookup, &lookup))
	client := fake.NewSimpleClientset(worker, pod, pvc, inspection, inspectionPod)
	dynamic := newDynamicClient()
	seedBackupArtifacts(t, client, dynamic, pvc, current, false)

	// Exhaust retries for the full result. A backup-only patch would succeed,
	// so repository fallback would hide the unrecorded prune milestone.
	resource := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
	conflict := apierrors.NewConflict(resource.GroupResource(), pvc.Name, errors.New("full result patch conflicted"))
	client.PrependReactor("patch", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if strings.Contains(string(action.(k8stesting.PatchAction).GetPatch()), run.AnnotationLastPruneCompletedAt) {
			return true, nil, conflict
		}
		return false, nil, nil
	})
	o := testOrchestratorWithDynamic(client, dynamic)
	o.config.RecordBackupProblems = true
	o.now = func() time.Time { return time.Date(2026, 8, 4, 13, 30, 0, 0, time.UTC) }
	o.pollInterval = time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, conflict) {
		t.Fatalf("expected failed result projection, got %v", err)
	}
	for _, actions := range [][]k8stesting.Action{client.Actions(), dynamic.Actions()} {
		for _, action := range actions {
			if action.GetVerb() == "delete" {
				t.Errorf("projection failure deleted evidence: %v", action)
			}
		}
	}
	if updated := pvcForTest(t, client); updated.Annotations[run.AnnotationCurrentRun] != string(current) || updated.Annotations[run.AnnotationLastBackupRun] != "" {
		t.Fatalf("projection failure advanced the backup using weaker repository evidence: %v", updated.Annotations)
	}
	assertProblems(t, pvcForTest(t, client), current, run.ProblemMilestoneRecordingFailed)
}

func TestTerminalBackupDeletionFailurePreservesTemporaryArtifacts(t *testing.T) {
	current := testRunID(t, "0123456789abcdef")
	result := backupWorkerResult(current, true, run.ComponentResult{}, run.ComponentResult{})
	encoded, err := run.Encode(result)
	if err != nil {
		t.Fatal(err)
	}
	worker, pod := workerFixture(t, "backup-terminal", "data", run.OperationBackup, true, string(encoded))
	worker.Status.Failed, worker.Status.Succeeded = 0, 1
	pod.Status.Phase = corev1.PodSucceeded
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
	client := fake.NewSimpleClientset(worker, pod, pvc)
	dynamic := newDynamicClient()
	seedBackupArtifacts(t, client, dynamic, pvc, current, true)
	client.PrependReactor("delete", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("worker deletion failed")
	})
	o := testOrchestratorWithDynamic(client, dynamic)
	o.config.RecordBackupProblems = true
	managed, err := o.kube.ListManagedWork(context.Background(), "apps", kube.WorkerSelector{Instance: "home"})
	if err != nil {
		t.Fatal(err)
	}
	finished, err := o.finishBackup(context.Background(), pvcWork{pvc: pvc}, managed.Workers[0], nil)
	if err == nil || finished.unreadable {
		t.Fatalf("reconciliation=%#v err=%v", finished, err)
	}
	if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), worker.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("worker deletion failure did not preserve Job: %v", err)
	}
	for _, name := range []string{resourceName("clone", "data", current), resourceName("verify", "data", current)} {
		if _, err := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), name, metav1.GetOptions{}); err != nil {
			t.Fatalf("worker deletion failure did not preserve %s: %v", name, err)
		}
	}
	assertProblems(t, pvcForTest(t, client), current, run.ProblemCleanupFailed)
}

func TestTerminalBackupArtifactCleanupFailureIsReported(t *testing.T) {
	current := testRunID(t, "0123456789abcdef")
	result := backupWorkerResult(current, true, run.ComponentResult{}, run.ComponentResult{})
	encoded, err := run.Encode(result)
	if err != nil {
		t.Fatal(err)
	}
	worker, pod := workerFixture(t, "backup-terminal", "data", run.OperationBackup, true, string(encoded))
	worker.Status.Failed, worker.Status.Succeeded = 0, 1
	pod.Status.Phase = corev1.PodSucceeded
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
	client := fake.NewSimpleClientset(worker, pod, pvc)
	dynamic := newDynamicClient()
	seedBackupArtifacts(t, client, dynamic, pvc, current, true)
	cleanupFailure := errors.New("temporary PVC deletion failed")
	client.PrependReactor("delete", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, cleanupFailure
	})
	o := testOrchestratorWithDynamic(client, dynamic)
	o.config.RecordBackupProblems = true
	managed, err := o.kube.ListManagedWork(context.Background(), "apps", kube.WorkerSelector{Instance: "home"})
	if err != nil {
		t.Fatal(err)
	}
	finished, err := o.finishBackup(context.Background(), pvcWork{pvc: pvc}, managed.Workers[0], nil)
	if !errors.Is(err, cleanupFailure) || finished.unreadable {
		t.Fatalf("reconciliation=%#v err=%v", finished, err)
	}
	if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), worker.Name, metav1.GetOptions{}); err == nil {
		t.Fatal("consumed worker Job survived artifact cleanup failure")
	}
	assertWorkerDeletedBeforeTemporaryPVCs(t, client.Actions(), worker.Name, pod.Name)
	assertProblems(t, pvcForTest(t, client), current, run.ProblemCleanupFailed)
}

func TestBackupPreparationFailuresRollBackExactArtifacts(t *testing.T) {
	id := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	for _, tc := range []struct {
		name         string
		reason       run.ProblemReason
		verification bool
		deadline     bool
		configure    func(*fake.Clientset, *dynamicfake.FakeDynamicClient)
	}{
		{name: "snapshot create", reason: run.ProblemSnapshotFailed, configure: func(_ *fake.Clientset, dynamic *dynamicfake.FakeDynamicClient) {
			dynamic.PrependReactor("create", "volumesnapshots", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("snapshot create") })
		}},
		{name: "snapshot readiness", deadline: true},
		{name: "clone create", reason: run.ProblemCloneFailed, configure: func(client *fake.Clientset, dynamic *dynamicfake.FakeDynamicClient) {
			markSnapshotsReady(dynamic)
			client.PrependReactor("create", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("clone create") })
		}},
		{name: "clone bind", deadline: true, configure: func(_ *fake.Clientset, dynamic *dynamicfake.FakeDynamicClient) { markSnapshotsReady(dynamic) }},
		{name: "verification create", reason: run.ProblemVerificationVolumeFailed, verification: true, configure: func(client *fake.Clientset, dynamic *dynamicfake.FakeDynamicClient) {
			markSnapshotsReady(dynamic)
			markPVCsBound(client)
			client.PrependReactor("create", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
				if strings.HasPrefix(action.(k8stesting.CreateAction).GetObject().(*corev1.PersistentVolumeClaim).Name, "verify-") {
					return true, nil, errors.New("verification create")
				}
				return false, nil, nil
			})
		}},
		{name: "verification bind", verification: true, deadline: true, configure: func(client *fake.Clientset, dynamic *dynamicfake.FakeDynamicClient) {
			markSnapshotsReady(dynamic)
			client.PrependReactor("create", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
				claim := action.(k8stesting.CreateAction).GetObject().(*corev1.PersistentVolumeClaim)
				if strings.HasPrefix(claim.Name, "clone-") {
					claim.Status.Phase = corev1.ClaimBound
				}
				return false, nil, nil
			})
		}},
		{name: "worker create", reason: run.ProblemWorkerFailed, configure: func(client *fake.Clientset, dynamic *dynamicfake.FakeDynamicClient) {
			markSnapshotsReady(dynamic)
			markPVCsBound(client)
			client.PrependReactor("create", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("worker create") })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(id)}
			client := fake.NewSimpleClientset(pvc)
			dynamic := newDynamicClient()
			if tc.configure != nil {
				tc.configure(client, dynamic)
			}
			o := testOrchestratorWithDynamic(client, dynamic)
			o.config.RecordBackupProblems = true
			o.pollInterval = time.Millisecond
			ctx := context.Background()
			if tc.deadline {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 8*time.Millisecond)
				defer cancel()
			}
			err := o.createBackup(ctx, pvc, id, false, backupState{snapshotClass: "snap", policy: run.RetentionPolicy{KeepDaily: 1, KeepWeekly: 1}, verificationDue: tc.verification})
			if err == nil {
				t.Fatal("pre-worker failure unexpectedly succeeded")
			}
			assertBackupArtifactsGone(t, client, dynamic, id)
			if !tc.deadline {
				assertProblems(t, pvcForTest(t, client), id, tc.reason)
			}
			if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), resourceName("backup", "data", id), metav1.GetOptions{}); err == nil {
				t.Fatal("backup worker survived failed preparation")
			}
		})
	}
}

func TestTerminalBackupWorkerIsDeletedAfterProjection(t *testing.T) {
	current := testRunID(t, "0123456789abcdef")
	for _, tc := range []struct {
		name       string
		completed  string
		withResult bool
	}{
		{name: "not due", completed: recentCompletion},
		{name: "due replacement", completed: oldCompletion, withResult: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := backupWorkerResult(current, true, run.ComponentResult{}, run.ComponentResult{})
			result.BackupCompletedAt = tc.completed
			encoded, err := run.Encode(result)
			if err != nil {
				t.Fatal(err)
			}
			worker, pod := workerFixture(t, resourceName("backup", "data", current), "data", run.OperationBackup, true, string(encoded))
			worker.Status.Failed, worker.Status.Succeeded = 0, 1
			pod.Status.Phase = corev1.PodSucceeded
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
			objects := []runtime.Object{worker, pod, pvc}
			if tc.withResult {
				lookup := repository.InspectionLookup{Found: true, Snapshot: inspectionSnapshot(current, true, tc.completed)}
				inspection, inspectionPod := terminalInspection(t, "inspect-history", "data", "", inspectionResult(repository.InspectionRepositoryReadable, lookup, nil))
				objects = append(objects, inspection, inspectionPod)
			}
			client := fake.NewSimpleClientset(objects...)
			if tc.withResult {
				newRun := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
				installControlledWorkSetJobs(t, client, func(job *batchv1.Job) (bool, bool, string, error) {
					if job.Spec.Template.Spec.Containers[0].Args[0] == restic.InspectionCommand {
						lookup := repository.InspectionLookup{Found: true, Snapshot: inspectionSnapshot(current, true, tc.completed)}
						result := inspectionResult(repository.InspectionRepositoryReadable, lookup, nil)
						result.RunID = run.ID(job.Labels[run.LabelRunID])
						message, err := repository.EncodeInspectionResult(result)
						return true, true, string(message), err
					}
					result := backupWorkerResult(newRun, true, run.ComponentResult{}, run.ComponentResult{Attempted: true, Succeeded: true})
					message, err := run.Encode(result)
					return true, true, string(message), err
				})
			}
			dynamic := newDynamicClient()
			if tc.withResult {
				markSnapshotsReady(dynamic)
				markPVCsBound(client)
			}
			o := testOrchestratorWithDynamic(client, dynamic)
			o.ids = fixedIDs()
			o.now = func() time.Time { return time.Date(2026, 8, 4, 14, 0, 0, 0, time.UTC) }
			o.pollInterval = time.Millisecond
			if err := runCapturedWorkSet(context.Background(), o, "apps"); err != nil {
				t.Fatal(err)
			}
			if _, err = client.BatchV1().Jobs("apps").Get(context.Background(), worker.Name, metav1.GetOptions{}); err == nil {
				t.Fatal("consumed terminal worker Job survived projection")
			}
			if _, err = client.CoreV1().Pods("apps").Get(context.Background(), pod.Name, metav1.GetOptions{}); err == nil {
				t.Fatal("consumed terminal worker Pod survived projection")
			}
		})
	}
}

func TestBackupPreparationJoinsCleanupErrors(t *testing.T) {
	id := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(id)}
	client := fake.NewSimpleClientset(pvc)
	dynamic := newDynamicClient()
	markSnapshotsReady(dynamic)
	markPVCsBound(client)
	workerFailure := errors.New("worker create")
	pvcCleanupFailure := errors.New("PVC cleanup")
	snapshotCleanupFailure := errors.New("snapshot cleanup")
	client.PrependReactor("create", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, workerFailure })
	client.PrependReactor("delete", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, pvcCleanupFailure })
	dynamic.PrependReactor("delete", "volumesnapshots", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, snapshotCleanupFailure })
	o := testOrchestratorWithDynamic(client, dynamic)
	o.config.RecordBackupProblems = true
	err := o.createBackup(context.Background(), pvc, id, false, backupState{snapshotClass: "snap", policy: run.RetentionPolicy{KeepDaily: 1, KeepWeekly: 1}, verificationDue: true})
	if !errors.Is(err, workerFailure) || !errors.Is(err, pvcCleanupFailure) || !errors.Is(err, snapshotCleanupFailure) {
		t.Fatalf("cleanup failures were not joined: %v", err)
	}
	assertProblems(t, pvcForTest(t, client), id, run.ProblemWorkerFailed, run.ProblemCleanupFailed)
}

func inspectionSnapshot(id run.ID, complete bool, at string) repository.InspectionSnapshot {
	return repository.InspectionSnapshot{ID: strings.Repeat("a", 64), RunID: id, BackupComplete: complete, Time: at}
}

func inspectionResult(status repository.InspectionStatus, newest repository.InspectionLookup, current *repository.InspectionLookup) repository.InspectionResult {
	ref, _ := repository.NewRepositoryRef("home", "apps", "data")
	return repository.InspectionResult{Version: repository.InspectionVersion, RunID: run.ID("20260804t120000.000000000z-0123456789abcdef"), Operation: run.OperationBackup, Repository: ref, Status: status, NewestComplete: newest, CurrentRun: current}
}

func inspectionErrorResult() repository.InspectionResult {
	result := inspectionResult(repository.InspectionRepositoryError, repository.InspectionLookup{}, nil)
	result.Error = "unreadable"
	return result
}

func terminalInspection(t *testing.T, name, source string, current run.ID, result repository.InspectionResult) (*batchv1.Job, *corev1.Pod) {
	t.Helper()
	job, pod := inspectionFixture(t, name, source, run.OperationBackup, true, "")
	ref, err := repository.NewRepositoryRef("home", "apps", source)
	if err != nil {
		t.Fatal(err)
	}
	request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: testRunID(t, "0123456789abcdef"), Operation: run.OperationBackup, Repository: ref, CurrentRunID: current}
	encoded, err := restic.EncodeInspectionRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	for ci := range job.Spec.Template.Spec.Containers {
		for ei := range job.Spec.Template.Spec.Containers[ci].Env {
			if job.Spec.Template.Spec.Containers[ci].Env[ei].Name == restic.InspectionRequestEnvironment {
				job.Spec.Template.Spec.Containers[ci].Env[ei].Value = encoded
			}
		}
	}
	result.RunID, result.Operation, result.Repository = request.RunID, request.Operation, request.Repository
	encodedResult, err := repository.EncodeInspectionResult(result)
	if err != nil {
		t.Fatal(err)
	}
	pod.Status.ContainerStatuses[0].State.Terminated.Message = string(encodedResult)
	return job, pod
}

func environmentValue(values []corev1.EnvVar, name string) string {
	for _, value := range values {
		if value.Name == name {
			return value.Value
		}
	}
	return ""
}

func markPVCsBound(client *fake.Clientset) {
	client.PrependReactor("create", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		claim := action.(k8stesting.CreateAction).GetObject().(*corev1.PersistentVolumeClaim)
		claim.Status.Phase = corev1.ClaimBound
		claim.UID = types.UID("uid-" + claim.Name)
		claim.Spec.VolumeName = "pv-" + claim.Name
		claim.Status.Capacity = claim.Spec.Resources.Requests.DeepCopy()
		return false, nil, nil
	})
}

func markSnapshotsReady(dynamic *dynamicfake.FakeDynamicClient) {
	dynamic.PrependReactor("create", "volumesnapshots", func(action k8stesting.Action) (bool, runtime.Object, error) {
		snapshot := action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured)
		snapshot.SetUID(types.UID("uid-" + snapshot.GetName()))
		if err := unstructured.SetNestedField(snapshot.Object, true, "status", "readyToUse"); err != nil {
			return true, nil, err
		}
		if err := unstructured.SetNestedField(snapshot.Object, "10Gi", "status", "restoreSize"); err != nil {
			return true, nil, err
		}
		return false, nil, nil
	})
}

func backupWorkerResult(id run.ID, backupSucceeded bool, verification, prune run.ComponentResult) run.Result {
	result := run.Result{Version: run.ResultVersion, RunID: id, Operation: run.OperationBackup, Backup: run.ComponentResult{Attempted: true, Succeeded: backupSucceeded}, Verification: verification, Prune: prune}
	if backupSucceeded {
		if !verification.Attempted || verification.Succeeded {
			result.Retention = run.ComponentResult{Attempted: true, Succeeded: true}
		}
		result.BackupSnapshotID = strings.Repeat("b", 64)
		result.BackupCompletedAt = backupCompletion
	}
	if verification.Succeeded {
		result.VerificationCompletedAt = backupCompletion
	}
	if prune.Succeeded {
		result.PruneCompletedAt = backupCompletion
	}
	return result
}

func pvcForTest(t *testing.T, client *fake.Clientset) *corev1.PersistentVolumeClaim {
	t.Helper()
	pvc, err := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), "data", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return pvc
}

func seedBackupArtifacts(t *testing.T, client *fake.Clientset, dynamic *dynamicfake.FakeDynamicClient, source *corev1.PersistentVolumeClaim, id run.ID, verification bool) {
	t.Helper()
	identity := kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: source.Name, Operation: run.OperationBackup}
	snapshot, err := kube.BuildManagedVolumeSnapshot(kube.SnapshotSpec{Name: resourceName("snapshot", source.Name, id), Namespace: source.Namespace, Identity: identity, SourcePVCName: source.Name, SnapshotClass: "snap"})
	if err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(snapshot.Object, true, "status", "readyToUse"); err != nil {
		t.Fatal(err)
	}
	storageCapacity := source.Status.Capacity[corev1.ResourceStorage]
	if storageCapacity.Sign() <= 0 {
		storageCapacity = apiresource.MustParse("10Gi")
	}
	if err := unstructured.SetNestedField(snapshot.Object, storageCapacity.String(), "status", "restoreSize"); err != nil {
		t.Fatal(err)
	}
	if _, err := dynamic.Resource(testSnapshotGVR).Namespace(source.Namespace).Create(context.Background(), snapshot, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	clone, err := kube.BuildManagedPVC(kube.ManagedPVCSpec{Name: resourceName("clone", source.Name, id), SourcePVC: source, Identity: identity, StorageCapacity: storageCapacity, SnapshotName: snapshot.GetName()})
	if err != nil {
		t.Fatal(err)
	}
	clone.Status.Phase = corev1.ClaimBound
	if _, err := client.CoreV1().PersistentVolumeClaims(source.Namespace).Create(context.Background(), clone, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if verification {
		verify, err := kube.BuildManagedPVC(kube.ManagedPVCSpec{Name: resourceName("verify", source.Name, id), SourcePVC: source, Identity: identity, StorageCapacity: storageCapacity, Verification: true})
		if err != nil {
			t.Fatal(err)
		}
		verify.Status.Phase = corev1.ClaimBound
		if _, err := client.CoreV1().PersistentVolumeClaims(source.Namespace).Create(context.Background(), verify, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}

func assertBackupArtifactsGone(t *testing.T, client *fake.Clientset, dynamic *dynamicfake.FakeDynamicClient, id run.ID) {
	t.Helper()
	for _, name := range []string{resourceName("clone", "data", id), resourceName("verify", "data", id)} {
		if _, err := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), name, metav1.GetOptions{}); err == nil {
			t.Fatalf("temporary PVC %s survived terminal cleanup", name)
		}
	}
	if _, err := dynamic.Resource(testSnapshotGVR).Namespace("apps").Get(context.Background(), resourceName("snapshot", "data", id), metav1.GetOptions{}); err == nil {
		t.Fatal("temporary VolumeSnapshot survived terminal cleanup")
	}
}

func assertWorkerDeletedBeforeTemporaryPVCs(t *testing.T, actions []k8stesting.Action, jobName, podName string) {
	t.Helper()
	jobDelete, podDelete, pvcDelete := -1, -1, -1
	for index, action := range actions {
		if action.GetVerb() != "delete" {
			continue
		}
		deleted := action.(k8stesting.DeleteAction).GetName()
		switch action.GetResource().Resource {
		case "jobs":
			if deleted == jobName {
				jobDelete = index
			}
		case "pods":
			if deleted == podName {
				podDelete = index
			}
		case "persistentvolumeclaims":
			if pvcDelete == -1 {
				pvcDelete = index
			}
		}
	}
	if jobDelete == -1 || podDelete == -1 || pvcDelete == -1 || !(jobDelete < podDelete && podDelete < pvcDelete) {
		t.Fatalf("cleanup action order job=%d pod=%d pvc=%d", jobDelete, podDelete, pvcDelete)
	}
}

func TestReplacementCanResolveEarlierFailureInSameInvocation(t *testing.T) {
	ctx := context.Background()
	id := testRunID(t, "0123456789abcdef")
	result := backupWorkerResult(id, false, run.ComponentResult{}, run.ComponentResult{})
	encoded, err := run.Encode(result)
	if err != nil {
		t.Fatal(err)
	}
	job, pod := workerFixture(t, resourceName("backup", "data", id), "data", run.OperationBackup, true, string(encoded))
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(id)}
	client := fake.NewSimpleClientset(pvc, job, pod)
	dynamic := newDynamicClient()
	o := testOrchestratorWithDynamic(client, dynamic)
	o.config.RecordBackupProblems = true
	o.ids = fixedIDs()
	markSnapshotsReady(dynamic)
	markPVCsBound(client)
	installTerminalWorkSetJobs(t, client, func(*batchv1.Job) {})
	if err := runCapturedWorkSet(ctx, o, "apps"); err == nil {
		t.Fatal("expected earlier failure in aggregate result")
	}
	fresh := pvcForTest(t, client)
	replacement, err := o.ids.New()
	if err != nil || fresh.Annotations[run.AnnotationLastBackupRun] != string(replacement) {
		t.Fatalf("replacement was not completed: %v", fresh.Annotations)
	}
	assertProblems(t, fresh, "")
	var observed bool
	for _, a := range client.Actions() {
		if a.Matches("patch", "persistentvolumeclaims") && strings.Contains(string(a.(k8stesting.PatchAction).GetPatch()), string(run.ProblemBackupFailed)) {
			observed = true
		}
	}
	if !observed {
		t.Fatal("did not first record the failed backup")
	}
}

func TestBackupReconcilesLostWorkerCreateResponse(t *testing.T) {
	for _, created := range []bool{true, false} {
		t.Run(fmt.Sprintf("Job exists=%t", created), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			pvc := enabledPVC("apps", "data")
			client := fake.NewSimpleClientset(pvc)
			dynamic := newDynamicClient()
			markSnapshotsReady(dynamic)
			markPVCsBound(client)
			o := testOrchestratorWithDynamic(client, dynamic)
			o.ids = fixedIDs()
			lost := errors.New("worker create response lost")
			installControlledWorkSetJobs(t, client, func(job *batchv1.Job) (bool, bool, string, error) {
				return true, true, absentInspectionMessage(job), nil
			})
			attempts := 0
			client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
				job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job).DeepCopy()
				if job.Spec.Template.Spec.Containers[0].Args[0] != "backup" {
					return false, nil, nil
				}
				attempts++
				if created {
					job.UID = "accepted-backup"
					job.Status.Succeeded = 1
					pod := workerPod(job, true, backupMessage(job, true))
					pod.UID, pod.Status.Phase = "accepted-backup-pod", corev1.PodSucceeded
					if err := client.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), job, job.Namespace); err != nil {
						return true, nil, err
					}
					if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, job.Namespace); err != nil {
						return true, nil, err
					}
				}
				return true, nil, lost
			})
			err := runCapturedWorkSet(ctx, o, pvc.Namespace)
			id, idErr := o.ids.New()
			if idErr != nil {
				t.Fatal(idErr)
			}
			a := pvcForTest(t, client).Annotations
			if attempts != 1 || jobCount(t, client, pvc.Namespace) != 0 {
				t.Fatalf("expected one create and no remaining Jobs, got %d creates: %v", attempts, err)
			}
			if created {
				if err != nil || a[run.AnnotationLastBackupRun] != string(id) {
					t.Fatalf("accepted Job was not recovered: %v, %v", err, a)
				}
				assertBackupArtifactsGone(t, client, dynamic, id)
				return
			}
			if !errors.Is(err, lost) || a[run.AnnotationCurrentRun] != string(id) || a[run.AnnotationLastBackupRun] != "" {
				t.Fatalf("unknown create outcome was not preserved: %v, %v", err, a)
			}
			clone := resourceName("clone", pvc.Name, id)
			if _, err := client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, clone, metav1.GetOptions{}); err != nil {
				t.Fatalf("unknown create outcome discarded the clone: %v", err)
			}
		})
	}
}

func TestCurrentRunRecoveryPreservesWorkerAppearingAfterInventory(t *testing.T) {
	id := testRunID(t, "0123456789abcdef")
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(id)}
	lookup := repository.InspectionLookup{Found: true, Snapshot: inspectionSnapshot(id, true, backupCompletion)}
	inspection, inspectionPod := terminalInspection(t, "inspect-history", pvc.Name, id, inspectionResult(repository.InspectionRepositoryReadable, lookup, &lookup))
	client := fake.NewSimpleClientset(pvc, inspection, inspectionPod)
	dynamic := newDynamicClient()
	seedBackupArtifacts(t, client, dynamic, pvc, id, false)
	job, pod := workerFixture(t, resourceName("backup", pvc.Name, id), pvc.Name, run.OperationBackup, true, "result still needs to be read")
	appeared := false
	client.PrependReactor("get", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if appeared || action.(k8stesting.GetAction).GetName() != job.Name {
			return false, nil, nil
		}
		appeared = true
		if err := client.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), job, pvc.Namespace); err != nil {
			return true, nil, err
		}
		if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, pvc.Namespace); err != nil {
			return true, nil, err
		}
		return false, nil, nil
	})
	o := testOrchestratorWithDynamic(client, dynamic)
	if err := runCapturedWorkSet(t.Context(), o, pvc.Namespace); err == nil || !strings.Contains(err.Error(), "appeared during recovery") {
		t.Fatalf("late evidence was not reported: %v", err)
	}
	a := pvcForTest(t, client).Annotations
	if a[run.AnnotationCurrentRun] != string(id) || a[run.AnnotationLastBackupRun] != "" || jobCount(t, client, pvc.Namespace) != 1 {
		t.Fatalf("late worker result was bypassed: %v", a)
	}
	if _, err := client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(t.Context(), resourceName("clone", pvc.Name, id), metav1.GetOptions{}); err != nil {
		t.Fatalf("late worker lost its clone: %v", err)
	}
}
