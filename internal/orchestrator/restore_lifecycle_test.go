package orchestrator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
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

const (
	restoreSnapshotNewest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	restoreSnapshotExact  = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	restoreCompletedAt    = "2026-08-04T14:00:00Z"
)

func TestRestoreSelectionUsesOnlyInspectedCompleteSnapshots(t *testing.T) {
	for _, tc := range []struct {
		name      string
		requested string
		lookup    repository.InspectionLookup
		want      string
	}{
		{name: "default newest complete", lookup: restoreLookup(restoreSnapshotNewest), want: restoreSnapshotNewest},
		{name: "full ID rollback", requested: restoreSnapshotExact, lookup: restoreLookup(restoreSnapshotExact), want: restoreSnapshotExact},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			if tc.requested != "" {
				pvc.Annotations = map[string]string{run.AnnotationRestoreSnapshot: tc.requested}
			}
			result := restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), tc.requested, tc.lookup)
			inspection, pod := terminalRestoreInspection(t, "inspect", "data", tc.requested, result)
			client := fake.NewSimpleClientset(pvc, inspection, pod)
			o := restoreOrchestrator(client)
			o.ids = fixedIDs()
			runRestoreNamespace(t, o)

			worker := restoreWorker(t, client)
			if got := environmentValue(worker.Spec.Template.Spec.Containers[0].Env, "RESTIC_WORKER_SNAPSHOT"); got != tc.want {
				t.Fatalf("restore snapshot=%q, want %q", got, tc.want)
			}
			if worker.Spec.Template.Spec.Containers[0].Args[0] != "restore" || len(worker.Spec.Template.Spec.Volumes) != 2 {
				t.Fatalf("restore worker did not have the exact restore-only shape: %#v", worker.Spec.Template.Spec)
			}
		})
	}
}

func TestRestoreInspectionFailuresDoNotCreateWorker(t *testing.T) {
	for _, tc := range []struct {
		name      string
		result    repository.InspectionResult
		requested string
		message   string
	}{
		{name: "absent", result: restoreInspectionResult(repository.InspectionRepositoryAbsent, repository.InspectionLookup{}, "", repository.InspectionLookup{})},
		{name: "unreadable", result: restoreInspectionResult(repository.InspectionRepositoryError, repository.InspectionLookup{}, "", repository.InspectionLookup{}), message: "unreadable"},
		{name: "incomplete default", result: restoreInspectionResult(repository.InspectionRepositoryReadable, repository.InspectionLookup{}, "", repository.InspectionLookup{})},
		{name: "requested ID not found", requested: restoreSnapshotExact, result: restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), restoreSnapshotExact, repository.InspectionLookup{})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			if tc.requested != "" {
				pvc.Annotations = map[string]string{run.AnnotationRestoreSnapshot: tc.requested}
			}
			if tc.message != "" {
				tc.result.Error = tc.message
			}
			inspection, pod := terminalRestoreInspection(t, "inspect", "data", tc.requested, tc.result)
			client := fake.NewSimpleClientset(pvc, inspection, pod)
			o := restoreOrchestrator(client)
			if err := runRestoreNamespace(t, o); err == nil {
				t.Fatal("unsafe inspection result was accepted")
			}
			if jobCount(t, client, "apps") != 0 {
				t.Fatal("restore worker was created after failed inspection")
			}
		})
	}
}

func TestRestoreRejectsMalformedAndForeignInspectionEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, pod *corev1.Pod)
	}{
		{name: "malformed", mutate: func(_ *testing.T, pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].State.Terminated.Message = "not-json"
		}},
		{name: "foreign", mutate: func(t *testing.T, pod *corev1.Pod) {
			result := restoreInspectionResultForPVC("other", repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{})
			encoded, err := repository.EncodeInspectionResult(result)
			if err != nil {
				t.Fatal(err)
			}
			pod.Status.ContainerStatuses[0].State.Terminated.Message = string(encoded)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			inspection, pod := terminalRestoreInspection(t, "inspect", "data", "", restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
			tc.mutate(t, pod)
			client := fake.NewSimpleClientset(pvc, inspection, pod)
			o := restoreOrchestrator(client)
			if err := runRestoreNamespace(t, o); err == nil {
				t.Fatal("invalid inspection evidence was accepted")
			}
			if jobCount(t, client, "apps") != 1 {
				t.Fatal("uncertain inspection evidence was not retained")
			}
		})
	}
}

func TestRestoreCapacityIsRequiredBeforeAuthorizationButNotTerminalCleanup(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationRestoreAllowNonEmpty: "true"}
	inspection, inspectionPod := terminalRestoreInspection(t, "inspect", "data", "", restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
	busy, busyPod := workerFixture(t, "backup-busy", "other", run.OperationBackup, false, "")
	previousResult := restoreResult(testRunID(t, "0123456789abcdef"), false)
	encoded, err := run.Encode(previousResult)
	if err != nil {
		t.Fatal(err)
	}
	id := testRunID(t, "0123456789abcdef")
	previous, previousPod := workerFixture(t, resourceName("restore", "data", id), "data", run.OperationRestore, true, string(encoded))
	client := fake.NewSimpleClientset(pvc, inspection, inspectionPod, busy, busyPod, previous, previousPod)
	o := restoreOrchestrator(client)
	o.config.MaxWorkers = 1
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := runCapturedWorkSet(ctx, o, "apps"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v, want deadline while inventory-only worker holds capacity", err)
	}
	updated := pvcForTest(t, client)
	if updated.Annotations[run.AnnotationRestoreAllowNonEmpty] != "true" {
		t.Fatal("capacity exhaustion consumed restore authorization")
	}
	if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), previous.Name, metav1.GetOptions{}); err == nil {
		t.Fatal("capacity exhaustion prevented consumed terminal worker cleanup")
	}
	if jobCount(t, client, "apps") != 2 { // Busy worker plus terminal inspection retained until a reservation is available.
		t.Fatalf("jobs=%d, want busy worker and reserved terminal inspection", jobCount(t, client, "apps"))
	}
}

func TestRestoreTargetMountAndAuthorizationTransitions(t *testing.T) {
	for _, tc := range []struct {
		name              string
		annotations       map[string]string
		mount             bool
		listFailure       bool
		patchFailure      bool
		patchMismatch     bool
		wantErr           bool
		wantWorker        bool
		wantAuthorization string
		wantAllow         string
	}{
		{name: "empty target without authorization", wantWorker: true, wantAllow: "false"},
		{name: "non-empty authorization is consumed", annotations: map[string]string{run.AnnotationRestoreAllowNonEmpty: "true"}, wantWorker: true, wantAllow: "true"},
		{name: "invalid authorization", annotations: map[string]string{run.AnnotationRestoreAllowNonEmpty: "yes"}, wantErr: true},
		{name: "active target mount", annotations: map[string]string{run.AnnotationRestoreAllowNonEmpty: "true"}, mount: true, wantErr: true, wantAuthorization: "true"},
		{name: "uncertain target mount observation", annotations: map[string]string{run.AnnotationRestoreAllowNonEmpty: "true"}, listFailure: true, wantErr: true, wantAuthorization: "true"},
		{name: "authorization patch mismatch", annotations: map[string]string{run.AnnotationRestoreAllowNonEmpty: "true"}, patchMismatch: true, wantErr: true, wantAuthorization: "changed"},
		{name: "authorization patch failure", annotations: map[string]string{run.AnnotationRestoreAllowNonEmpty: "true"}, patchFailure: true, wantErr: true, wantAuthorization: "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = tc.annotations
			inspection, inspectionPod := terminalRestoreInspection(t, "inspect", "data", "", restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
			objects := []runtime.Object{pvc, inspection, inspectionPod}
			if tc.mount {
				objects = append(objects, mountingPod("apps", "target-user", "data"))
			}
			client := fake.NewSimpleClientset(objects...)
			newRun := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
			installTerminalWorkerCreate(t, client, restoreResult(newRun, true), true)
			if tc.listFailure {
				client.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
					if action.(k8stesting.ListAction).GetListRestrictions().Labels.String() == "" {
						return true, nil, errors.New("cannot list Pods")
					}
					return false, nil, nil
				})
			}
			if tc.patchFailure {
				client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("patch failed") })
			}
			if tc.patchMismatch {
				gets := 0
				client.PrependReactor("get", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
					gets++
					if gets == 2 { // refreshed PVC, then authorization's exact patch read.
						object, err := client.Tracker().Get(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), "apps", "data")
						if err != nil {
							return true, nil, err
						}
						changed := object.(*corev1.PersistentVolumeClaim).DeepCopy()
						changed.Annotations[run.AnnotationRestoreAllowNonEmpty] = "changed"
						if err := client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), changed, "apps"); err != nil {
							return true, nil, err
						}
					}
					return false, nil, nil
				})
			}
			o := restoreOrchestrator(client)
			o.ids = fixedIDs()
			err := runRestoreNamespace(t, o)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v", err)
			}
			worker, created := createdJob(t, client, "apps", resourceName("restore", "data", newRun))
			if created != tc.wantWorker {
				t.Fatalf("restore worker creation=%t, want %t", created, tc.wantWorker)
			}
			updated := pvcForTest(t, client)
			if tc.wantAuthorization == "true" && updated.Annotations[run.AnnotationRestoreAllowNonEmpty] != "true" {
				t.Fatal("authorization was consumed before a failed preflight")
			}
			if tc.wantAuthorization == "changed" && updated.Annotations[run.AnnotationRestoreAllowNonEmpty] != "changed" {
				t.Fatal("changed authorization was consumed")
			}
			if tc.wantWorker {
				if got := environmentValue(worker.Spec.Template.Spec.Containers[0].Env, "RESTIC_WORKER_ALLOW_NON_EMPTY"); got != tc.wantAllow {
					t.Fatalf("allow non-empty=%q, want %q", got, tc.wantAllow)
				}
				if _, found := updated.Annotations[run.AnnotationRestoreAllowNonEmpty]; found {
					t.Fatal("accepted authorization was not consumed exactly once")
				}
			}
		})
	}
}

func TestRestoreLeavesBackupControlAnnotationsUntouched(t *testing.T) {
	current := string(testRunID(t, "0123456789abcdef"))
	pvc := enabledPVC("apps", "data")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: current, run.AnnotationForceBackup: "true"}
	inspection, pod := terminalRestoreInspection(t, "inspect", "data", "", restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
	client := fake.NewSimpleClientset(pvc, inspection, pod)
	newRun := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	installTerminalWorkerCreate(t, client, restoreResult(newRun, true), true)
	o := restoreOrchestrator(client)
	o.ids = fixedIDs()
	runRestoreNamespace(t, o)
	updated := pvcForTest(t, client)
	if updated.Annotations[run.AnnotationCurrentRun] != current || updated.Annotations[run.AnnotationForceBackup] != "true" {
		t.Fatalf("restore-only changed backup control state: %#v", updated.Annotations)
	}
}

func TestRestoreReplacementAfterFailureRequiresFreshNonEmptyAuthorization(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	id := testRunID(t, "0123456789abcdef")
	failed, failedPod := workerFixture(t, resourceName("restore", "data", id), "data", run.OperationRestore, true, string(mustRestoreResult(t, false)))
	inspection, inspectionPod := terminalRestoreInspection(t, "inspect", "data", "", restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
	client := fake.NewSimpleClientset(pvc, failed, failedPod, inspection, inspectionPod)
	newRun := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	installTerminalWorkerCreate(t, client, restoreResult(newRun, true), true)
	o := restoreOrchestrator(client)
	o.ids = fixedIDs()
	if err := runRestoreNamespace(t, o); err == nil {
		t.Fatal("failed retained restore did not report an invocation failure")
	}
	worker, created := createdJob(t, client, "apps", resourceName("restore", "data", newRun))
	if !created {
		t.Fatal("replacement restore worker was not created")
	}
	if got := environmentValue(worker.Spec.Template.Spec.Containers[0].Env, "RESTIC_WORKER_ALLOW_NON_EMPTY"); got != "false" {
		t.Fatalf("replacement allowed non-empty target=%q; worker could bypass its pre-Restic empty-target check", got)
	}
}

func TestTerminalRestoreTransitionsPreserveEvidenceAndProjectOnlySuccess(t *testing.T) {
	for _, tc := range []struct {
		name            string
		result          string
		jobSucceeded    bool
		patchFailure    bool
		readbackFailure bool
		changeOverride  string
		override        string
		wantBaseline    bool
		wantOverride    string
		wantRetained    bool
		wantInvocation  bool
	}{
		{name: "success clears matching override", result: string(mustRestoreResult(t, true)), jobSucceeded: true, override: restoreSnapshotNewest, wantBaseline: true},
		{name: "job failure with strongest success result projects baseline", result: string(mustRestoreResult(t, true)), override: restoreSnapshotNewest, wantBaseline: true, wantInvocation: true},
		{name: "known restore failure projects no baseline", result: string(mustRestoreResult(t, false)), wantInvocation: true},
		{name: "partial restore failure projects no baseline", result: string(mustPartialRestoreResult(t)), wantInvocation: true},
		{name: "missing result is uncertain", jobSucceeded: true, wantRetained: true, wantInvocation: true},
		{name: "invalid result is uncertain", result: "not-json", jobSucceeded: true, wantRetained: true, wantInvocation: true},
		{name: "projection failure is uncertain", result: string(mustRestoreResult(t, true)), jobSucceeded: true, patchFailure: true, wantRetained: true, wantInvocation: true},
		{name: "projection readback failure is uncertain", result: string(mustRestoreResult(t, true)), jobSucceeded: true, readbackFailure: true, wantRetained: true, wantInvocation: true},
		{name: "nonmatching override is preserved", result: string(mustRestoreResult(t, true)), jobSucceeded: true, override: restoreSnapshotExact, wantBaseline: true, wantOverride: restoreSnapshotExact},
		{name: "changed override is preserved", result: string(mustRestoreResult(t, true)), jobSucceeded: true, override: restoreSnapshotNewest, changeOverride: restoreSnapshotExact, wantBaseline: true, wantOverride: restoreSnapshotExact},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			if tc.override != "" {
				pvc.Annotations = map[string]string{run.AnnotationRestoreSnapshot: tc.override}
			}
			id := testRunID(t, "0123456789abcdef")
			worker, pod := workerFixture(t, resourceName("restore", "data", id), "data", run.OperationRestore, true, tc.result)
			if tc.jobSucceeded {
				worker.Status.Failed, worker.Status.Succeeded = 0, 1
			}
			client := fake.NewSimpleClientset(pvc, worker, pod)
			if tc.patchFailure {
				client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("projection failed")
				})
			}
			if tc.readbackFailure {
				client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, pvc.DeepCopy(), nil
				})
			}
			if tc.changeOverride != "" {
				client.PrependReactor("get", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
					object, err := client.Tracker().Get(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), "apps", "data")
					if err != nil {
						return true, nil, err
					}
					changed := object.(*corev1.PersistentVolumeClaim).DeepCopy()
					changed.Annotations[run.AnnotationRestoreSnapshot] = tc.changeOverride
					if err := client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), changed, "apps"); err != nil {
						return true, nil, err
					}
					return false, nil, nil
				})
			}
			o := restoreOrchestrator(client)
			inv, inventoryErr := o.inventory(context.Background(), []string{"apps"})
			if inventoryErr != nil {
				t.Fatal(inventoryErr)
			}
			fresh := pvcForTest(t, client)
			_, err := o.reconcileTerminalWorkers(context.Background(), fresh, inv.byNamespace["apps"].workers)
			if (err != nil) != tc.wantInvocation {
				t.Fatalf("err=%v", err)
			}
			updated := pvcForTest(t, client)
			gotBaseline := updated.Annotations[run.AnnotationLastRestoreSnapshot] == restoreSnapshotNewest && updated.Annotations[run.AnnotationLastRestoreCompletedAt] == restoreCompletedAt
			if gotBaseline != tc.wantBaseline {
				t.Fatalf("restore baseline=%t, want %t: %#v", gotBaseline, tc.wantBaseline, updated.Annotations)
			}
			if updated.Annotations[run.AnnotationRestoreSnapshot] != tc.wantOverride {
				t.Fatalf("restore override=%q, want %q", updated.Annotations[run.AnnotationRestoreSnapshot], tc.wantOverride)
			}
			if tc.wantRetained {
				if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), worker.Name, metav1.GetOptions{}); err != nil {
					t.Fatalf("uncertain terminal restore was not retained: %v", err)
				}
			} else {
				if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), worker.Name, metav1.GetOptions{}); err == nil {
					t.Fatal("consumed terminal restore Job survived cleanup")
				}
				if _, err := client.CoreV1().Pods("apps").Get(context.Background(), pod.Name, metav1.GetOptions{}); err == nil {
					t.Fatal("consumed terminal restore Pod survived cleanup")
				}
			}
		})
	}
}

func TestRestoreContinuesIndependentPVCs(t *testing.T) {
	bad := enabledPVC("apps", "bad")
	bad.Annotations = map[string]string{run.AnnotationRestoreAllowNonEmpty: "invalid"}
	good := enabledPVC("apps", "good")
	badInspection, badPod := terminalRestoreInspection(t, "inspect-bad", "bad", "", restoreInspectionResultForPVC("bad", repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
	goodInspection, goodPod := terminalRestoreInspection(t, "inspect-good", "good", "", restoreInspectionResultForPVC("good", repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
	client := fake.NewSimpleClientset(bad, good, badInspection, badPod, goodInspection, goodPod)
	o := restoreOrchestrator(client)
	o.ids = fixedIDs()
	if err := runRestoreNamespace(t, o); err == nil {
		t.Fatal("invalid PVC did not report failure")
	}
	if jobCount(t, client, "apps") != 1 {
		t.Fatal("independent restore PVC did not receive a worker")
	}
}

func restoreOrchestrator(client *fake.Clientset) *Orchestrator {
	o := testOrchestrator(client)
	o.config.Mode = config.ModeRestoreOnly
	o.pollInterval = time.Millisecond
	return o
}

func runRestoreNamespace(t *testing.T, o *Orchestrator) error {
	t.Helper()
	return runCapturedWorkSet(context.Background(), o, "apps")
}

func restoreLookup(id string) repository.InspectionLookup {
	return repository.InspectionLookup{Found: true, Snapshot: repository.InspectionSnapshot{ID: id, RunID: restoreTestRunID, BackupComplete: true, Time: restoreCompletedAt}}
}

const restoreTestRunID run.ID = "20260804t120000.000000000z-0123456789abcdef"

func restoreInspectionResult(status repository.InspectionStatus, newest repository.InspectionLookup, requested string, requestedLookup repository.InspectionLookup) repository.InspectionResult {
	return restoreInspectionResultForPVC("data", status, newest, requested, requestedLookup)
}

func restoreInspectionResultForPVC(pvc string, status repository.InspectionStatus, newest repository.InspectionLookup, requested string, requestedLookup repository.InspectionLookup) repository.InspectionResult {
	ref, _ := repository.NewRepositoryRef("home", "apps", pvc)
	result := repository.InspectionResult{Version: repository.InspectionVersion, RunID: restoreTestRunID, Operation: run.OperationRestore, Repository: ref, Status: status, NewestComplete: newest}
	if requested != "" {
		lookup := requestedLookup
		result.RequestedSnapshot = &lookup
	}
	return result
}

func terminalRestoreInspection(t *testing.T, name, source, requested string, result repository.InspectionResult) (*batchv1.Job, *corev1.Pod) {
	t.Helper()
	job, pod := inspectionFixture(t, name, source, run.OperationRestore, true, "")
	ref, err := repository.NewRepositoryRef("home", "apps", source)
	if err != nil {
		t.Fatal(err)
	}
	request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: testRunID(t, "0123456789abcdef"), Operation: run.OperationRestore, Repository: ref, RequestedSnapshotID: requested}
	encodedRequest, err := restic.EncodeInspectionRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	setInspectionRequest(job, encodedRequest)
	result.RunID, result.Operation, result.Repository = request.RunID, request.Operation, request.Repository
	encodedResult, err := repository.EncodeInspectionResult(result)
	if err != nil {
		t.Fatal(err)
	}
	pod.Status.ContainerStatuses[0].State.Terminated.Message = string(encodedResult)
	return job, pod
}

func restoreWorker(t *testing.T, client *fake.Clientset) *batchv1.Job {
	t.Helper()
	jobs, err := client.BatchV1().Jobs("apps").List(context.Background(), metav1.ListOptions{})
	if err != nil || len(jobs.Items) != 1 {
		t.Fatalf("restore Jobs=%d err=%v", len(jobs.Items), err)
	}
	return &jobs.Items[0]
}

func mountingPod(namespace, name, claim string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}, Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "target", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim}}}}}}
}

func restoreResult(id run.ID, succeeded bool) run.Result {
	result := run.Result{Version: run.ResultVersion, RunID: id, Operation: run.OperationRestore, Restore: run.ComponentResult{Attempted: true, Succeeded: succeeded}}
	if succeeded {
		result.RestoreSnapshotID = restoreSnapshotNewest
		result.RestoreCompletedAt = restoreCompletedAt
	}
	return result
}

func mustRestoreResult(t *testing.T, succeeded bool) []byte {
	t.Helper()
	encoded, err := run.Encode(restoreResult(testRunID(t, "0123456789abcdef"), succeeded))
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func mustPartialRestoreResult(t *testing.T) []byte {
	t.Helper()
	encoded, err := run.Encode(run.Result{Version: run.ResultVersion, RunID: testRunID(t, "0123456789abcdef"), Operation: run.OperationRestore, Restore: run.ComponentResult{Attempted: true}})
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}
