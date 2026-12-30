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
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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
	previous.Spec.Template.Annotations = map[string]string{kube.RestoreTargetUIDAnnotation: string(pvc.UID)}
	client := fake.NewSimpleClientset(pvc, inspection, inspectionPod, busy, busyPod, previous, previousPod)
	o := restoreOrchestrator(client)
	o.config.MaxWorkers = 1
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := runCapturedWorkSet(ctx, o, "apps"); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v, want retained failure without another restore attempt", err)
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

func TestReattachedFailedRestoreNeverDispatchesAReplacement(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	id := testRunID(t, "0123456789abcdef")
	failed, failedPod := workerFixture(t, resourceName("restore", "data", id), "data", run.OperationRestore, true, string(mustRestoreResult(t, false)))
	failed.Spec.Template.Annotations = map[string]string{kube.RestoreTargetUIDAnnotation: string(pvc.UID)}
	inspection, inspectionPod := terminalRestoreInspection(t, "inspect", "data", "", restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
	client := fake.NewSimpleClientset(pvc, failed, failedPod, inspection, inspectionPod)
	newRun := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	installTerminalWorkerCreate(t, client, restoreResult(newRun, true), true)
	o := restoreOrchestrator(client)
	o.ids = fixedIDs()
	if err := runRestoreNamespace(t, o); err == nil {
		t.Fatal("failed retained restore did not report an invocation failure")
	}
	if _, created := createdJob(t, client, "apps", resourceName("restore", "data", newRun)); created {
		t.Fatal("replacement restore worker created during reconciliation")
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
				pod.Status.Phase = corev1.PodSucceeded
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
			_, err := o.finishRestore(context.Background(), pvcWork{pvc: pvc}, inv.byNamespace["apps"].workers[0], false, true)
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

func TestRunRestoreAfterRecoveringBackup(t *testing.T) {
	for _, tc := range []struct {
		name            string
		staleInspection bool
	}{
		{name: "terminal backup"},
		{name: "terminal backup with stale restore inspection", staleInspection: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			backupID := testRunID(t, "0123456789abcdef")
			pvc.Annotations = map[string]string{
				run.AnnotationCurrentRun:           string(backupID),
				run.AnnotationRestoreSnapshot:      restoreSnapshotExact,
				run.AnnotationRestoreAllowNonEmpty: "true",
			}
			backupResult := backupWorkerResult(backupID, true, run.ComponentResult{}, run.ComponentResult{})
			encoded, err := run.Encode(backupResult)
			if err != nil {
				t.Fatal(err)
			}
			backup, pod := terminalBackupFixture(t, resourceName("backup", pvc.Name, backupID), backupID, string(encoded), false, false)
			backup.Status.Failed, backup.Status.Succeeded, pod.Status.Phase = 0, 1, corev1.PodSucceeded
			objects := []runtime.Object{runtimeSourceSecret(), pvc, backup, pod}
			if tc.staleInspection {
				stale := restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), restoreSnapshotExact, repository.InspectionLookup{})
				inspection, inspectionPod := terminalRestoreInspection(t, resourceName("inspect", pvc.Name, backupID), pvc.Name, restoreSnapshotExact, stale)
				objects = append(objects, inspection, inspectionPod)
			}
			client := fake.NewSimpleClientset(objects...)
			storage := newDynamicClient()
			seedBackupArtifacts(t, client, storage, pvc, backupID, false)
			o := runtimeOrchestrator(client, config.ModeRestoreOnly, pvc.Namespace)
			o.kube = kube.NewClient(client, storage)
			o.pollInterval = time.Millisecond
			restoreID := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
			result := restoreResult(restoreID, true)
			result.RestoreSnapshotID = restoreSnapshotExact
			installTerminalWorkerCreate(t, client, result, true)
			installRestoreInspectionResult(client, restoreSnapshotExact, ptr(restoreSnapshotExact))

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := o.Run(ctx); err != nil {
				t.Fatal(err)
			}
			if got := createdJobCommands(client); !slices.Equal(got, []string{"inspect", "restore"}) {
				t.Errorf("created Job commands = %v, want one fresh inspection and one restore", got)
			}
			if worker, created := createdJob(t, client, pvc.Namespace, resourceName("restore", pvc.Name, restoreID)); !created {
				t.Error("restore Job was not created")
			} else {
				env := worker.Spec.Template.Spec.Containers[0].Env
				if environmentValue(env, "RESTIC_WORKER_SNAPSHOT") != restoreSnapshotExact || environmentValue(env, "RESTIC_WORKER_ALLOW_NON_EMPTY") != "true" {
					t.Error("restored snapshot or overwrite authorization differs from request")
				}
			}
			a := pvcForTest(t, client).Annotations
			if a[run.AnnotationLastBackupRun] != string(backupID) || a[run.AnnotationLastBackupCompletedAt] != backupResult.BackupCompletedAt || a[run.AnnotationCurrentRun] != "" {
				t.Errorf("backup recovery did not project the exact backup milestone: %v", a)
			}
			if a[run.AnnotationLastRestoreSnapshot] != restoreSnapshotExact || a[run.AnnotationLastRestoreCompletedAt] != restoreCompletedAt || a[run.AnnotationRestoreSnapshot] != "" || a[run.AnnotationRestoreAllowNonEmpty] != "" {
				t.Errorf("restore did not project the requested snapshot and clear the consumed request: %v", a)
			}
			assertBackupArtifactsGone(t, client, storage, backupID)
			assertRestoreWorkGone(t, client, pvc.Namespace)
		})
	}
}

func TestRunRestoreAfterRecoveringRestore(t *testing.T) {
	for _, tc := range []struct {
		name, requested, newest, consent, wantPending string
		wantErr                                       bool
	}{
		{name: "different explicit ID", requested: restoreSnapshotExact, consent: "true", wantPending: restoreSnapshotExact, wantErr: true},
		{name: "same explicit ID", requested: restoreSnapshotNewest},
		{name: "same explicit ID with renewed consent", requested: restoreSnapshotNewest, consent: "true", wantPending: restoreSnapshotNewest, wantErr: true},
		{name: "newest matches", newest: restoreSnapshotNewest},
		{name: "newest differs", newest: restoreSnapshotExact, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{}
			if tc.requested != "" {
				pvc.Annotations[run.AnnotationRestoreSnapshot] = tc.requested
			}
			if tc.consent != "" {
				pvc.Annotations[run.AnnotationRestoreAllowNonEmpty] = tc.consent
			}
			worker, pod := successfulPriorRestoreWorker(t, pvc, pvc.UID)
			client := fake.NewSimpleClientset(runtimeSourceSecret(), pvc, worker, pod)
			if tc.newest != "" {
				installRestoreInspectionResult(client, tc.newest, ptr(""))
			}
			o := runtimeOrchestrator(client, config.ModeRestoreOnly, pvc.Namespace)
			o.pollInterval = time.Millisecond

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := o.Run(ctx)
			if errors.Is(err, context.DeadlineExceeded) || (err != nil) != tc.wantErr {
				t.Errorf("Run error = %v, want failure %t", err, tc.wantErr)
			}
			var wantCommands []string
			if tc.newest != "" {
				wantCommands = []string{"inspect"}
			}
			if got := createdJobCommands(client); !slices.Equal(got, wantCommands) {
				t.Errorf("created Job commands = %v, want %v", got, wantCommands)
			}
			a := pvcForTest(t, client).Annotations
			if a[run.AnnotationLastRestoreSnapshot] != restoreSnapshotNewest || a[run.AnnotationLastRestoreCompletedAt] != restoreCompletedAt {
				t.Errorf("recovery did not project the earlier restore: %v", a)
			}
			if a[run.AnnotationRestoreSnapshot] != tc.wantPending || a[run.AnnotationRestoreAllowNonEmpty] != tc.consent {
				t.Errorf("unexpected pending restore request: %v", a)
			}
			assertRestoreWorkGone(t, client, pvc.Namespace)
		})
	}
}

func TestRunRestoreInterruptedNewestComparisonCannotAuthorizeWriter(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	worker, pod := successfulPriorRestoreWorker(t, pvc, pvc.UID)
	client := fake.NewSimpleClientset(runtimeSourceSecret(), pvc, worker, pod)
	installRestoreInspectionResult(client, restoreSnapshotExact, ptr(""))
	compared := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	comparisonName := resourceName("inspect", pvc.Name, compared)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	interruptComparison := cancel
	client.PrependReactor("get", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if interruptComparison != nil && a.(k8stesting.GetAction).GetName() == comparisonName {
			interruptComparison()
			interruptComparison = nil
			return true, nil, context.Canceled
		}
		return false, nil, nil
	})
	o := runtimeOrchestrator(client, config.ModeRestoreOnly, pvc.Namespace)
	o.pollInterval = time.Millisecond
	if err := o.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted comparison error = %v, want cancellation", err)
	}
	if got := createdJobCommands(client); !slices.Equal(got, []string{"inspect"}) {
		t.Fatalf("created Job commands = %v, want the comparison inspection only", got)
	}
	assertEvidenceRetained := func() {
		t.Helper()
		for _, name := range []string{worker.Name, comparisonName} {
			if _, err := client.BatchV1().Jobs(pvc.Namespace).Get(context.Background(), name, metav1.GetOptions{}); err != nil {
				t.Fatalf("interruption did not preserve Job %s: %v", name, err)
			}
		}
	}
	assertEvidenceRetained()

	// Changing the request before replay cannot detach the comparison from
	// the Job that made it read-only, even if replay is interrupted too.
	live := pvcForTest(t, client)
	live.Annotations[run.AnnotationRestoreSnapshot] = restoreSnapshotExact
	live.Annotations[run.AnnotationRestoreAllowNonEmpty] = "true"
	if _, err := client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Update(context.Background(), live, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancelChangedRequest := context.WithTimeout(context.Background(), time.Second)
	defer cancelChangedRequest()
	interruptComparison = cancelChangedRequest
	if err := o.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted replay with a changed request error = %v, want cancellation", err)
	}
	assertEvidenceRetained()
	live = pvcForTest(t, client)
	if live.Annotations[run.AnnotationRestoreSnapshot] != restoreSnapshotExact || live.Annotations[run.AnnotationRestoreAllowNonEmpty] != "true" {
		t.Fatalf("interrupted replay consumed the changed request: %v", live.Annotations)
	}
	delete(live.Annotations, run.AnnotationRestoreSnapshot)
	delete(live.Annotations, run.AnnotationRestoreAllowNonEmpty)
	if _, err := client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Update(context.Background(), live, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	ctx, cancelReplay := context.WithTimeout(context.Background(), time.Second)
	defer cancelReplay()
	if err := o.Run(ctx); err == nil || !strings.Contains(err.Error(), "remains outstanding") {
		t.Errorf("replayed comparison error = %v, want outstanding request for the newer snapshot", err)
	}
	if got := createdJobCommands(client); slices.Contains(got, "restore") {
		t.Errorf("replaying a comparison authorized a writer: %v", got)
	}
	if snapshot := pvcForTest(t, client).Annotations[run.AnnotationLastRestoreSnapshot]; snapshot != restoreSnapshotNewest {
		t.Errorf("replayed comparison changed the restore milestone to %q", snapshot)
	}
	assertRestoreWorkGone(t, client, pvc.Namespace)
}

func TestRunRestoreRejectsUnprovedPriorRestoreTarget(t *testing.T) {
	for _, tc := range []struct {
		name string
		uid  types.UID
	}{
		{name: "unpinned"},
		{name: "replaced PVC", uid: "prior-pvc-uid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{run.AnnotationRestoreSnapshot: restoreSnapshotNewest, run.AnnotationRestoreAllowNonEmpty: "true"}
			worker, pod := successfulPriorRestoreWorker(t, pvc, tc.uid)
			client := fake.NewSimpleClientset(runtimeSourceSecret(), pvc, worker, pod)
			o := runtimeOrchestrator(client, config.ModeRestoreOnly, pvc.Namespace)
			o.pollInterval = time.Millisecond
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := o.Run(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Run error = %v, want unproved target identity", err)
			}
			if jobs := createdJobCommands(client); len(jobs) != 0 {
				t.Errorf("created Jobs for unresolved restore: %v", jobs)
			}
			a := pvcForTest(t, client).Annotations
			if a[run.AnnotationLastRestoreSnapshot] != "" || a[run.AnnotationLastRestoreCompletedAt] != "" || a[run.AnnotationRestoreSnapshot] != restoreSnapshotNewest || a[run.AnnotationRestoreAllowNonEmpty] != "true" {
				t.Errorf("unproved restore changed the baseline or request: %v", a)
			}
			if _, err := client.BatchV1().Jobs(pvc.Namespace).Get(ctx, worker.Name, metav1.GetOptions{}); err != nil {
				t.Errorf("unproved restore Job was lost: %v", err)
			}
			if _, err := client.CoreV1().Pods(pvc.Namespace).Get(ctx, pod.Name, metav1.GetOptions{}); err != nil {
				t.Errorf("unproved restore Pod was lost: %v", err)
			}
		})
	}
}

func TestRunRestoreDefersQueuedRequestChanges(t *testing.T) {
	for _, tc := range []struct {
		name, selected, allowed, changedKey, newValue string
	}{
		{name: "new selection", changedKey: run.AnnotationRestoreSnapshot, newValue: restoreSnapshotExact},
		{name: "different selection", selected: restoreSnapshotNewest, allowed: "true", changedKey: run.AnnotationRestoreSnapshot, newValue: restoreSnapshotExact},
		{name: "new consent", selected: restoreSnapshotNewest, changedKey: run.AnnotationRestoreAllowNonEmpty, newValue: "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := enabledPVC("apps", "data")
			pvc.Annotations = map[string]string{}
			if tc.selected != "" {
				pvc.Annotations[run.AnnotationRestoreSnapshot] = tc.selected
			}
			if tc.allowed != "" {
				pvc.Annotations[run.AnnotationRestoreAllowNonEmpty] = tc.allowed
			}
			changed := pvc.DeepCopy()
			changed.Annotations[tc.changedKey] = tc.newValue
			busy, _ := workerFixture(t, "busy-other-pvc", "other", run.OperationBackup, false, "")
			client := fake.NewSimpleClientset(runtimeSourceSecret(), pvc, busy)
			inventories := 0
			client.PrependReactor("list", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
				inventories++
				if inventories == 2 {
					// The first inventory held the only slot. Change the request
					// before the next inventory sees that slot become available.
					if err := client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), changed, pvc.Namespace); err != nil {
						return true, nil, err
					}
					if err := client.Tracker().Delete(batchv1.SchemeGroupVersion.WithResource("jobs"), busy.Namespace, busy.Name); err != nil {
						return true, nil, err
					}
				}
				return false, nil, nil
			})
			id := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
			result := restoreResult(id, true)
			result.RestoreSnapshotID = changed.Annotations[run.AnnotationRestoreSnapshot]
			installTerminalWorkerCreate(t, client, result, true)
			installRestoreInspectionResult(client, restoreSnapshotNewest, nil)
			o := runtimeOrchestrator(client, config.ModeRestoreOnly, pvc.Namespace)
			o.pollInterval = time.Millisecond
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := o.Run(ctx); err == nil || !strings.Contains(err.Error(), tc.changedKey+" changed") {
				t.Errorf("Run error = %v, want deferred %s change", err, tc.changedKey)
			}
			if got := createdJobCommands(client); slices.Contains(got, "restore") {
				t.Errorf("request changed while queued and still authorized a writer: %v", got)
			}
			if job, created := createdJob(t, client, pvc.Namespace, resourceName("inspect", pvc.Name, id)); created {
				request, err := inspectionRequestFromJob(job)
				if err != nil || request.RequestedSnapshotID != tc.selected {
					t.Errorf("inspection inspected the changed request: %q, %v", request.RequestedSnapshotID, err)
				}
			}
			a := pvcForTest(t, client).Annotations
			if a[run.AnnotationRestoreSnapshot] != changed.Annotations[run.AnnotationRestoreSnapshot] || a[run.AnnotationRestoreAllowNonEmpty] != changed.Annotations[run.AnnotationRestoreAllowNonEmpty] {
				t.Errorf("queued change was consumed: %v", a)
			}
			assertRestoreWorkGone(t, client, pvc.Namespace)
		})
	}
}

func successfulPriorRestoreWorker(t *testing.T, pvc *corev1.PersistentVolumeClaim, targetUID types.UID) (*batchv1.Job, *corev1.Pod) {
	t.Helper()
	id := testRunID(t, "0123456789abcdef")
	worker, _ := workerFixture(t, resourceName("restore", pvc.Name, id), pvc.Name, run.OperationRestore, true, "")
	if targetUID != "" {
		worker.Spec.Template.Annotations = map[string]string{kube.RestoreTargetUIDAnnotation: string(targetUID)}
	}
	worker.Status.Failed, worker.Status.Succeeded = 0, 1
	pod := workerPod(worker, true, string(mustRestoreResult(t, true)))
	pod.Status.Phase = corev1.PodSucceeded
	return worker, pod
}

func installRestoreInspectionResult(client *fake.Clientset, newest string, expectedRequest *string) {
	client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job).DeepCopy()
		if job.Spec.Template.Spec.Containers[0].Args[0] != "inspect" {
			return false, nil, nil
		}
		request, err := inspectionRequestFromJob(job)
		if err != nil {
			return true, nil, err
		}
		requested := request.RequestedSnapshotID
		if request.Operation != run.OperationRestore || (expectedRequest != nil && requested != *expectedRequest) {
			return true, nil, errors.New("created inspection did not ask for the restore selection")
		}
		var requestedLookup repository.InspectionLookup
		if requested != "" {
			requestedLookup = restoreLookup(requested)
		}
		result := restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(newest), requested, requestedLookup)
		result.RunID, result.Repository = request.RunID, request.Repository
		encoded, err := repository.EncodeInspectionResult(result)
		if err != nil {
			return true, nil, err
		}
		job.UID = types.UID(job.Name + "-uid")
		job.Status.Succeeded = 1
		pod := workerPod(job, true, string(encoded))
		pod.Status.Phase = corev1.PodSucceeded
		if err := client.Tracker().Add(job); err != nil {
			return true, nil, err
		}
		if err := client.Tracker().Add(pod); err != nil {
			return true, nil, err
		}
		return true, job, nil
	})
}

func createdJobCommands(client *fake.Clientset) []string {
	var commands []string
	for _, action := range client.Actions() {
		if action.Matches("create", "jobs") {
			job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
			commands = append(commands, job.Spec.Template.Spec.Containers[0].Args[0])
		}
	}
	return commands
}

func assertRestoreWorkGone(t *testing.T, client *fake.Clientset, namespace string) {
	t.Helper()
	if jobs := jobCount(t, client, namespace); jobs != 0 {
		t.Errorf("%d Jobs survived restore cleanup", jobs)
	}
	pods, err := client.CoreV1().Pods(namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil || len(pods.Items) != 0 {
		t.Errorf("Pods surviving restore cleanup = %v, err = %v", pods, err)
	}
}
