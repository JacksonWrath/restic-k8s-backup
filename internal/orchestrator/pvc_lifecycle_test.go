package orchestrator

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestPVCLifecycleRunsCreatedInspectionThroughBackupProjectionAndCleanup(t *testing.T) {
	id := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	pvc := enabledPVC("apps", "data")
	inspection, inspectionPod := terminalInspection(t, "inspect-data", "data", "", inspectionResult(repository.InspectionRepositoryAbsent, repository.InspectionLookup{}, nil))
	client := fake.NewSimpleClientset(pvc)
	dynamic := newDynamicClient()
	o := testOrchestratorWithDynamic(client, dynamic)
	o.pollInterval = time.Millisecond
	o.ids = fixedIDs()
	markSnapshotsReady(dynamic)
	markPVCsBound(client)
	installTerminalWorkerCreate(t, client, backupWorkerResult(id, true, run.ComponentResult{}, run.ComponentResult{Attempted: true, Succeeded: true}), true)
	installTerminalInspectionCreate(t, client, inspection, inspectionPod)

	request, err := inspectionRequestFromJob(inspection)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := o.inspectionSpec("apps", inspection.Name, kube.ManagedIdentity{Instance: "home", RunID: request.RunID, SourcePVC: "data", Operation: run.OperationBackup}, request)
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := o.runPVCLifecycle(context.Background(), pvc, pvcLifecyclePlan{
		Inspection: &pvcInspectionReservation{Spec: spec},
		AuthorizeWorker: func(ctx context.Context, got repository.InspectionResult) (pvcWorkerAuthorization, error) {
			return o.authorizeBackupWorker(ctx, pvc, got, true)
		},
	})
	if err != nil || outcome.State != pvcLifecycleSucceeded {
		t.Fatalf("outcome=%#v err=%v", outcome, err)
	}
	updated := pvcForTest(t, client)
	if updated.Annotations[run.AnnotationLastBackupRun] != string(id) || updated.Annotations[run.AnnotationCurrentRun] != "" {
		t.Fatalf("backup milestone was not projected: %#v", updated.Annotations)
	}
	if jobCount(t, client, "apps") != 0 {
		t.Fatal("inspection or worker survived resolved lifecycle")
	}
	assertBackupArtifactsGone(t, client, dynamic, id)
}

func TestPVCLifecycleRunsReattachedInspectionThroughRestoreProjectionAndCleanup(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	result := restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{})
	inspection, inspectionPod := terminalRestoreInspection(t, "inspect-data", "data", "", result)
	client := fake.NewSimpleClientset(pvc, inspection, inspectionPod)
	o := restoreOrchestrator(client)
	o.pollInterval = time.Millisecond
	o.ids = fixedIDs()
	id := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	installTerminalWorkerCreate(t, client, restoreResult(id, true), true)

	request, err := inspectionRequestFromJob(inspection)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := o.inspectionSpec("apps", inspection.Name, kube.ManagedIdentity{Instance: "home", RunID: request.RunID, SourcePVC: "data", Operation: run.OperationRestore}, request)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := repository.NewRepositoryRef("home", "apps", "data")
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := o.runPVCLifecycle(context.Background(), pvc, pvcLifecyclePlan{
		Inspection: &pvcInspectionReservation{Spec: spec, Source: pvcInspectionReattached},
		AuthorizeWorker: func(ctx context.Context, got repository.InspectionResult) (pvcWorkerAuthorization, error) {
			return o.authorizeRestoreWorker(ctx, pvc, ref, "", got)
		},
	})
	if err != nil || outcome.State != pvcLifecycleSucceeded {
		t.Fatalf("outcome=%#v err=%v", outcome, err)
	}
	updated := pvcForTest(t, client)
	if updated.Annotations[run.AnnotationLastRestoreSnapshot] != restoreSnapshotNewest {
		t.Fatalf("restore milestone was not projected: %#v", updated.Annotations)
	}
	if jobCount(t, client, "apps") != 0 {
		t.Fatal("inspection or restore worker survived resolved lifecycle")
	}
}

func TestPVCLifecycleCancellationPreservesInspectionAndWorkerEvidence(t *testing.T) {
	t.Run("inspection zero pod", func(t *testing.T) {
		id := testRunID(t, "0123456789abcdef")
		ref, err := repository.NewRepositoryRef("home", "apps", "data")
		if err != nil {
			t.Fatal(err)
		}
		request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: id, Operation: run.OperationBackup, Repository: ref}
		spec := mustInspectionSpec(t, "inspect-data", kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: "data", Operation: run.OperationBackup}, request)
		job, err := kube.BuildInspectionJob(spec)
		if err != nil {
			t.Fatal(err)
		}
		job.UID = types.UID("inspect-uid")
		job.CreationTimestamp = metav1.NewTime(time.Now())
		client := fake.NewSimpleClientset(enabledPVC("apps", "data"), job)
		o := testOrchestrator(client)
		o.pollInterval = time.Minute
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		outcome, err := o.runPVCLifecycle(ctx, enabledPVC("apps", "data"), pvcLifecyclePlan{Inspection: &pvcInspectionReservation{Spec: spec}, AuthorizeWorker: func(context.Context, repository.InspectionResult) (pvcWorkerAuthorization, error) {
			return pvcWorkerAuthorization{}, nil
		}})
		if err == nil || outcome.State != pvcLifecycleBlocked {
			t.Fatalf("outcome=%#v err=%v", outcome, err)
		}
		if jobCount(t, client, "apps") != 1 {
			t.Fatal("cancelled inspection evidence was deleted")
		}
	})

	t.Run("worker zero pod", func(t *testing.T) {
		id := testRunID(t, "1111111111111111")
		pvc := enabledPVC("apps", "data")
		inspection, inspectionPod := terminalRestoreInspection(t, "inspect-data", "data", "", restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
		client := fake.NewSimpleClientset(pvc, inspection, inspectionPod)
		installPendingWorkerCreate(t, client)
		o := restoreOrchestrator(client)
		o.pollInterval = time.Minute
		request, err := inspectionRequestFromJob(inspection)
		if err != nil {
			t.Fatal(err)
		}
		spec := mustInspectionSpec(t, inspection.Name, kube.ManagedIdentity{Instance: "home", RunID: request.RunID, SourcePVC: "data", Operation: run.OperationRestore}, request)
		worker := kube.WorkerSpec{Name: resourceName("restore", "data", id), Namespace: "apps", Identity: kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: "data", Operation: run.OperationRestore}, Image: "example/repo:v1", Args: []string{"restore"}, ActiveDeadline: time.Minute, TargetPVCName: "data"}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// Exercise interruption after dispatch, before the first Pod exists.
		client.PrependReactor("get", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == worker.Name {
				cancel()
			}
			return false, nil, nil
		})
		outcome, err := o.runPVCLifecycle(ctx, pvc, pvcLifecyclePlan{Inspection: &pvcInspectionReservation{Spec: spec}, AuthorizeWorker: func(context.Context, repository.InspectionResult) (pvcWorkerAuthorization, error) {
			return pvcWorkerAuthorization{Worker: &worker}, nil
		}})
		if err == nil || outcome.State != pvcLifecycleBlocked {
			t.Fatalf("outcome=%#v err=%v", outcome, err)
		}
		if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), worker.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("cancelled worker evidence was deleted: %v", err)
		}
	})
}

func TestPVCLifecycleUncertainResultPreservesWorker(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	id := testRunID(t, "0123456789abcdef")
	worker, pod := reattachedRestoreWorker(t, "restore-data", id, "not-json")
	client := fake.NewSimpleClientset(pvc, worker, pod)
	o := restoreOrchestrator(client)
	o.pollInterval = time.Millisecond
	identity := kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: "data", Operation: run.OperationRestore}
	// The independently rebuilt contract is validated before result handling.
	reattached := kube.ReattachedWorkerSpec{Name: worker.Name, Namespace: "apps", Identity: identity, Image: "example/repo:v1", ActiveDeadline: time.Minute, TargetPVCName: "data"}
	outcome, err := o.runPVCLifecycle(context.Background(), pvc, pvcLifecyclePlan{ReattachedWorker: &kube.ManagedWorker{Job: worker, Identity: identity, Terminal: true}, ReattachedSpec: &reattached})
	if err == nil || outcome.State != pvcLifecycleBlocked {
		t.Fatalf("outcome=%#v err=%v", outcome, err)
	}
	if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), worker.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("uncertain worker was deleted: %v", err)
	}
}

func TestPVCLifecycleInspectionPolicyFailureIsSafelyFailed(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	inspection, inspectionPod := terminalRestoreInspection(t, "inspect-data", "data", "", restoreInspectionResult(repository.InspectionRepositoryAbsent, repository.InspectionLookup{}, "", repository.InspectionLookup{}))
	client := fake.NewSimpleClientset(pvc, inspection, inspectionPod)
	o := restoreOrchestrator(client)
	o.pollInterval = time.Millisecond
	request, err := inspectionRequestFromJob(inspection)
	if err != nil {
		t.Fatal(err)
	}
	spec := mustInspectionSpec(t, inspection.Name, kube.ManagedIdentity{Instance: "home", RunID: request.RunID, SourcePVC: "data", Operation: run.OperationRestore}, request)
	ref, err := repository.NewRepositoryRef("home", "apps", "data")
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := o.runPVCLifecycle(context.Background(), pvc, pvcLifecyclePlan{Inspection: &pvcInspectionReservation{Spec: spec, Source: pvcInspectionReattached}, AuthorizeWorker: func(ctx context.Context, result repository.InspectionResult) (pvcWorkerAuthorization, error) {
		return o.authorizeRestoreWorker(ctx, pvc, ref, "", result)
	}})
	if err == nil || outcome.State != pvcLifecycleSafelyFailed {
		t.Fatalf("outcome=%#v err=%v", outcome, err)
	}
	if jobCount(t, client, "apps") != 0 {
		t.Fatal("consumed inspection was retained after a conclusive policy failure")
	}
}

func TestPVCLifecycleMutableAuthorizationFailuresRemainBlocked(t *testing.T) {
	t.Run("restore one-shot authorization patch", func(t *testing.T) {
		pvc := enabledPVC("apps", "data")
		pvc.Annotations = map[string]string{run.AnnotationRestoreAllowNonEmpty: "true"}
		inspection, pod := terminalRestoreInspection(t, "inspect-data", "data", "", restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
		client := fake.NewSimpleClientset(pvc, inspection, pod)
		client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("one-shot patch uncertain")
		})
		o := restoreOrchestrator(client)
		o.pollInterval = time.Millisecond
		request, err := inspectionRequestFromJob(inspection)
		if err != nil {
			t.Fatal(err)
		}
		spec := mustInspectionSpec(t, inspection.Name, kube.ManagedIdentity{Instance: "home", RunID: request.RunID, SourcePVC: "data", Operation: run.OperationRestore}, request)
		ref, err := repository.NewRepositoryRef("home", "apps", "data")
		if err != nil {
			t.Fatal(err)
		}
		outcome, err := o.runPVCLifecycle(context.Background(), pvc, pvcLifecyclePlan{Inspection: &pvcInspectionReservation{Spec: spec, Source: pvcInspectionReattached}, AuthorizeWorker: func(ctx context.Context, result repository.InspectionResult) (pvcWorkerAuthorization, error) {
			return o.authorizeRestoreWorker(ctx, pvc, ref, "", result)
		}})
		if err == nil || outcome.State != pvcLifecycleBlocked {
			t.Fatalf("outcome=%#v err=%v", outcome, err)
		}
		if jobCount(t, client, "apps") != 0 || pvcForTest(t, client).Annotations[run.AnnotationRestoreAllowNonEmpty] != "true" {
			t.Fatal("uncertain one-shot authorization was treated as safely resolved")
		}
	})

	t.Run("backup current-run milestone patch", func(t *testing.T) {
		current := testRunID(t, "0123456789abcdef")
		pvc := enabledPVC("apps", "data")
		pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
		lookup := repository.InspectionLookup{Found: true, Snapshot: inspectionSnapshot(current, true, oldCompletion)}
		inspection, pod := terminalInspection(t, "inspect-data", "data", current, inspectionResult(repository.InspectionRepositoryReadable, lookup, &lookup))
		client := fake.NewSimpleClientset(pvc, inspection, pod)
		client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("current-run patch uncertain")
		})
		o := testOrchestrator(client)
		o.pollInterval = time.Millisecond
		request, err := inspectionRequestFromJob(inspection)
		if err != nil {
			t.Fatal(err)
		}
		spec := mustInspectionSpec(t, inspection.Name, kube.ManagedIdentity{Instance: "home", RunID: request.RunID, SourcePVC: "data", Operation: run.OperationBackup}, request)
		outcome, err := o.runPVCLifecycle(context.Background(), pvc, pvcLifecyclePlan{Inspection: &pvcInspectionReservation{Spec: spec, Source: pvcInspectionReattached}, AuthorizeWorker: func(ctx context.Context, result repository.InspectionResult) (pvcWorkerAuthorization, error) {
			return o.authorizeBackupWorker(ctx, pvc, result, true)
		}})
		if err == nil || outcome.State != pvcLifecycleBlocked {
			t.Fatalf("outcome=%#v err=%v", outcome, err)
		}
		if pvcForTest(t, client).Annotations[run.AnnotationCurrentRun] != string(current) {
			t.Fatal("failed current-run milestone patch was treated as projected")
		}
	})

	t.Run("backup current-run artifact cleanup", func(t *testing.T) {
		current := testRunID(t, "0123456789abcdef")
		pvc := enabledPVC("apps", "data")
		pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
		inspection, pod := terminalInspection(t, "inspect-data", "data", current, inspectionResult(repository.InspectionRepositoryReadable, repository.InspectionLookup{}, &repository.InspectionLookup{}))
		client := fake.NewSimpleClientset(pvc, inspection, pod)
		o := testOrchestrator(client) // nil dynamic client makes artifact cleanup uncertain.
		o.pollInterval = time.Millisecond
		request, err := inspectionRequestFromJob(inspection)
		if err != nil {
			t.Fatal(err)
		}
		spec := mustInspectionSpec(t, inspection.Name, kube.ManagedIdentity{Instance: "home", RunID: request.RunID, SourcePVC: "data", Operation: run.OperationBackup}, request)
		outcome, err := o.runPVCLifecycle(context.Background(), pvc, pvcLifecyclePlan{Inspection: &pvcInspectionReservation{Spec: spec, Source: pvcInspectionReattached}, AuthorizeWorker: func(ctx context.Context, result repository.InspectionResult) (pvcWorkerAuthorization, error) {
			return o.authorizeBackupWorker(ctx, pvc, result, true)
		}})
		if err == nil || outcome.State != pvcLifecycleBlocked {
			t.Fatalf("outcome=%#v err=%v", outcome, err)
		}
		if pvcForTest(t, client).Annotations[run.AnnotationCurrentRun] != string(current) {
			t.Fatal("failed artifact cleanup removed recoverable current-run evidence")
		}
	})
}

func mustInspectionSpec(t *testing.T, name string, identity kube.ManagedIdentity, request repository.InspectionRequest) kube.InspectionJobSpec {
	t.Helper()
	o := testOrchestrator(fake.NewSimpleClientset())
	spec, err := o.inspectionSpec("apps", name, identity, request)
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

func installTerminalWorkerCreate(t *testing.T, client *fake.Clientset, result run.Result, succeeded bool) {
	t.Helper()
	encoded, err := run.Encode(result)
	if err != nil {
		t.Fatal(err)
	}
	client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job).DeepCopy()
		job.UID = types.UID(job.Name + "-uid")
		if succeeded {
			job.Status.Succeeded = 1
		} else {
			job.Status.Failed = 1
		}
		pod := workerPod(job, true, string(encoded))
		pod.Status.Phase = corev1.PodSucceeded
		if err := client.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), job, job.Namespace); err != nil {
			return true, nil, err
		}
		if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, pod.Namespace); err != nil {
			return true, nil, err
		}
		return true, job, nil
	})
}

func installTerminalInspectionCreate(t *testing.T, client *fake.Clientset, inspection *batchv1.Job, pod *corev1.Pod) {
	t.Helper()
	client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		created := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
		if created.Name != inspection.Name {
			return false, nil, nil
		}
		job := inspection.DeepCopy()
		controlledPod := pod.DeepCopy()
		if err := client.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), job, job.Namespace); err != nil {
			return true, nil, err
		}
		if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), controlledPod, controlledPod.Namespace); err != nil {
			return true, nil, err
		}
		return true, job, nil
	})
}

func installPendingWorkerCreate(t *testing.T, client *fake.Clientset) {
	t.Helper()
	client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job).DeepCopy()
		job.UID = types.UID(job.Name + "-uid")
		job.CreationTimestamp = metav1.NewTime(time.Now())
		if err := client.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), job, job.Namespace); err != nil {
			return true, nil, err
		}
		return true, job, nil
	})
}

func reattachedRestoreWorker(t *testing.T, name string, id run.ID, message string) (*batchv1.Job, *corev1.Pod) {
	t.Helper()
	ref, err := repository.NewRepositoryRef("home", "apps", "data")
	if err != nil {
		t.Fatal(err)
	}
	identity := kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: "data", Operation: run.OperationRestore}
	job, err := kube.BuildWorkerJob(kube.WorkerSpec{Name: name, Namespace: "apps", Identity: identity, Image: "example/repo:v1", Args: []string{"restore"}, Env: restoreWorkerEnv(ref, id, restoreSnapshotNewest, false), ActiveDeadline: time.Minute, TargetPVCName: "data"})
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID(name + "-uid")
	job.Status.Failed = 1
	return job, workerPod(job, true, message)
}

func TestPVCLifecycleKnownWorkerFailureIsResolved(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	id := testRunID(t, "0123456789abcdef")
	result := restoreResult(id, false)
	encoded, err := run.Encode(result)
	if err != nil {
		t.Fatal(err)
	}
	worker, pod := reattachedRestoreWorker(t, "restore-data", id, string(encoded))
	client := fake.NewSimpleClientset(pvc, worker, pod)
	o := restoreOrchestrator(client)
	o.pollInterval = time.Millisecond
	identity := kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: "data", Operation: run.OperationRestore}
	reattached := kube.ReattachedWorkerSpec{Name: worker.Name, Namespace: "apps", Identity: identity, Image: "example/repo:v1", ActiveDeadline: time.Minute, TargetPVCName: "data"}
	outcome, err := o.runPVCLifecycle(context.Background(), pvc, pvcLifecyclePlan{ReattachedWorker: &kube.ManagedWorker{Job: worker, Identity: identity, Terminal: true}, ReattachedSpec: &reattached})
	if err == nil || outcome.State != pvcLifecycleSafelyFailed || !strings.Contains(outcome.Message, "failed") {
		t.Fatalf("outcome=%#v err=%v", outcome, err)
	}
	if jobCount(t, client, "apps") != 0 {
		t.Fatal("safely resolved failed worker was not cleaned")
	}
}
