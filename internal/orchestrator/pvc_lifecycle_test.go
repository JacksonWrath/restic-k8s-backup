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

func TestRunPVCCreatedInspectionProjectsBackupAndCleansResources(t *testing.T) {
	id := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	pvc := enabledPVC("apps", "data")
	client := fake.NewSimpleClientset(pvc)
	dynamic := newDynamicClient()
	o := testOrchestratorWithDynamic(client, dynamic)
	o.pollInterval = time.Millisecond
	o.ids = fixedIDs()
	markSnapshotsReady(dynamic)
	markPVCsBound(client)
	installTerminalWorkerCreate(t, client, backupWorkerResult(id, true, run.ComponentResult{}, run.ComponentResult{Attempted: true, Succeeded: true}), true)
	installBackupAbsentInspection(t, client)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := o.runPVC(ctx, pvcWork{pvc: pvc}); err != nil {
		t.Fatal(err)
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

func TestRunPVCReattachedInspectionProjectsRestoreAndCleansResources(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	result := restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{})
	inspection, inspectionPod := terminalRestoreInspection(t, "inspect-data", "data", "", result)
	client := fake.NewSimpleClientset(pvc, inspection, inspectionPod)
	o := restoreOrchestrator(client)
	o.ids = fixedIDs()
	id := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
	installTerminalWorkerCreate(t, client, restoreResult(id, true), true)

	if err := runPVCWithInventory(t, context.Background(), o, pvc); err != nil {
		t.Fatal(err)
	}
	updated := pvcForTest(t, client)
	if updated.Annotations[run.AnnotationLastRestoreSnapshot] != restoreSnapshotNewest {
		t.Fatalf("restore milestone was not projected: %#v", updated.Annotations)
	}
	if jobCount(t, client, "apps") != 0 {
		t.Fatal("inspection or restore worker survived resolved lifecycle")
	}
}

func TestRunPVCCancellationPreservesInspectionAndWorkerEvidence(t *testing.T) {
	t.Run("inspection zero pod", func(t *testing.T) {
		pvc := enabledPVC("apps", "data")
		job, _ := inspectionFixture(t, "inspect-data", pvc.Name, run.OperationBackup, false, "")
		client := fake.NewSimpleClientset(pvc, job)
		o := testOrchestrator(client)
		o.pollInterval = time.Minute
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client.PrependReactor("get", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == job.Name {
				cancel()
			}
			return false, nil, nil
		})

		if err := runPVCWithInventory(t, ctx, o, pvc); !errors.Is(err, context.Canceled) {
			t.Fatalf("runPVC error = %v, want cancellation during inspection", err)
		}
		if jobCount(t, client, "apps") != 1 {
			t.Fatal("cancelled inspection evidence was deleted")
		}
	})

	t.Run("worker zero pod", func(t *testing.T) {
		id := fullRunID(t, "20260804t140000.000000000z-1111111111111111")
		pvc := enabledPVC("apps", "data")
		inspection, inspectionPod := terminalRestoreInspection(t, "inspect-data", "data", "", restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
		client := fake.NewSimpleClientset(pvc, inspection, inspectionPod)
		installPendingWorkerCreate(t, client)
		o := restoreOrchestrator(client)
		o.ids = fixedIDs()
		o.pollInterval = time.Minute
		workerName := resourceName("restore", pvc.Name, id)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// Interrupt the first observation after dispatch, before a Pod exists.
		client.PrependReactor("get", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == workerName {
				cancel()
			}
			return false, nil, nil
		})

		if err := runPVCWithInventory(t, ctx, o, pvc); !errors.Is(err, context.Canceled) {
			t.Fatalf("runPVC error = %v, want cancellation after dispatch", err)
		}
		if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), workerName, metav1.GetOptions{}); err != nil {
			t.Fatalf("cancelled worker evidence was deleted: %v", err)
		}
	})
}

func TestRunPVCUncertainResultPreservesWorker(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	worker, pod := priorRestoreWorker(t, pvc, "not-json")
	client := fake.NewSimpleClientset(pvc, worker, pod)
	o := restoreOrchestrator(client)

	if err := runPVCWithInventory(t, context.Background(), o, pvc); !errors.Is(err, kube.ErrUnreadableWorkerResult) {
		t.Fatalf("runPVC error = %v, want unreadable worker result", err)
	}
	if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), worker.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("uncertain worker was deleted: %v", err)
	}
}

func TestRunPVCConclusiveInspectionRefusalCleansInspection(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	inspection, inspectionPod := terminalRestoreInspection(t, "inspect-data", "data", "", restoreInspectionResult(repository.InspectionRepositoryAbsent, repository.InspectionLookup{}, "", repository.InspectionLookup{}))
	client := fake.NewSimpleClientset(pvc, inspection, inspectionPod)
	o := restoreOrchestrator(client)

	if err := runPVCWithInventory(t, context.Background(), o, pvc); err == nil {
		t.Fatal("a missing repository must not authorize restore")
	}
	if jobCount(t, client, "apps") != 0 {
		t.Fatal("consumed inspection was retained after a conclusive policy failure")
	}
}

func TestRunPVCMutationFailuresPreserveRequests(t *testing.T) {
	t.Run("restore one-shot authorization patch", func(t *testing.T) {
		pvc := enabledPVC("apps", "data")
		pvc.Annotations = map[string]string{run.AnnotationRestoreAllowNonEmpty: "true"}
		inspection, pod := terminalRestoreInspection(t, "inspect-data", "data", "", restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{}))
		client := fake.NewSimpleClientset(pvc, inspection, pod)
		patchErr := errors.New("one-shot patch uncertain")
		client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, patchErr
		})
		o := restoreOrchestrator(client)

		if err := runPVCWithInventory(t, context.Background(), o, pvc); !errors.Is(err, patchErr) {
			t.Fatalf("runPVC error = %v, want failed authorization patch", err)
		}
		if jobCount(t, client, "apps") != 0 || pvcForTest(t, client).Annotations[run.AnnotationRestoreAllowNonEmpty] != "true" {
			t.Fatal("uncertain authorization consumed the request or dispatched a restore")
		}
	})

	t.Run("backup current-run milestone patch", func(t *testing.T) {
		current := testRunID(t, "0123456789abcdef")
		pvc := enabledPVC("apps", "data")
		pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
		lookup := repository.InspectionLookup{Found: true, Snapshot: inspectionSnapshot(current, true, oldCompletion)}
		inspection, pod := terminalInspection(t, "inspect-data", "data", current, inspectionResult(repository.InspectionRepositoryReadable, lookup, &lookup))
		client := fake.NewSimpleClientset(pvc, inspection, pod)
		patchErr := errors.New("current-run patch uncertain")
		client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, patchErr
		})
		o := testOrchestrator(client)
		o.pollInterval = time.Millisecond

		if err := runPVCWithInventory(t, context.Background(), o, pvc); !errors.Is(err, patchErr) {
			t.Fatalf("runPVC error = %v, want failed current-run patch", err)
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
		o := testOrchestrator(client) // Snapshot deletion needs a dynamic client.
		o.pollInterval = time.Millisecond

		if err := runPVCWithInventory(t, context.Background(), o, pvc); err == nil {
			t.Fatal("could not report successful cleanup without observing snapshots")
		}
		if pvcForTest(t, client).Annotations[run.AnnotationCurrentRun] != string(current) {
			t.Fatal("failed artifact cleanup removed recoverable current-run evidence")
		}
	})
}

func TestRunPVCKnownWorkerFailureCleansWorker(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	worker, pod := priorRestoreWorker(t, pvc, string(mustRestoreResult(t, false)))
	client := fake.NewSimpleClientset(pvc, worker, pod)
	o := restoreOrchestrator(client)

	if err := runPVCWithInventory(t, context.Background(), o, pvc); err == nil || !strings.Contains(err.Error(), "worker "+worker.Name+" failed") {
		t.Fatalf("runPVC error = %v, want terminal worker failure", err)
	}
	if jobCount(t, client, "apps") != 0 {
		t.Fatal("safely resolved failed worker survived cleanup")
	}
}

func runPVCWithInventory(t *testing.T, ctx context.Context, o *Orchestrator, pvc *corev1.PersistentVolumeClaim) error {
	t.Helper()
	inv, err := o.inventory(ctx, []string{pvc.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	workers, inspections := inv.workForPVC(pvc.Namespace, pvc.Name)
	return o.runPVC(ctx, pvcWork{pvc: pvc, workers: workers, inspections: inspections})
}

func priorRestoreWorker(t *testing.T, pvc *corev1.PersistentVolumeClaim, message string) (*batchv1.Job, *corev1.Pod) {
	t.Helper()
	id := testRunID(t, "0123456789abcdef")
	job, _ := workerFixture(t, resourceName("restore", pvc.Name, id), pvc.Name, run.OperationRestore, true, "")
	job.Spec.Template.Annotations = map[string]string{kube.RestoreTargetUIDAnnotation: string(pvc.UID)}
	return job, workerPod(job, true, message)
}

func installBackupAbsentInspection(t *testing.T, client *fake.Clientset) {
	t.Helper()
	client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job).DeepCopy()
		if job.Spec.Template.Spec.Containers[0].Args[0] != "inspect" {
			return false, nil, nil
		}
		request, err := inspectionRequestFromJob(job)
		if err != nil {
			return true, nil, err
		}
		result := repository.InspectionResult{
			Version: repository.InspectionVersion, RunID: request.RunID,
			Repository: request.Repository, Operation: request.Operation, Status: repository.InspectionRepositoryAbsent,
		}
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
