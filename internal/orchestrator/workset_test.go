package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sync"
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

func TestWorkSetMaxOneDrainsThreeDuePVCsInDeterministicOrder(t *testing.T) {
	pvcs := []*corev1.PersistentVolumeClaim{
		enabledPVC("apps", "data-c"),
		enabledPVC("apps", "data-a"),
		enabledPVC("apps", "data-b"),
	}
	objects := make([]runtime.Object, 0, len(pvcs))
	for _, pvc := range pvcs {
		objects = append(objects, pvc)
	}
	client := fake.NewSimpleClientset(objects...)
	dynamic := newDynamicClient()
	o := testOrchestratorWithDynamic(client, dynamic)
	o.pollInterval = time.Millisecond
	o.ids = fixedIDs()
	markPVCsBound(client)
	markSnapshotsReady(dynamic)

	var lock sync.Mutex
	var workers []string
	installTerminalWorkSetJobs(t, client, func(job *batchv1.Job) {
		if job.Spec.Template.Spec.Containers[0].Args[0] == "backup" {
			lock.Lock()
			workers = append(workers, job.Labels[run.LabelSourcePVC])
			lock.Unlock()
		}
	})

	items, represented, err := o.captureWorkSet(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	if len(represented) != 1 || len(items) != 3 {
		t.Fatalf("captured work set = %#v, namespaces=%v", items, represented)
	}
	if err := o.runWorkSet(context.Background(), []string{"apps"}, items); err != nil {
		t.Fatal(err)
	}
	want := []string{"data-a", "data-b", "data-c"}
	if !sameStrings(workers, want) {
		t.Fatalf("backup dispatch order=%v, want %v", workers, want)
	}
	for _, name := range want {
		pvc, err := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), name, metav1.GetOptions{})
		if err != nil || pvc.Annotations[run.AnnotationLastBackupRun] == "" {
			t.Fatalf("%s was not projected: pvc=%#v err=%v", name, pvc, err)
		}
	}
}

func TestWorkSetNotDuePVCDoesNotCreateInspection(t *testing.T) {
	pvc := enabledPVC("apps", "not-due")
	pvc.Annotations = map[string]string{
		run.AnnotationLastBackupRun:         string(testRunID(t, "0123456789abcdef")),
		run.AnnotationLastBackupCompletedAt: recentCompletion,
	}
	client := fake.NewSimpleClientset(pvc)
	o := testOrchestrator(client)
	o.now = func() time.Time { return time.Date(2026, 8, 4, 14, 0, 0, 0, time.UTC) }
	items, _, err := o.captureWorkSet(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.runWorkSet(context.Background(), []string{"apps"}, items); err != nil {
		t.Fatal(err)
	}
	if jobs := jobCount(t, client, "apps"); jobs != 0 {
		t.Fatalf("not-due PVC created %d inspection or worker Jobs", jobs)
	}
}

func TestEmptyWorkSetConsumesTerminalInventoryOnlyInspection(t *testing.T) {
	job, pod := inspectionFixture(t, "inspect-disabled", "disabled", run.OperationBackup, true, "")
	client := fake.NewSimpleClientset(job, pod)
	o := testOrchestrator(client)
	if err := o.runWorkSet(context.Background(), []string{"apps"}, nil); err != nil {
		t.Fatal(err)
	}
	if jobs := jobCount(t, client, "apps"); jobs != 0 {
		t.Fatalf("terminal inventory-only inspection survived empty work set: %d Jobs", jobs)
	}
}

func TestWorkSetMaxTwoRefillsFreedSlotBeforeSlowWorkerCompletes(t *testing.T) {
	pvcs := []*corev1.PersistentVolumeClaim{enabledPVC("apps", "data-a"), enabledPVC("apps", "data-b"), enabledPVC("apps", "data-c")}
	objects := make([]runtime.Object, 0, len(pvcs))
	for _, pvc := range pvcs {
		objects = append(objects, pvc)
	}
	client := fake.NewSimpleClientset(objects...)
	dynamic := newDynamicClient()
	o := testOrchestratorWithDynamic(client, dynamic)
	o.config.MaxWorkers = 2
	o.pollInterval = time.Millisecond
	o.ids = fixedIDs()
	markPVCsBound(client)
	markSnapshotsReady(dynamic)
	startedC := make(chan struct{}, 1)
	installControlledWorkSetJobs(t, client, func(job *batchv1.Job) (bool, bool, string, error) {
		switch job.Spec.Template.Spec.Containers[0].Args[0] {
		case "inspect":
			return true, true, absentInspectionMessage(job), nil
		case "backup":
			if job.Labels[run.LabelSourcePVC] == "data-a" {
				return false, false, "", nil // keep A active while B frees a slot.
			}
			if job.Labels[run.LabelSourcePVC] == "data-c" {
				startedC <- struct{}{}
			}
			return true, true, backupMessage(job, true), nil
		default:
			return false, false, "", fmt.Errorf("unexpected worker argument")
		}
	})
	items, _, err := o.captureWorkSet(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- o.runWorkSet(ctx, []string{"apps"}, items) }()
	select {
	case <-startedC:
		jobs, err := client.BatchV1().Jobs("apps").Get(context.Background(), resourceName("backup", "data-a", testRunID(t, "1111111111111111")), metav1.GetOptions{})
		if err != nil || jobs.Status.Active == 0 {
			t.Fatalf("slow A was not still active when C was dispatched: job=%#v err=%v", jobs, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("C was not dispatched after B freed one slot")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled work set error=%v", err)
	}
}

func TestWorkSetConsumesActiveInspectionThatBecomesTerminal(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	inspection, pod := inspectionFixture(t, "inspect-active", "data", run.OperationBackup, false, "")
	inspection.CreationTimestamp = metav1.NewTime(time.Now())
	inspection.Status.Active = 1
	client := fake.NewSimpleClientset(pvc, inspection, pod)
	dynamic := newDynamicClient()
	o := testOrchestratorWithDynamic(client, dynamic)
	o.pollInterval = time.Millisecond
	o.ids = fixedIDs()
	markPVCsBound(client)
	markSnapshotsReady(dynamic)
	installControlledWorkSetJobs(t, client, func(job *batchv1.Job) (bool, bool, string, error) {
		if job.Spec.Template.Spec.Containers[0].Args[0] != "backup" {
			return false, false, "", fmt.Errorf("unexpected created Job")
		}
		return true, true, backupMessage(job, true), nil
	})

	observed := make(chan struct{}, 1)
	client.PrependReactor("get", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		get := action.(k8stesting.GetAction)
		if get.GetName() == inspection.Name {
			select {
			case observed <- struct{}{}:
			default:
			}
		}
		return false, nil, nil
	})
	items, _, err := o.captureWorkSet(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- o.runWorkSet(context.Background(), []string{"apps"}, items) }()
	select {
	case <-observed:
	case <-time.After(time.Second):
		t.Fatal("active inspection was not reattached")
	}
	markInspectionTerminal(t, client, inspection, pod, absentInspectionMessage(inspection))
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if jobs := jobCount(t, client, "apps"); jobs != 0 {
		t.Fatalf("active-to-terminal inspection or its worker survived: %d Jobs", jobs)
	}
	if pvcForTest(t, client).Annotations[run.AnnotationLastBackupRun] == "" {
		t.Fatal("worker result after active inspection was not projected")
	}
}

func TestWorkSetWaitsForInventoryOnlyActiveWorkThenDispatchesEnabledPVC(t *testing.T) {
	busy, busyPod := workerFixture(t, "backup-disabled", "disabled", run.OperationBackup, false, "")
	pvc := enabledPVC("apps", "data")
	client := fake.NewSimpleClientset(busy, busyPod, pvc)
	dynamic := newDynamicClient()
	o := testOrchestratorWithDynamic(client, dynamic)
	o.pollInterval = time.Millisecond
	o.ids = fixedIDs()
	markPVCsBound(client)
	markSnapshotsReady(dynamic)
	started := make(chan struct{}, 1)
	installControlledWorkSetJobs(t, client, func(job *batchv1.Job) (bool, bool, string, error) {
		if job.Labels[run.LabelSourcePVC] != "data" {
			return false, false, "", fmt.Errorf("inventory-only source was adopted")
		}
		started <- struct{}{}
		if job.Spec.Template.Spec.Containers[0].Args[0] == "inspect" {
			return true, true, absentInspectionMessage(job), nil
		}
		return true, true, backupMessage(job, true), nil
	})
	items, _, err := o.captureWorkSet(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- o.runWorkSet(context.Background(), []string{"apps"}, items) }()
	select {
	case <-started:
		t.Fatal("enabled PVC dispatched while disabled source occupied capacity")
	case <-time.After(20 * time.Millisecond):
	}
	markWorkerTerminal(t, client, busy, busyPod, backupMessage(busy, false), false)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("enabled PVC did not dispatch after inventory-only work became terminal")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), busy.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("inventory-only terminal worker was adopted or deleted: %v", err)
	}
}

func TestWorkSetSafelyResolvedAndBlockedFailuresDoNotStopIndependentPVC(t *testing.T) {
	for _, tc := range []struct {
		name           string
		inspectMessage func(*batchv1.Job) string
		badWorkerOK    bool
		retainBad      bool
	}{
		{name: "safely resolved worker failure", inspectMessage: absentInspectionMessage, retainBad: false},
		{name: "blocked inspection evidence", inspectMessage: func(job *batchv1.Job) string {
			if job.Labels[run.LabelSourcePVC] == "bad" {
				return "not-json"
			}
			return absentInspectionMessage(job)
		}, retainBad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad, good := enabledPVC("apps", "bad"), enabledPVC("apps", "good")
			client := fake.NewSimpleClientset(bad, good)
			dynamic := newDynamicClient()
			o := testOrchestratorWithDynamic(client, dynamic)
			o.pollInterval, o.ids = time.Millisecond, fixedIDs()
			o.config.RecordBackupProblems = true
			markPVCsBound(client)
			markSnapshotsReady(dynamic)
			installControlledWorkSetJobs(t, client, func(job *batchv1.Job) (bool, bool, string, error) {
				if job.Spec.Template.Spec.Containers[0].Args[0] == "inspect" {
					return true, true, tc.inspectMessage(job), nil
				}
				failed := job.Labels[run.LabelSourcePVC] == "bad" && !tc.retainBad
				return true, !failed, backupMessage(job, !failed), nil
			})
			items, _, err := o.captureWorkSet(context.Background(), []string{"apps"})
			if err != nil {
				t.Fatal(err)
			}
			if err := o.runWorkSet(context.Background(), []string{"apps"}, items); err == nil {
				t.Fatal("independent failure did not contribute to aggregate error")
			}
			updatedGood, err := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), "good", metav1.GetOptions{})
			if err != nil || updatedGood.Annotations[run.AnnotationLastBackupRun] == "" {
				t.Fatal("independent good PVC did not finish")
			}
			if _, ok := updatedGood.Annotations[run.AnnotationBackupProblems]; ok {
				t.Fatal("problem leaked to independent PVC")
			}
			updatedBad, err := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), "bad", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if tc.retainBad {
				assertProblems(t, updatedBad, "", run.ProblemRepositoryInspectionFailed)
				if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), resourceName("inspect", "bad", testRunID(t, "1111111111111111")), metav1.GetOptions{}); err != nil {
					t.Fatalf("blocked inspection evidence was not retained: %v", err)
				}
			} else if jobs := jobCount(t, client, "apps"); jobs != 0 {
				t.Fatalf("safely resolved failure retained %d Jobs", jobs)
			} else {
				assertProblems(t, updatedBad, run.ID(updatedBad.Annotations[run.AnnotationCurrentRun]), run.ProblemBackupFailed)
			}
		})
	}
}

func TestWorkSetCancellationPreservesActiveChildEvidence(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	client := fake.NewSimpleClientset(pvc)
	o := testOrchestrator(client)
	o.pollInterval, o.ids = time.Millisecond, fixedIDs()
	created := make(chan string, 1)
	installControlledWorkSetJobsWithCreated(t, client, func(job *batchv1.Job) (bool, bool, string, error) {
		return false, false, "", nil
	}, func(job *batchv1.Job) {
		created <- job.Name
	})
	items, _, err := o.captureWorkSet(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- o.runWorkSet(ctx, []string{"apps"}, items) }()
	var name string
	select {
	case name = <-created:
	case <-time.After(time.Second):
		t.Fatal("inspection was not created")
	}
	job, err := client.BatchV1().Jobs("apps").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get active inspection before cancellation: %v", err)
	}
	pod, err := client.CoreV1().Pods("apps").Get(context.Background(), name+"-pod", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get active inspection Pod before cancellation: %v", err)
	}
	owner := metav1.GetControllerOf(pod)
	if owner == nil || owner.Name != job.Name || owner.UID != job.UID {
		t.Fatalf("active inspection fixture has mismatched ownership: Job UID=%q owner=%#v", job.UID, owner)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation error=%v", err)
	}
	if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), name, metav1.GetOptions{}); err != nil {
		t.Fatalf("cancelled child evidence was deleted: %v", err)
	}
}

// installTerminalWorkSetJobs models the Job and Pod evidence produced by
// workers so tests exercise the real wait, milestone, and cleanup paths.
func installTerminalWorkSetJobs(t *testing.T, client *fake.Clientset, observed func(*batchv1.Job)) {
	t.Helper()
	client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job).DeepCopy()
		job.UID = types.UID(job.Name + "-uid")
		job.CreationTimestamp = metav1.NewTime(time.Now())
		job.Status.Succeeded = 1
		var message string
		switch job.Spec.Template.Spec.Containers[0].Args[0] {
		case "inspect":
			message = absentInspectionMessage(job)
		case "backup":
			message = backupMessage(job, true)
		default:
			return true, nil, nil
		}
		pod := workerPod(job, true, message)
		pod.Status.Phase = corev1.PodSucceeded
		if err := client.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), job, job.Namespace); err != nil {
			return true, nil, err
		}
		if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, pod.Namespace); err != nil {
			return true, nil, err
		}
		observed(job)
		return true, job, nil
	})
}

func sameStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for index := range got {
		if got[index] != want[index] {
			return false
		}
	}
	return true
}

// installControlledWorkSetJobs creates exact Job/Pod pairs, either terminal
// or active, so supervisor tests exercise the production inventory and
// wait paths without replacing the scheduler.
func installControlledWorkSetJobs(t *testing.T, client *fake.Clientset, decide func(*batchv1.Job) (terminal, succeeded bool, message string, err error)) {
	t.Helper()
	installControlledWorkSetJobsWithCreated(t, client, decide, nil)
}

func installControlledWorkSetJobsWithCreated(t *testing.T, client *fake.Clientset, decide func(*batchv1.Job) (terminal, succeeded bool, message string, err error), created func(*batchv1.Job)) {
	t.Helper()
	client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job).DeepCopy()
		job.UID = types.UID(job.Name + "-uid")
		job.CreationTimestamp = metav1.NewTime(time.Now())
		terminal, succeeded, message, err := decide(job)
		if err != nil {
			return true, nil, err
		}
		if terminal {
			if succeeded {
				job.Status.Succeeded = 1
			} else {
				job.Status.Failed = 1
			}
		} else {
			job.Status.Active = 1
		}
		pod := workerPod(job, terminal, message)
		pod.UID = types.UID(job.Name + "-pod-uid")
		if terminal && !succeeded {
			job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: batchv1.JobReasonBackoffLimitExceeded}}
			pod.Status.ContainerStatuses[0].State.Terminated.ExitCode = 1
		}
		if terminal && succeeded {
			pod.Status.Phase = corev1.PodSucceeded
		}
		if err := client.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), job, job.Namespace); err != nil {
			return true, nil, err
		}
		if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, pod.Namespace); err != nil {
			return true, nil, err
		}
		if created != nil {
			created(job)
		}
		return true, job, nil
	})
}

func absentInspectionMessage(job *batchv1.Job) string {
	request, err := inspectionRequestFromJob(job)
	if err != nil {
		panic(err)
	}
	result := repository.InspectionResult{Version: repository.InspectionVersion, RunID: request.RunID, Operation: request.Operation, Repository: request.Repository, Status: repository.InspectionRepositoryAbsent}
	if request.CurrentRunID != "" {
		result.CurrentRun = &repository.InspectionLookup{}
	}
	encoded, err := repository.EncodeInspectionResult(result)
	if err != nil {
		panic(err)
	}
	return string(encoded)
}

func backupMessage(job *batchv1.Job, succeeded bool) string {
	id, err := run.ParseID(job.Labels[run.LabelRunID])
	if err != nil {
		panic(err)
	}
	outcome := func(name string) run.ComponentResult {
		due := succeeded && environmentValue(job.Spec.Template.Spec.Containers[0].Env, name) == "true"
		return run.ComponentResult{Attempted: due, Succeeded: due}
	}
	encoded, err := run.Encode(backupWorkerResult(id, succeeded, outcome("RESTIC_WORKER_VERIFY"), outcome("RESTIC_WORKER_PRUNE")))
	if err != nil {
		panic(err)
	}
	return string(encoded)
}

func markInspectionTerminal(t *testing.T, client *fake.Clientset, job *batchv1.Job, pod *corev1.Pod, message string) {
	t.Helper()
	updatedJob := job.DeepCopy()
	updatedJob.Status.Active, updatedJob.Status.Succeeded = 0, 1
	updatedPod := pod.DeepCopy()
	updatedPod.Status.Phase = corev1.PodSucceeded
	updatedPod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: kube.WorkerContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: message}}}}
	if err := client.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), updatedJob, updatedJob.Namespace); err != nil {
		t.Fatal(err)
	}
	if err := client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), updatedPod, updatedPod.Namespace); err != nil {
		t.Fatal(err)
	}
}

func markWorkerTerminal(t *testing.T, client *fake.Clientset, job *batchv1.Job, pod *corev1.Pod, message string, succeeded bool) {
	t.Helper()
	updatedJob := job.DeepCopy()
	updatedJob.Status.Active = 0
	if succeeded {
		updatedJob.Status.Succeeded = 1
	} else {
		updatedJob.Status.Failed = 1
	}
	updatedPod := pod.DeepCopy()
	if succeeded {
		updatedPod.Status.Phase = corev1.PodSucceeded
	} else {
		updatedPod.Status.Phase = corev1.PodFailed
	}
	updatedPod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: kube.WorkerContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: message}}}}
	if err := client.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), updatedJob, updatedJob.Namespace); err != nil {
		t.Fatal(err)
	}
	if err := client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), updatedPod, updatedPod.Namespace); err != nil {
		t.Fatal(err)
	}
}
