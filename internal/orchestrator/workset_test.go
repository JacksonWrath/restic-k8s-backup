package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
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

func TestWorkSetUncertainInventoryOnlyInspectionHoldsCapacity(t *testing.T) {
	inspection, pod := inspectionFixture(t, "inspect-disabled", "disabled", run.OperationBackup, true, "invalid result")
	client := fake.NewSimpleClientset(inspection, pod, enabledPVC("apps", "data"))
	o := testOrchestrator(client)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := runCapturedWorkSet(ctx, o, "apps")
	if err == nil || !errors.Is(err, errNoWorkerSlot) || !strings.Contains(err.Error(), "apps/inspect-disabled") || !strings.Contains(err.Error(), "apps/data") {
		t.Fatalf("expected retained inspection evidence and a blocked PVC, got %v", err)
	}
	if jobs := jobCount(t, client, "apps"); jobs != 1 {
		t.Fatalf("expected only the unresolved inspection to survive, got %d Jobs", jobs)
	}
	for _, action := range client.Actions() {
		if action.Matches("create", "jobs") || action.Matches("delete", "jobs") {
			t.Fatalf("unexpected Job mutation: %v", action)
		}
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
	started := make(chan *batchv1.Job, len(pvcs))
	installControlledWorkSetJobsWithCreated(t, client, func(job *batchv1.Job) (bool, bool, string, error) {
		switch job.Spec.Template.Spec.Containers[0].Args[0] {
		case "inspect":
			return true, true, absentInspectionMessage(job), nil
		case "backup":
			if job.Labels[run.LabelSourcePVC] != "data-c" {
				return false, false, "", nil
			}
			return true, true, backupMessage(job, true), nil
		default:
			return false, false, "", fmt.Errorf("unexpected worker argument")
		}
	}, func(job *batchv1.Job) {
		if job.Spec.Template.Spec.Containers[0].Args[0] == "backup" {
			started <- job
		}
	})
	items, _, err := o.captureWorkSet(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- o.runWorkSet(ctx, []string{"apps"}, items) }()
	workers := make(map[string]*batchv1.Job, 2)
	for range 2 {
		select {
		case job := <-started:
			workers[job.Labels[run.LabelSourcePVC]] = job
		case err := <-done:
			t.Fatalf("work set exited before filling available slots: %v", err)
		case <-ctx.Done():
			t.Fatal("did not fill both available slots")
		}
	}
	a, b := workers["data-a"], workers["data-b"]
	if a == nil || b == nil {
		t.Fatalf("first worker wave was %v, expected A and B", workers)
	}
	pod, err := client.CoreV1().Pods("apps").Get(ctx, b.Name+"-pod", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	markWorkerTerminal(t, client, b, pod, backupMessage(b, true), true)
	select {
	case job := <-started:
		active, err := client.BatchV1().Jobs("apps").Get(ctx, a.Name, metav1.GetOptions{})
		if job.Labels[run.LabelSourcePVC] != "data-c" || err != nil || active.Status.Active == 0 {
			t.Fatalf("expected C with A still active, got PVC %q, A=%#v error=%v", job.Labels[run.LabelSourcePVC], active, err)
		}
	case err := <-done:
		t.Fatalf("work set exited before dispatching C: %v", err)
	case <-ctx.Done():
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

func TestWorkSetRefusesDispatchWhenActiveWorkAppearsDuringRecovery(t *testing.T) {
	pvc := enabledPVC("apps", "data")
	id := testRunID(t, "0123456789abcdef")
	worker, pod := workerFixture(t, resourceName("backup", pvc.Name, id), pvc.Name, run.OperationBackup, false, "")
	client := fake.NewSimpleClientset(pvc)
	o := testOrchestrator(client)
	installed := false
	client.PrependReactor("get", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if !installed && action.(k8stesting.GetAction).GetName() == pvc.Name {
			installed = true
			if err := client.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), worker, worker.Namespace); err != nil {
				return true, nil, err
			}
			if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, pod.Namespace); err != nil {
				return true, nil, err
			}
		}
		return false, nil, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := runCapturedWorkSet(ctx, o, "apps"); err == nil || !strings.Contains(err.Error(), "active managed work prevents new dispatch") {
		t.Fatalf("expected late active Job to prevent dispatch, got %v", err)
	}
	for _, action := range client.Actions() {
		if action.Matches("create", "jobs") || action.Matches("delete", "jobs") {
			t.Fatalf("unexpected Job mutation: %v", action)
		}
	}
}

func TestWorkSetFailureReservations(t *testing.T) {
	for _, tc := range []struct {
		name       string
		limit      int
		retainBad  bool
		finishGood bool
	}{
		{name: "safely resolved worker failure releases its slot", limit: 1, finishGood: true},
		{name: "uncertain inspection holds the only slot", limit: 1, retainBad: true},
		{name: "uncertain inspection leaves a spare slot", limit: 2, retainBad: true, finishGood: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad, good := enabledPVC("apps", "bad"), enabledPVC("apps", "good")
			client := fake.NewSimpleClientset(bad, good)
			dynamic := newDynamicClient()
			o := testOrchestratorWithDynamic(client, dynamic)
			o.pollInterval, o.ids = time.Millisecond, fixedIDs()
			o.config.MaxWorkers = tc.limit
			o.config.RecordBackupProblems = true
			markPVCsBound(client)
			markSnapshotsReady(dynamic)
			installControlledWorkSetJobs(t, client, func(job *batchv1.Job) (bool, bool, string, error) {
				if job.Spec.Template.Spec.Containers[0].Args[0] == "inspect" {
					if tc.retainBad && job.Labels[run.LabelSourcePVC] == "bad" {
						return true, true, "not-json", nil
					}
					return true, true, absentInspectionMessage(job), nil
				}
				failed := job.Labels[run.LabelSourcePVC] == "bad" && !tc.retainBad
				return true, !failed, backupMessage(job, !failed), nil
			})
			items, _, err := o.captureWorkSet(context.Background(), []string{"apps"})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			workErr := o.runWorkSet(ctx, []string{"apps"}, items)
			if workErr == nil {
				t.Fatal("independent failure did not contribute to aggregate error")
			}
			if ctx.Err() != nil || (!tc.finishGood && !strings.Contains(workErr.Error(), "apps/good")) {
				t.Fatalf("scheduler did not report the queued PVC without timing out: %v", workErr)
			}
			updatedGood, err := client.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), "good", metav1.GetOptions{})
			if err != nil || (updatedGood.Annotations[run.AnnotationLastBackupRun] != "") != tc.finishGood {
				t.Fatalf("independent good PVC completion: PVC %v, expected completion %t, error %v", updatedGood, tc.finishGood, err)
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
				jobs, err := client.BatchV1().Jobs("apps").List(context.Background(), metav1.ListOptions{})
				if err != nil || len(jobs.Items) != 1 || jobs.Items[0].Labels[run.LabelSourcePVC] != "bad" {
					t.Fatalf("blocked inspection evidence was not retained: jobs=%v error=%v", jobs, err)
				}
			} else if jobs := jobCount(t, client, "apps"); jobs != 0 {
				t.Fatalf("safely resolved failure retained %d Jobs", jobs)
			} else {
				assertProblems(t, updatedBad, run.ID(updatedBad.Annotations[run.AnnotationCurrentRun]), run.ProblemBackupFailed)
			}
		})
	}
}

func TestWorkSetReducedLimitQueuesVerificationUntilCapacityIsAvailable(t *testing.T) {
	o, client := retryFixture(t, true)
	o.config.MaxWorkers, o.ids = 1, fixedIDs()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var firstWorkers []*batchv1.Job
	claims := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
	jobs := batchv1.SchemeGroupVersion.WithResource("jobs")
	for _, name := range []string{"data", "other"} {
		pvc := enabledPVC("apps", name)
		id, err := o.ids.New()
		if err != nil {
			t.Fatal(err)
		}
		pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(id), run.AnnotationRestoreCapacity: "8Mi"}
		if name == "data" {
			err = client.Tracker().Update(claims, pvc, pvc.Namespace)
		} else {
			err = client.Tracker().Create(claims, pvc, pvc.Namespace)
		}
		if err != nil {
			t.Fatal(err)
		}
		state, err := o.parseBackupState(pvc)
		if err != nil {
			t.Fatal(err)
		}
		if err := o.createBackup(ctx, pvc, id, true, state); err != nil {
			t.Fatal(err)
		}
		job, err := client.BatchV1().Jobs(pvc.Namespace).Get(ctx, resourceName("backup", name, id), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		firstWorkers = append(firstWorkers, job)
		active := job.DeepCopy()
		active.Status = batchv1.JobStatus{Active: 1}
		if err := client.Tracker().Update(jobs, active, pvc.Namespace); err != nil {
			t.Fatal(err)
		}
	}
	observed := make(chan struct{}, len(firstWorkers))
	pending := map[string]bool{firstWorkers[0].Name: true, firstWorkers[1].Name: true}
	client.PrependReactor("get", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		name := action.(k8stesting.GetAction).GetName()
		if pending[name] {
			delete(pending, name)
			observed <- struct{}{}
		}
		return false, nil, nil
	})
	client.ClearActions()
	done := make(chan error, 1)
	go func() { done <- runCapturedWorkSet(ctx, o, "apps") }()
	for range firstWorkers {
		select {
		case <-observed:
		case <-ctx.Done():
			t.Fatal("excess active worker was never reattached")
		}
	}
	finish := func(job *batchv1.Job) {
		if err := client.Tracker().Update(jobs, job, job.Namespace); err != nil {
			t.Fatal(err)
		}
	}
	finish(firstWorkers[0])
	for pvcForTest(t, client).Annotations[run.AnnotationVerificationRetry] == "" && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if ctx.Err() != nil {
		t.Fatal("first worker was not projected while the other was still active")
	}
	for _, action := range client.Actions() {
		if action.Matches("create", "jobs") {
			t.Fatal("started a new Job while an observed worker occupied all capacity")
		}
	}
	finish(firstWorkers[1])
	if err := <-done; err == nil || ctx.Err() != nil {
		t.Fatalf("expected both workers to finish with their original capacity warnings: %v", err)
	}
	var order []string
	for _, action := range client.Actions() {
		if action.Matches("create", "jobs") {
			job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
			if job.Spec.Template.Spec.Containers[0].Args[0] != restic.VerifyRetryCommand {
				t.Fatalf("unexpected new Job %s", job.Name)
			}
			order = append(order, job.Labels[run.LabelSourcePVC])
		}
	}
	if (!sameStrings(order, []string{"other", "data"}) && !sameStrings(order, []string{"data", "other"})) || jobCount(t, client, "apps") != 0 {
		t.Fatalf("verification continuations = %v, expected one per PVC and no surviving Jobs", order)
	}
	for _, name := range order {
		pvc, err := client.CoreV1().PersistentVolumeClaims("apps").Get(ctx, name, metav1.GetOptions{})
		if err != nil || pvc.Annotations[run.AnnotationLastVerificationCompletedAt] != backupCompletion || pvc.Annotations[run.AnnotationVerificationRetry] != "" {
			t.Fatalf("verification was not projected and retired for %s: PVC %v, error %v", name, pvc, err)
		}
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
	if err := client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), updatedPod, updatedPod.Namespace); err != nil {
		t.Fatal(err)
	}
	if err := client.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), updatedJob, updatedJob.Namespace); err != nil {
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
	if err := client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), updatedPod, updatedPod.Namespace); err != nil {
		t.Fatal(err)
	}
	if err := client.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), updatedJob, updatedJob.Namespace); err != nil {
		t.Fatal(err)
	}
}
