package kube

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func verificationWorker(t *testing.T, retry bool) (WorkerSpec, *batchv1.Job, *corev1.Pod) {
	t.Helper()
	spec := waitWorkerSpec(t)
	spec.VerificationPVCName = "first"
	spec.CapacityContext = `{"source":"source-uid","configured":"64Mi"}`
	envNamed(spec.Env, "RESTIC_WORKER_VERIFY").Value = "true"
	result := run.Result{
		Version: run.ResultVersion, RunID: spec.Identity.RunID, Operation: run.OperationBackup,
		Backup:            run.ComponentResult{Attempted: true, Succeeded: true},
		BackupSnapshotID:  strings.Repeat("a", run.FullSnapshotIDLength),
		BackupCompletedAt: "2026-08-04T12:00:00Z",
		Verification:      run.ComponentResult{Attempted: true},
		ErrorCode:         run.RestoreTargetENOSPC, Error: "restore target exhausted",
	}
	if retry {
		spec.Name, spec.Args, spec.VerificationPVCName = "retry", []string{"verify-retry"}, "second"
		spec.CapacityContext = ""
		spec.Env = append(spec.Env[:2:2],
			corev1.EnvVar{Name: "RESTIC_WORKER_SNAPSHOT", Value: result.BackupSnapshotID},
			corev1.EnvVar{Name: "RESTIC_WORKER_BACKUP_COMPLETED_AT", Value: result.BackupCompletedAt},
		)
		spec.Env = append(spec.Env, waitWorkerSpec(t).Env[3:]...)
		envNamed(spec.Env, "RESTIC_WORKER_VERIFY").Value = "true"
	}
	job, pod := failedCapacityWorker(t, spec, result)
	return spec, job, pod
}

func failedCapacityWorker(t *testing.T, spec WorkerSpec, result run.Result) (*batchv1.Job, *corev1.Pod) {
	t.Helper()
	job := waitJob(t, func() (*batchv1.Job, error) { return BuildWorkerJob(spec) })
	job.Status.Failed = 1
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: batchv1.JobReasonBackoffLimitExceeded}}
	pod := controlledWorkerPod("worker-pod", job)
	pod.Status.Phase = corev1.PodFailed
	encoded, err := run.Encode(result)
	if err != nil {
		t.Fatal(err)
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: WorkerContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: string(encoded), Reason: "Error", ExitCode: 1}}}}
	return job, pod
}

func TestReattachedVerificationContextRequiresInitialVerificationWorker(t *testing.T) {
	spec, job, pod := verificationWorker(t, false)
	attach := ReattachedWorkerSpec{
		Name: spec.Name, Namespace: spec.Namespace, Identity: spec.Identity,
		Image: spec.Image, ActiveDeadline: spec.ActiveDeadline, ClonePVCName: spec.ClonePVCName,
		VerificationPVCName: spec.VerificationPVCName, VerificationPVCOptional: true,
	}
	observe := func(job *batchv1.Job) (ManagedWorker, error) {
		worker, _, err := NewClient(fake.NewSimpleClientset(job, pod), nil).WaitForReattachedManagedWorker(context.Background(), attach, time.Millisecond)
		return worker, err
	}
	observed, err := observe(job)
	if err != nil || observed.PodUID != pod.UID || observed.Job.Spec.Template.Annotations[VerificationContextAnnotation] != spec.CapacityContext {
		t.Fatalf("observed verification = %+v, %v", observed, err)
	}
	attach.JobUID = "old"
	if _, err := observe(job); err == nil {
		t.Fatal("reattached to a replacement Job")
	}
	attach.JobUID = job.UID
	changed := job.DeepCopy()
	changed.Spec.Template.Annotations["other"] = "arbitrary"
	if _, err := observe(changed); err == nil {
		t.Fatal("reattached with extra template annotation")
	}
	plain := waitJob(t, func() (*batchv1.Job, error) { return BuildWorkerJob(waitWorkerSpec(t)) })
	plain.Spec.Template.Annotations = job.Spec.Template.Annotations
	plain.Status = job.Status
	if _, err := observe(plain); err == nil {
		t.Fatal("accepted verification context without verification mount")
	}
	spec.CapacityContext = "not JSON"
	if _, err := BuildWorkerJob(spec); err == nil {
		t.Fatal("accepted invalid context")
	}
}

func TestVerifyRetryInventoryAndExactContract(t *testing.T) {
	ctx := context.Background()
	spec, job, pod := verificationWorker(t, true)
	client := NewClient(fake.NewSimpleClientset(job, pod), nil)
	inventory, err := client.ListManagedWork(ctx, spec.Namespace, WorkerSelector{Instance: spec.Identity.Instance})
	if err != nil || len(inventory.Workers) != 1 || inventory.Workers[0].Identity != spec.Identity || len(inventory.Inspections) != 0 {
		t.Fatalf("retry inventory = %+v, %v", inventory, err)
	}
	created, err := client.CreateWorker(ctx, spec)
	if err != nil || created.UID != job.UID {
		t.Fatalf("reconcile existing retry Job = %v, %v", created, err)
	}
	spec.JobUID = job.UID
	if _, _, err := client.WaitForManagedWorker(ctx, spec, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if _, err := NewClient(fake.NewSimpleClientset(), nil).CreateWorker(ctx, spec); err == nil {
		t.Fatal("created replacement for pinned Job")
	}
	for name, change := range map[string]func(*batchv1.Job){
		"UID":     func(j *batchv1.Job) { j.UID = "replacement" },
		"command": func(j *batchv1.Job) { j.Spec.Template.Spec.Containers[0].Args[0] = "backup" },
		"snapshot": func(j *batchv1.Job) {
			envNamed(j.Spec.Template.Spec.Containers[0].Env, "RESTIC_WORKER_SNAPSHOT").Value = strings.Repeat("b", 64)
		},
		"scratch":     func(j *batchv1.Job) { j.Spec.Template.Spec.Volumes[2].PersistentVolumeClaim.ClaimName = "first" },
		"terminating": func(j *batchv1.Job) { now := metav1.Now(); j.DeletionTimestamp = &now },
	} {
		t.Run(name, func(t *testing.T) {
			mutated := job.DeepCopy()
			change(mutated)
			controlled := pod.DeepCopy()
			controlled.OwnerReferences[0].UID = mutated.UID
			guard := NewClient(fake.NewSimpleClientset(mutated, controlled), nil)
			if _, _, err := guard.WaitForManagedWorker(ctx, spec, time.Millisecond); err == nil {
				t.Fatal("wait accepted changed retry Job")
			}
		})
	}
}

func TestCapacityFailureNeedsMatchingJobPodAndExit(t *testing.T) {
	for _, retry := range []bool{false, true} {
		spec, job, pod := verificationWorker(t, retry)
		t.Run(spec.Args[0], func(t *testing.T) { checkCapacityFailureStatus(t, spec, job, pod) })
	}
	t.Run("restore", func(t *testing.T) {
		spec := waitWorkerSpec(t)
		spec.Identity = testIdentity(t, run.OperationRestore)
		spec.Args = []string{"restore"}
		spec.ClonePVCName = ""
		spec.TargetPVCName, spec.TargetPVCUID = spec.Identity.SourcePVC, "target-uid"
		spec.Env = append(spec.Env[:2:2],
			corev1.EnvVar{Name: "RESTIC_WORKER_SNAPSHOT", Value: strings.Repeat("a", run.FullSnapshotIDLength)},
			corev1.EnvVar{Name: "RESTIC_WORKER_ALLOW_NON_EMPTY", Value: "false"},
		)
		job, pod := failedCapacityWorker(t, spec, run.Result{
			Version: run.ResultVersion, RunID: spec.Identity.RunID, Operation: run.OperationRestore,
			Restore: run.ComponentResult{Attempted: true}, ErrorCode: run.RestoreTargetENOSPC, Error: "restore target exhausted",
		})
		checkCapacityFailureStatus(t, spec, job, pod)
	})
}

func checkCapacityFailureStatus(t *testing.T, spec WorkerSpec, job *batchv1.Job, pod *corev1.Pod) {
	t.Helper()
	for name, change := range map[string]func(*batchv1.Job, *corev1.Pod){
		"confirmed exit 1":    nil,
		"failed count only":   func(j *batchv1.Job, _ *corev1.Pod) { j.Status.Conditions = nil },
		"deadline":            func(j *batchv1.Job, _ *corev1.Pod) { j.Status.Conditions[0].Reason = batchv1.JobReasonDeadlineExceeded },
		"succeeded":           func(j *batchv1.Job, _ *corev1.Pod) { j.Status = batchv1.JobStatus{Succeeded: 1} },
		"conflicting success": func(j *batchv1.Job, _ *corev1.Pod) { j.Status.Succeeded = 1 },
		"active":              func(j *batchv1.Job, _ *corev1.Pod) { j.Status.Active = 1 },
		"pod succeeded":       func(_ *batchv1.Job, p *corev1.Pod) { p.Status.Phase = corev1.PodSucceeded },
		"evicted":             func(_ *batchv1.Job, p *corev1.Pod) { p.Status.Reason = "Evicted" },
		"zero exit":           func(_ *batchv1.Job, p *corev1.Pod) { p.Status.ContainerStatuses[0].State.Terminated.ExitCode = 0 },
		"exit 2":              func(_ *batchv1.Job, p *corev1.Pod) { p.Status.ContainerStatuses[0].State.Terminated.ExitCode = 2 },
		"exit 137":            func(_ *batchv1.Job, p *corev1.Pod) { p.Status.ContainerStatuses[0].State.Terminated.ExitCode = 137 },
		"exit 143":            func(_ *batchv1.Job, p *corev1.Pod) { p.Status.ContainerStatuses[0].State.Terminated.ExitCode = 143 },
		"signal":              func(_ *batchv1.Job, p *corev1.Pod) { p.Status.ContainerStatuses[0].State.Terminated.Signal = 9 },
		"OOM": func(_ *batchv1.Job, p *corev1.Pod) {
			p.Status.ContainerStatuses[0].State.Terminated.Reason = "OOMKilled"
		},
	} {
		t.Run(name, func(t *testing.T) {
			j, p := job.DeepCopy(), pod.DeepCopy()
			if change != nil {
				change(j, p)
			}
			_, succeeded := managedJobCompletion(j.Status)
			worker := ManagedWorker{Job: j, PodUID: p.UID, Identity: spec.Identity, Terminal: true, Succeeded: succeeded}
			client := NewClient(fake.NewSimpleClientset(j, p), nil)
			got, err := client.WorkerResult(context.Background(), worker)
			if err != nil || got.ContradictoryStatus != (change != nil) || got.ErrorCode != run.RestoreTargetENOSPC {
				t.Fatalf("worker result = %+v, %v", got, err)
			}
			worker.PodUID = "other"
			if _, err := client.WorkerResult(context.Background(), worker); err == nil {
				t.Fatal("accepted replacement worker Pod")
			}
		})
	}
}

func TestCapacityFailureWaitsForFinalJobCondition(t *testing.T) {
	for _, retry := range []bool{false, true} {
		spec, job, pod := verificationWorker(t, retry)
		pending := job.DeepCopy()
		pending.Status.Conditions = nil
		typed := fake.NewSimpleClientset(job, pod)
		gets := 0
		typed.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
			gets++
			if gets == 1 {
				return true, pending, nil
			}
			return false, nil, nil
		})
		got, _, err := NewClient(typed, nil).WaitForManagedWorker(context.Background(), spec, time.Millisecond)
		if err != nil || !got.Terminal || got.PodUID != pod.UID || gets < 2 {
			t.Fatalf("retry=%v, terminal=%v, Pod=%v after %d GETs, %v", retry, got.Terminal, got.PodUID, gets, err)
		}
	}
}

func TestDeletePinnedWorkerResumesAndWaitsForBothObjects(t *testing.T) {
	spec, job, pod := verificationWorker(t, false)
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		present []runtime.Object
	}{
		{"both", []runtime.Object{job, pod}},
		{"job", []runtime.Object{job}},
		{"pod", []runtime.Object{pod}},
		{"neither", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typed := fake.NewSimpleClientset(tc.present...)
			client := NewClient(typed, nil)
			for range 2 {
				if err := client.DeletePinnedWorker(ctx, spec, job.UID, pod.UID, time.Millisecond); err != nil {
					t.Fatal(err)
				}
			}
			switch tc.name {
			case "both":
				assertPinnedDeletes(t, typed.Actions(), job.UID, pod.UID)
			case "job":
				assertPinnedDeletes(t, typed.Actions(), job.UID)
			case "pod":
				assertPinnedDeletes(t, typed.Actions(), pod.UID)
			default:
				assertNoPinnedDeletes(t, typed.Actions())
			}
		})
	}
	for _, resource := range []string{"jobs", "pods"} {
		t.Run("delayed "+resource, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()
			typed := fake.NewSimpleClientset(job, pod)
			typed.PrependReactor("delete", resource, func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, nil })
			if err := NewClient(typed, nil).DeletePinnedWorker(ctx, spec, job.UID, pod.UID, time.Minute); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("returned before %s disappeared: %v", resource, err)
			}
			assertPinnedDeletes(t, typed.Actions(), job.UID, pod.UID)
		})
	}
}

func TestDeletePinnedWorkerPreflightsBothIdentities(t *testing.T) {
	spec, job, pod := verificationWorker(t, true)
	for name, change := range map[string]func(*batchv1.Job, *corev1.Pod){
		"job UID":    func(j *batchv1.Job, _ *corev1.Pod) { j.UID = "replacement" },
		"image":      func(j *batchv1.Job, _ *corev1.Pod) { j.Spec.Template.Spec.Containers[0].Image = "other" },
		"pod UID":    func(_ *batchv1.Job, p *corev1.Pod) { p.UID = "replacement" },
		"controller": func(_ *batchv1.Job, p *corev1.Pod) { delete(p.Labels, "job-name"); p.OwnerReferences[0].UID = "other" },
		"pod labels": func(_ *batchv1.Job, p *corev1.Pod) { delete(p.Labels, run.LabelManagedBy) },
		"active pod": func(_ *batchv1.Job, p *corev1.Pod) { p.Status.Phase = corev1.PodRunning },
	} {
		t.Run(name, func(t *testing.T) {
			j, p := job.DeepCopy(), pod.DeepCopy()
			change(j, p)
			typed := fake.NewSimpleClientset(j, p)
			if err := NewClient(typed, nil).DeletePinnedWorker(context.Background(), spec, job.UID, pod.UID, time.Millisecond); err == nil {
				t.Fatal("deleted uncertain worker")
			}
			assertNoPinnedDeletes(t, typed.Actions())
		})
	}
}

func TestPinnedWorkerGoneRequiresConclusiveAbsence(t *testing.T) {
	spec, job, pod := verificationWorker(t, true)
	spec.JobUID = job.UID
	uncertain := pod.DeepCopy()
	delete(uncertain.Labels, "job-name")
	uncertain.OwnerReferences = nil
	for _, tc := range []struct {
		name    string
		objects []runtime.Object
		gone    bool
	}{
		{"gone", nil, true},
		{"orphan", []runtime.Object{pod}, false},
		{"malformed orphan", []runtime.Object{uncertain}, false},
		{"terminal Job without Pod", []runtime.Object{job}, false},
		{"Pod list failed", nil, false},
		{"not pinned", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typed := fake.NewSimpleClientset(tc.objects...)
			want := spec
			switch tc.name {
			case "Pod list failed":
				typed.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("list failed") })
			case "not pinned":
				want.JobUID = ""
			}
			_, _, err := NewClient(typed, nil).WaitForManagedWorker(context.Background(), want, time.Millisecond)
			if err == nil || errors.Is(err, ErrPinnedWorkerGone) != tc.gone {
				t.Fatalf("wait error = %v, want gone=%v", err, tc.gone)
			}
			assertNoPinnedDeletes(t, typed.Actions())
		})
	}
}

func TestUnreadableRetryMessageIsDistinctFromUncertainIdentity(t *testing.T) {
	spec, job, pod := verificationWorker(t, true)
	worker := ManagedWorker{Job: job, PodUID: pod.UID, Identity: spec.Identity, Terminal: true}
	for _, tc := range []struct {
		name       string
		change     func(*corev1.Pod)
		unreadable bool
	}{
		{"no container", func(p *corev1.Pod) { p.Status.ContainerStatuses = nil }, true},
		{"missing", func(p *corev1.Pod) { p.Status.ContainerStatuses[0].State.Terminated.Message = "" }, true},
		{"malformed", func(p *corev1.Pod) { p.Status.ContainerStatuses[0].State.Terminated.Message = "{partial" }, true},
		{"ambiguous", func(p *corev1.Pod) {
			p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, p.Status.ContainerStatuses[0])
		}, false},
		{"wrong owner", func(p *corev1.Pod) { p.OwnerReferences[0].UID = "other" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := pod.DeepCopy()
			tc.change(other)
			client := NewClient(fake.NewSimpleClientset(job, other), nil)
			_, err := client.WorkerResult(context.Background(), worker)
			if err == nil || errors.Is(err, ErrUnreadableWorkerResult) != tc.unreadable {
				t.Fatalf("error=%v, expected unreadable=%v", err, tc.unreadable)
			}
		})
	}
}
