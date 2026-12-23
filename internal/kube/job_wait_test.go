package kube

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func waitWorkerSpec(t *testing.T) WorkerSpec {
	t.Helper()
	return WorkerSpec{
		Name:           "worker",
		Namespace:      "apps",
		Identity:       testIdentity(t, run.OperationBackup),
		Image:          "example/worker@sha256:abc",
		Args:           []string{"backup"},
		ActiveDeadline: time.Minute,
		ClonePVCName:   "clone",
		Env: []corev1.EnvVar{
			{Name: "RESTIC_WORKER_REPOSITORY", Value: "homelab/apps/data"},
			{Name: "RESTIC_WORKER_RUN_ID", Value: testRunID},
			{Name: "RESTIC_WORKER_INITIALIZE", Value: "false"},
			{Name: "RESTIC_WORKER_VERIFY", Value: "false"},
			{Name: "RESTIC_WORKER_KEEP_DAILY", Value: "1"},
			{Name: "RESTIC_WORKER_KEEP_WEEKLY", Value: "1"},
			{Name: "RESTIC_WORKER_PRUNE", Value: "false"},
		},
	}
}

func waitJob(t *testing.T, build func() (*batchv1.Job, error)) *batchv1.Job {
	t.Helper()
	job, err := build()
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID(job.Name + "-uid")
	job.CreationTimestamp = metav1.NewTime(time.Now())
	return job
}

func terminalControlledPod(name string, job *batchv1.Job) *corev1.Pod {
	pod := controlledWorkerPod(name, job)
	pod.Status.Phase = corev1.PodSucceeded
	return pod
}

func terminalJob(job *batchv1.Job) *batchv1.Job {
	terminal := job.DeepCopy()
	terminal.Status.Succeeded = 1
	return terminal
}

func TestWaitForInspectionJobCreatedAllowsInitialZeroPod(t *testing.T) {
	spec := kubeInspectionSpec(t)
	job := waitJob(t, func() (*batchv1.Job, error) { return BuildInspectionJob(spec) })
	client := fake.NewSimpleClientset(job)
	calls := 0
	client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		calls++
		if calls == 2 {
			if err := client.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), terminalJob(job), job.Namespace); err != nil {
				t.Fatalf("update inspection Job terminal status: %v", err)
			}
			if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), terminalControlledPod("inspect-pod", job), job.Namespace); err != nil {
				t.Fatalf("create inspection Pod: %v", err)
			}
		}
		return false, nil, nil
	})

	observed, pod, err := NewClient(client, nil).WaitForInspectionJob(context.Background(), spec, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if !observed.Terminal || pod == nil || pod.Name != "inspect-pod" || calls < 2 {
		t.Fatalf("inspection wait = %#v, %#v after %d Pod lists", observed, pod, calls)
	}
}

func TestWaitForInspectionJobReattachedRequiresTerminalExactPod(t *testing.T) {
	spec := kubeInspectionSpec(t)
	job := waitJob(t, func() (*batchv1.Job, error) { return BuildInspectionJob(spec) })
	job.Status.Succeeded = 1
	client := fake.NewSimpleClientset(job)
	_, _, err := NewClient(client, nil).WaitForInspectionJob(context.Background(), spec, time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "terminal Job") || !strings.Contains(err.Error(), "no controlled Pod") {
		t.Fatalf("terminal zero-Pod inspection wait error = %v", err)
	}
}

func TestWaitForInspectionJobReattachedAllowsInitialZeroPod(t *testing.T) {
	spec := kubeInspectionSpec(t)
	job := waitJob(t, func() (*batchv1.Job, error) { return BuildInspectionJob(spec) })
	client := fake.NewSimpleClientset(job)
	calls := 0
	client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		calls++
		if calls == 2 {
			if err := client.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), terminalJob(job), job.Namespace); err != nil {
				t.Fatalf("update reattached inspection Job terminal status: %v", err)
			}
			if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), terminalControlledPod("inspect-pod", job), job.Namespace); err != nil {
				t.Fatalf("create reattached inspection Pod: %v", err)
			}
		}
		return false, nil, nil
	})

	observed, pod, err := NewClient(client, nil).WaitForInspectionJob(context.Background(), spec, time.Millisecond)
	if err != nil || !observed.Terminal || pod == nil || calls < 2 {
		t.Fatalf("reattached inspection wait = %#v, %#v, %v after %d Pod lists", observed, pod, err, calls)
	}
}

func TestWaitForManagedWorkerCreatedAllowsInitialZeroPod(t *testing.T) {
	spec := waitWorkerSpec(t)
	job := waitJob(t, func() (*batchv1.Job, error) { return BuildWorkerJob(spec) })
	client := fake.NewSimpleClientset(job)
	calls := 0
	client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		calls++
		if calls == 2 {
			if err := client.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), terminalJob(job), job.Namespace); err != nil {
				t.Fatalf("update worker Job terminal status: %v", err)
			}
			if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), terminalControlledPod("worker-pod", job), job.Namespace); err != nil {
				t.Fatalf("create worker Pod: %v", err)
			}
		}
		return false, nil, nil
	})

	observed, pod, err := NewClient(client, nil).WaitForManagedWorker(context.Background(), spec, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if !observed.Terminal || pod == nil || pod.Name != "worker-pod" || calls < 2 {
		t.Fatalf("worker wait = %#v, %#v after %d Pod lists", observed, pod, calls)
	}
}

func TestWaitForManagedWorkerReattachedValidatesContractAndOwnership(t *testing.T) {
	spec := waitWorkerSpec(t)
	t.Run("terminal exact worker", func(t *testing.T) {
		job := waitJob(t, func() (*batchv1.Job, error) { return BuildWorkerJob(spec) })
		job.Status.Succeeded = 1
		pod := terminalControlledPod("worker-pod", job)
		reattached := ReattachedWorkerSpec{Name: spec.Name, Namespace: spec.Namespace, Identity: spec.Identity, Image: spec.Image, ActiveDeadline: spec.ActiveDeadline, ClonePVCName: spec.ClonePVCName}
		observed, observedPod, err := NewClient(fake.NewSimpleClientset(job, pod), nil).WaitForReattachedManagedWorker(context.Background(), reattached, time.Millisecond)
		if err != nil || !observed.Terminal || observedPod.Name != pod.Name {
			t.Fatalf("reattached worker wait = %#v, %#v, %v", observed, observedPod, err)
		}
	})
	t.Run("incompatible worker contract", func(t *testing.T) {
		job := waitJob(t, func() (*batchv1.Job, error) { return BuildWorkerJob(spec) })
		job.Spec.Template.Spec.Containers[0].Image = "example/worker@sha256:def"
		_, _, err := NewClient(fake.NewSimpleClientset(job), nil).WaitForManagedWorker(context.Background(), spec, time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "immutable contract") {
			t.Fatalf("incompatible worker wait error = %v", err)
		}
	})
	t.Run("wrong owner", func(t *testing.T) {
		job := waitJob(t, func() (*batchv1.Job, error) { return BuildWorkerJob(spec) })
		pod := controlledWorkerPod("worker-pod", job)
		pod.OwnerReferences[0].UID = types.UID("other-job")
		_, _, err := NewClient(fake.NewSimpleClientset(job, pod), nil).WaitForManagedWorker(context.Background(), spec, time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "uncertain controller") {
			t.Fatalf("wrong-owner worker wait error = %v", err)
		}
	})
	t.Run("duplicate controlled Pods", func(t *testing.T) {
		job := waitJob(t, func() (*batchv1.Job, error) { return BuildWorkerJob(spec) })
		one, two := controlledWorkerPod("one", job), controlledWorkerPod("two", job)
		_, _, err := NewClient(fake.NewSimpleClientset(job, one, two), nil).WaitForManagedWorker(context.Background(), spec, time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "2 controlled Pods") {
			t.Fatalf("duplicate worker Pod wait error = %v", err)
		}
	})
	t.Run("contradictory identity", func(t *testing.T) {
		job := waitJob(t, func() (*batchv1.Job, error) { return BuildWorkerJob(spec) })
		pod := controlledWorkerPod("worker-pod", job)
		pod.Labels[run.LabelSourcePVC] = "other"
		_, _, err := NewClient(fake.NewSimpleClientset(job, pod), nil).WaitForManagedWorker(context.Background(), spec, time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "does not match") {
			t.Fatalf("contradictory identity worker wait error = %v", err)
		}
	})
}

func TestWaitForReattachedBackupWorkerAllowsOnlyDeterministicOptionalVerificationPVC(t *testing.T) {
	worker := waitWorkerSpec(t)
	worker.VerificationPVCName = "verify-data-" + testRunID
	for index := range worker.Env {
		if worker.Env[index].Name == "RESTIC_WORKER_VERIFY" {
			worker.Env[index].Value = "true"
		}
	}
	job := waitJob(t, func() (*batchv1.Job, error) { return BuildWorkerJob(worker) })
	job.Status.Succeeded = 1
	pod := terminalControlledPod("worker-pod", job)
	reattached := ReattachedWorkerSpec{
		Name: worker.Name, Namespace: worker.Namespace, Identity: worker.Identity, Image: worker.Image,
		ActiveDeadline: worker.ActiveDeadline, ClonePVCName: worker.ClonePVCName,
		VerificationPVCName: worker.VerificationPVCName, VerificationPVCOptional: true,
	}
	if _, _, err := NewClient(fake.NewSimpleClientset(job, pod), nil).WaitForReattachedManagedWorker(context.Background(), reattached, time.Millisecond); err != nil {
		t.Fatalf("deterministic verification worker was rejected: %v", err)
	}

	for index := range job.Spec.Template.Spec.Containers[0].Env {
		if job.Spec.Template.Spec.Containers[0].Env[index].Name == "RESTIC_WORKER_VERIFY" {
			job.Spec.Template.Spec.Containers[0].Env[index].Value = "false"
		}
	}
	if _, _, err := NewClient(fake.NewSimpleClientset(job, pod), nil).WaitForReattachedManagedWorker(context.Background(), reattached, time.Millisecond); err == nil || !strings.Contains(err.Error(), "verification environment") {
		t.Fatalf("verification mount/environment mismatch error = %v", err)
	}
}

func TestWaitForReattachedManagedWorkerAllowsInitialZeroPod(t *testing.T) {
	worker := waitWorkerSpec(t)
	job := waitJob(t, func() (*batchv1.Job, error) { return BuildWorkerJob(worker) })
	reattached := ReattachedWorkerSpec{Name: worker.Name, Namespace: worker.Namespace, Identity: worker.Identity, Image: worker.Image, ActiveDeadline: worker.ActiveDeadline, ClonePVCName: worker.ClonePVCName}
	client := fake.NewSimpleClientset(job)
	calls := 0
	client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		calls++
		if calls == 2 {
			if err := client.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), terminalJob(job), job.Namespace); err != nil {
				t.Fatalf("update reattached worker Job terminal status: %v", err)
			}
			if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), terminalControlledPod("worker-pod", job), job.Namespace); err != nil {
				t.Fatalf("create reattached worker Pod: %v", err)
			}
		}
		return false, nil, nil
	})

	observed, pod, err := NewClient(client, nil).WaitForReattachedManagedWorker(context.Background(), reattached, time.Millisecond)
	if err != nil || !observed.Terminal || pod == nil || calls < 2 {
		t.Fatalf("reattached worker wait = %#v, %#v, %v after %d Pod lists", observed, pod, err, calls)
	}
}

func TestExactJobWaitPreservesCancellationAndDeadline(t *testing.T) {
	spec := kubeInspectionSpec(t)
	t.Run("cancellation", func(t *testing.T) {
		job := waitJob(t, func() (*batchv1.Job, error) { return BuildInspectionJob(spec) })
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := NewClient(fake.NewSimpleClientset(job), nil).WaitForInspectionJob(ctx, spec, time.Minute)
		if err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) {
			t.Fatalf("canceled inspection wait error = %v", err)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		expired := spec
		expired.ActiveDeadline = time.Second
		job := waitJob(t, func() (*batchv1.Job, error) { return BuildInspectionJob(expired) })
		job.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Second))
		_, _, err := NewClient(fake.NewSimpleClientset(job), nil).WaitForInspectionJob(context.Background(), expired, time.Minute)
		if err == nil || !strings.Contains(err.Error(), "active deadline elapsed") {
			t.Fatalf("expired inspection wait error = %v", err)
		}
	})
}
