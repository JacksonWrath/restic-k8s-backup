package kube

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestCreateOrValidateJobRejectsUnmanagedNameCollision(t *testing.T) {
	t.Parallel()

	existing := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "backup-job", Namespace: "apps"}}
	typed := fake.NewSimpleClientset(existing)
	client := NewClient(typed, nil)
	expected := existing.DeepCopy()
	expected.Labels = managedPipelineLabels("data", "pipeline-1", pipeline.OperationBackup, pipeline.StageBackup)

	err := client.CreateOrValidateJob(context.Background(), expected)
	if err == nil || !strings.Contains(err.Error(), "not managed") {
		t.Fatalf("CreateOrValidateJob error = %v, want unmanaged collision error", err)
	}
	for _, action := range typed.Actions() {
		if action.GetVerb() == "update" || action.GetVerb() == "delete" || action.GetVerb() == "patch" {
			t.Fatalf("name collision was mutated: %#v", typed.Actions())
		}
	}
}

func TestCreateOrValidateJobRejectsIncompatibleSpec(t *testing.T) {
	t.Parallel()

	labels := managedPipelineLabels("data", "pipeline-1", pipeline.OperationBackup, pipeline.StageBackup)
	existing := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "backup-job", Namespace: "apps", Labels: labels},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers:    []corev1.Container{{Name: "restic", Image: "restic:old"}},
		}}},
	}
	typed := fake.NewSimpleClientset(existing)
	client := NewClient(typed, nil)
	expected := existing.DeepCopy()
	expected.Spec.Template.Spec.Containers[0].Image = "restic:new"

	err := client.CreateOrValidateJob(context.Background(), expected)
	if err == nil || !strings.Contains(err.Error(), "incompatible spec") {
		t.Fatalf("CreateOrValidateJob error = %v, want incompatible spec error", err)
	}
}

func TestDeletePVCRejectsPipelineMismatch(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "clone", Namespace: "apps",
		Labels: managedPipelineLabels("data", "pipeline-a", pipeline.OperationBackup, pipeline.StageClone),
	}}
	typed := fake.NewSimpleClientset(pvc)
	client := NewClient(typed, nil)

	err := client.DeletePVC(context.Background(), "apps", "clone", PipelineOwnership(
		pipeline.Identity{SourcePVC: "data", PipelineID: "pipeline-b", Operation: pipeline.OperationBackup},
		pipeline.StageClone,
	), false)
	if err == nil || !strings.Contains(err.Error(), "refuse to delete") {
		t.Fatalf("DeletePVC error = %v, want ownership error", err)
	}
	if _, getErr := typed.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), "clone", metav1.GetOptions{}); getErr != nil {
		t.Fatalf("mismatched PVC was deleted: %v", getErr)
	}
}

func TestDiscoverActiveRunnerJobsExcludesTerminalJobsAndRequiresUID(t *testing.T) {
	t.Parallel()

	active := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: "active", Namespace: "apps", Labels: map[string]string{LabelManagedBy: ManagedByValue},
	}}
	terminal := active.DeepCopy()
	terminal.Name = "terminal"
	terminal.Status.Succeeded = 1
	secret, err := BuildRunnerCredentialSecret("apps", "password")
	if err != nil {
		t.Fatal(err)
	}
	client := NewClient(fake.NewSimpleClientset(active, terminal, secret), nil)

	descriptions, err := client.DiscoverActiveRunnerJobs(context.Background(), "apps")
	if err != nil {
		t.Fatalf("DiscoverActiveRunnerJobs returned error: %v", err)
	}
	if len(descriptions) != 1 || descriptions[0].Name != active.Name {
		t.Fatalf("active descriptions = %#v, want only %q", descriptions, active.Name)
	}
	if !slices.Contains(descriptions[0].ValidationIssues, "active runner Job has no UID") {
		t.Fatalf("validation issues = %v, want missing UID", descriptions[0].ValidationIssues)
	}
}

func TestCleanupNFSResourcesFailsClosedWhenPodListFails(t *testing.T) {
	t.Parallel()

	pv, pvc := testNFSResources(t)
	typed := fake.NewSimpleClientset(pv, pvc)
	typed.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("denied"))
	})
	client := NewClient(typed, nil)

	if _, err := client.CleanupNFSResources(context.Background(), pv, pvc); err == nil {
		t.Fatal("CleanupNFSResources returned nil error after pod list failure")
	}
	if _, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), pv.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("PV was deleted after pod list failure: %v", err)
	}
	if _, err := typed.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), pvc.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("PVC was deleted after pod list failure: %v", err)
	}
}

func TestJobPodRejectsSameLabeledPodWithoutJobOwner(t *testing.T) {
	t.Parallel()

	job := managedJob("backup-job")
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "unrelated", Namespace: job.Namespace, UID: types.UID("unrelated-uid"), Labels: map[string]string{"job-name": job.Name},
	}}
	typed := fake.NewSimpleClientset(job, pod)
	client := NewClient(typed, nil)

	if selected, err := client.JobPod(context.Background(), job.Namespace, job.Name); err == nil || !strings.Contains(err.Error(), "no controlling owner") {
		t.Fatalf("JobPod = %#v, %v; want owner-reference error", selected, err)
	}
}

func TestJobPodRejectsOwnerUIDMismatch(t *testing.T) {
	t.Parallel()

	job := managedJob("backup-job")
	pod := ownedJobPod(job, "wrong-owner")
	pod.OwnerReferences[0].UID = types.UID("another-job-uid")
	typed := fake.NewSimpleClientset(job, pod)
	client := NewClient(typed, nil)

	if selected, err := client.JobPod(context.Background(), job.Namespace, job.Name); err == nil || !strings.Contains(err.Error(), "expected Job") {
		t.Fatalf("JobPod = %#v, %v; want owner UID mismatch", selected, err)
	}
}

func TestJobPodRejectsMultipleControlledPods(t *testing.T) {
	t.Parallel()

	job := managedJob("backup-job")
	typed := fake.NewSimpleClientset(job, ownedJobPod(job, "first"), ownedJobPod(job, "second"))
	client := NewClient(typed, nil)

	if selected, err := client.JobPod(context.Background(), job.Namespace, job.Name); err == nil || !strings.Contains(err.Error(), "multiple controlled Pods") {
		t.Fatalf("JobPod = %#v, %v; want ambiguity error", selected, err)
	}
}

func TestJobObservationUsesValidatedControlledPod(t *testing.T) {
	t.Parallel()

	job := managedJob("backup-job")
	pod := ownedJobPod(job, "backup-pod")
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "restic", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 17, Reason: "Error", Message: "structured-result",
		}},
	}}
	client := NewClient(fake.NewSimpleClientset(job, pod), nil)

	selected, err := client.JobPod(context.Background(), job.Namespace, job.Name)
	if err != nil || selected == nil || selected.UID != pod.UID {
		t.Fatalf("JobPod = %#v, %v; want Pod UID %q", selected, err, pod.UID)
	}
	termination, err := client.JobContainerTermination(context.Background(), job.Namespace, job.Name, "restic")
	if err != nil || !termination.Found || termination.ExitCode != 17 || termination.Message != "structured-result" {
		t.Fatalf("JobContainerTermination = %#v, %v", termination, err)
	}
	failure, err := client.InspectJobFailure(context.Background(), job.Namespace, job.Name)
	if err != nil || failure.PodName != pod.Name || failure.ContainerName != "restic" {
		t.Fatalf("InspectJobFailure = %#v, %v", failure, err)
	}
}

func TestWaitForJobCompletionReturnsTypedTerminalObservations(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		state JobObservationState
		set   func(*batchv1.Job)
	}{
		{name: "succeeded", state: JobObservationTerminalSucceeded, set: func(job *batchv1.Job) { job.Status.Succeeded = 1 }},
		{name: "failed", state: JobObservationTerminalFailed, set: func(job *batchv1.Job) { job.Status.Failed = 1 }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			job := managedJob("backup-job")
			test.set(job)
			client := NewClient(fake.NewSimpleClientset(job), nil)

			observation, err := client.WaitForJobCompletion(context.Background(), job.Namespace, job.Name, time.Millisecond, time.Minute, time.Now)
			if err != nil {
				t.Fatalf("WaitForJobCompletion returned error: %v", err)
			}
			if observation.State != test.state {
				t.Fatalf("observation state = %q, want %q", observation.State, test.state)
			}
		})
	}
}

func TestWaitForJobCompletionReportsObservationFailure(t *testing.T) {
	t.Parallel()

	job := managedJob("backup-job")
	typed := fake.NewSimpleClientset(job)
	getCount := 0
	typed.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		getCount++
		if getCount == 1 {
			return false, nil, nil
		}
		return true, nil, apierrors.NewServiceUnavailable("transient API failure")
	})
	client := NewClient(typed, nil)

	observation, err := client.WaitForJobCompletion(context.Background(), job.Namespace, job.Name, time.Millisecond, time.Minute, time.Now)
	if err == nil {
		t.Fatal("WaitForJobCompletion returned nil error")
	}
	if observation.State != JobObservationFailed {
		t.Fatalf("observation state = %q, want %q", observation.State, JobObservationFailed)
	}
}

func TestDeleteRunnerFailsClosedBeforeMutation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prepare func(*fake.Clientset, *batchv1.Job) error
	}{
		{
			name: "pod list failure",
			prepare: func(typed *fake.Clientset, _ *batchv1.Job) error {
				typed.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("denied"))
				})
				return nil
			},
		},
		{
			name: "owner mismatch",
			prepare: func(typed *fake.Clientset, job *batchv1.Job) error {
				pod := ownedJobPod(job, "mismatched")
				pod.OwnerReferences[0].UID = types.UID("another-job-uid")
				_, err := typed.CoreV1().Pods(job.Namespace).Create(context.Background(), pod, metav1.CreateOptions{})
				return err
			},
		},
		{
			name: "multiple controlled Pods",
			prepare: func(typed *fake.Clientset, job *batchv1.Job) error {
				for _, name := range []string{"first", "second"} {
					if _, err := typed.CoreV1().Pods(job.Namespace).Create(context.Background(), ownedJobPod(job, name), metav1.CreateOptions{}); err != nil {
						return err
					}
				}
				return nil
			},
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			job := managedJob("backup-job")
			typed := fake.NewSimpleClientset(job)
			if err := test.prepare(typed, job); err != nil {
				t.Fatal(err)
			}
			actionStart := len(typed.Actions())
			client := NewClient(typed, nil)

			err := client.DeleteRunner(context.Background(), job.Namespace, job.Name, ManagedOwnership(pipeline.StageBackup))
			if err == nil {
				t.Fatal("deletion returned nil error")
			}
			for _, action := range typed.Actions()[actionStart:] {
				if action.GetVerb() == "delete" {
					t.Fatalf("cleanup mutated resources after failed preflight: %#v", typed.Actions()[actionStart:])
				}
			}
			if _, getErr := typed.BatchV1().Jobs(job.Namespace).Get(context.Background(), job.Name, metav1.GetOptions{}); getErr != nil {
				t.Fatalf("Job was deleted after failed preflight: %v", getErr)
			}
		})
	}
}

func TestDeleteRunnerUsesExactUIDPreconditions(t *testing.T) {
	t.Parallel()

	job := managedJob("backup-job")
	pod := ownedJobPod(job, "backup-pod")
	typed := fake.NewSimpleClientset(job, pod)
	client := NewClient(typed, nil)

	if err := client.DeleteRunner(context.Background(), job.Namespace, job.Name, ManagedOwnership(pipeline.StageBackup)); err != nil {
		t.Fatalf("DeleteRunner returned error: %v", err)
	}
	wantUIDs := map[string]types.UID{"jobs": job.UID, "pods": pod.UID}
	for _, action := range typed.Actions() {
		if action.GetVerb() != "delete" {
			continue
		}
		deleteAction, ok := action.(k8stesting.DeleteAction)
		if !ok {
			t.Fatalf("delete action has unexpected type %T", action)
		}
		resource := action.GetResource().Resource
		options := deleteAction.GetDeleteOptions()
		if options.Preconditions == nil || options.Preconditions.UID == nil || *options.Preconditions.UID != wantUIDs[resource] {
			t.Fatalf("delete %s preconditions = %#v, want UID %q", resource, options.Preconditions, wantUIDs[resource])
		}
		delete(wantUIDs, resource)
	}
	if len(wantUIDs) != 0 {
		t.Fatalf("missing UID-bound deletes for %v", wantUIDs)
	}
}

func TestDeleteRunnerIsBoundedWhenPodDoesNotDisappear(t *testing.T) {
	t.Parallel()

	job := managedJob("backup-job")
	pod := ownedJobPod(job, "backup-pod")
	typed := fake.NewSimpleClientset(job, pod)
	typed.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})
	client := NewClient(typed, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	err := client.DeleteRunner(ctx, job.Namespace, job.Name, ManagedOwnership(pipeline.StageBackup))
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("DeleteRunner error = %v, want bounded deadline", err)
	}
	if _, getErr := typed.BatchV1().Jobs(job.Namespace).Get(context.Background(), job.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("Job was deleted while its Pod remained: %v", getErr)
	}
}

func managedPipelineLabels(source, pipelineID string, operation pipeline.Operation, stage pipeline.Stage) map[string]string {
	return map[string]string{
		LabelManagedBy:  ManagedByValue,
		LabelSourcePVC:  SafeLabelValue(source),
		LabelPipelineID: SafeLabelValue(pipelineID),
		LabelOperation:  string(operation),
		LabelStage:      string(stage),
	}
}

func managedJob(name string) *batchv1.Job {
	return &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: "apps", UID: types.UID(name + "-uid"),
		Labels: managedPipelineLabels("data", "pipeline-1", pipeline.OperationBackup, pipeline.StageBackup),
	}}
}

func ownedJobPod(job *batchv1.Job, name string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: job.Namespace, UID: types.UID(name + "-uid"), Labels: map[string]string{"job-name": job.Name},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))},
	}}
}
