package kube

import (
	"context"
	"errors"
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

func TestCleanupNFSResourcesFailsClosedWhenPodListFails(t *testing.T) {
	t.Parallel()

	labels := map[string]string{LabelManagedBy: ManagedByValue, LabelStage: string(pipeline.StageNFS)}
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "backup-nfs-pv-apps", Labels: labels}}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "backup-nfs-pvc", Namespace: "apps", Labels: labels}}
	typed := fake.NewSimpleClientset(pv, pvc)
	typed.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("denied"))
	})
	client := NewClient(typed, nil)

	if _, err := client.CleanupNFSResources(context.Background(), "apps", pv.Name, pvc.Name); err == nil {
		t.Fatal("CleanupNFSResources returned nil error after pod list failure")
	}
	if _, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), pv.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("PV was deleted after pod list failure: %v", err)
	}
	if _, err := typed.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), pvc.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("PVC was deleted after pod list failure: %v", err)
	}
}

func TestJobPodSelectsNewestNonDeletingAttempt(t *testing.T) {
	t.Parallel()

	now := time.Now()
	deleting := metav1.NewTime(now.Add(time.Minute))
	typed := fake.NewSimpleClientset(
		jobPod("old", now.Add(-time.Minute), nil),
		jobPod("new", now, nil),
		jobPod("deleting", now.Add(time.Minute), &deleting),
	)
	client := NewClient(typed, nil)

	pod, err := client.JobPod(context.Background(), "apps", "backup-job")
	if err != nil {
		t.Fatalf("JobPod returned error: %v", err)
	}
	if pod == nil || pod.Name != "new" {
		t.Fatalf("JobPod selected %#v, want new", pod)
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

func jobPod(name string, created time.Time, deletionTimestamp *metav1.Time) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: "apps", Labels: map[string]string{"job-name": "backup-job"},
		CreationTimestamp: metav1.NewTime(created), DeletionTimestamp: deletionTimestamp,
	}}
}
