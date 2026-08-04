package kube

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func kubeInspectionRequest(t *testing.T, identity ManagedIdentity) repository.InspectionRequest {
	t.Helper()
	ref, err := repository.NewRepositoryRef(identity.Instance, "apps", identity.SourcePVC)
	if err != nil {
		t.Fatal(err)
	}
	return repository.InspectionRequest{Version: repository.InspectionVersion, RunID: identity.RunID, Operation: identity.Operation, Repository: ref}
}

func kubeInspectionSpec(t *testing.T) InspectionJobSpec {
	t.Helper()
	identity := testIdentity(t, run.OperationBackup)
	request := kubeInspectionRequest(t, identity)
	encoded, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	return InspectionJobSpec{Name: "inspect", Namespace: "apps", Identity: identity, Request: request, Image: "example/worker@sha256:abc", Args: []string{"inspect"}, Env: []corev1.EnvVar{{Name: "RESTIC_INSPECTION_REQUEST", Value: string(encoded)}, {Name: "RESTIC_INSPECTION_MOUNT_ROOT", Value: NFSMountPath}}, ActiveDeadline: time.Minute}
}

func TestInspectionJobIsNFSOnlyReadOnlyAndHasLifecycle(t *testing.T) {
	spec := kubeInspectionSpec(t)
	job, err := BuildInspectionJob(spec)
	if err != nil {
		t.Fatal(err)
	}
	container := job.Spec.Template.Spec.Containers[0]
	if len(job.Spec.Template.Spec.Volumes) != 1 || len(container.VolumeMounts) != 1 || !job.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ReadOnly || !container.VolumeMounts[0].ReadOnly {
		t.Fatalf("inspection volumes = %#v / %#v, want only read-only NFS", job.Spec.Template.Spec.Volumes, container.VolumeMounts)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 || job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != 60 || job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("inspection lifecycle = %#v", job.Spec)
	}
	if container.TerminationMessagePath != run.TerminationLogPath || envNamed(container.Env, "RESTIC_PASSWORD") == nil {
		t.Fatalf("inspection termination or secret contract = %#v", container)
	}
}

func TestInspectionJobCollisionAndResultUseExactPodOwnership(t *testing.T) {
	spec := kubeInspectionSpec(t)
	expected, err := BuildInspectionJob(spec)
	if err != nil {
		t.Fatal(err)
	}
	expected.UID = types.UID("job-uid")
	client := fake.NewSimpleClientset(expected)
	kubeClient := NewClient(client, nil)
	if _, err := kubeClient.CreateInspectionJob(context.Background(), spec); err != nil {
		t.Fatalf("matching collision = %v", err)
	}

	result := repository.InspectionResult{Version: repository.InspectionVersion, RunID: spec.Request.RunID, Operation: spec.Request.Operation, Repository: spec.Request.Repository, Status: repository.InspectionRepositoryAbsent}
	encoded, err := repository.EncodeInspectionResult(result)
	if err != nil {
		t.Fatal(err)
	}
	pod := controlledWorkerPod("inspect-pod", expected)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: WorkerContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: string(encoded)}}}}
	if _, err := client.CoreV1().Pods("apps").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, observed, err := kubeClient.ObserveInspectionJob(context.Background(), spec); err != nil || observed.Name != pod.Name {
		t.Fatalf("observe inspection = %#v, %v", observed, err)
	}
	got, err := kubeClient.InspectionResult(context.Background(), "apps", spec.Name, spec.Identity, spec.Request)
	if err != nil || got.Status != repository.InspectionRepositoryAbsent {
		t.Fatalf("inspection result = %#v, %v", got, err)
	}
	second := controlledWorkerPod("other", expected)
	if _, err := client.CoreV1().Pods("apps").Create(context.Background(), second, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := kubeClient.InspectionResult(context.Background(), "apps", spec.Name, spec.Identity, spec.Request); err == nil || !strings.Contains(err.Error(), "2 controlled Pods") {
		t.Fatalf("ambiguous inspection Pod error = %v", err)
	}
}

func TestListManagedInspectionsExcludesInspectionFromWorkers(t *testing.T) {
	spec := kubeInspectionSpec(t)
	inspection, err := BuildInspectionJob(spec)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := BuildWorkerJob(WorkerSpec{Name: "backup", Namespace: "apps", Identity: testIdentity(t, run.OperationBackup), Image: "example/worker@sha256:abc", Args: []string{"backup"}, ActiveDeadline: time.Minute, ClonePVCName: "clone"})
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewSimpleClientset(inspection, worker)
	kubeClient := NewClient(client, nil)
	inspections, err := kubeClient.ListManagedInspections(context.Background(), "apps", WorkerSelector{Instance: testInstance})
	if err != nil || len(inspections) != 1 || inspections[0].Job.Name != "inspect" {
		t.Fatalf("inspections = %#v, %v", inspections, err)
	}
	workers, err := kubeClient.ListManagedWorkers(context.Background(), "apps", WorkerSelector{Instance: testInstance})
	if err != nil || len(workers) != 1 || workers[0].Job.Name != "backup" {
		t.Fatalf("workers = %#v, %v", workers, err)
	}
}
