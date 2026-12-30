package orchestrator

import (
	"context"
	"errors"
	"log/slog"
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
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func runCapturedWorkSet(ctx context.Context, o *Orchestrator, namespaces ...string) error {
	items, _, captureErr := o.captureWorkSet(ctx, namespaces)
	return errors.Join(captureErr, o.runWorkSet(ctx, namespaces, items))
}

func testOrchestrator(client *fake.Clientset) *Orchestrator {
	return New(kube.NewClient(client, nil), config.Config{ClusterName: "home", Mode: config.ModeNormal, MaxWorkers: 1, DefaultKeepDaily: 7, DefaultKeepWeekly: 4, DefaultSnapshotClass: "snap", BackupInterval: time.Hour, PruneInterval: time.Hour, WorkerActiveDeadline: time.Minute, ResticImage: "example/repo:v1"}, slog.Default())
}

func testRunID(t *testing.T, tail string) run.ID {
	t.Helper()
	id, err := run.ParseID("20260804t120000.000000000z-" + tail)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func ptrBool(v bool) *bool { return &v }

func workerFixture(t *testing.T, name, source string, operation run.Operation, terminal bool, message string) (*batchv1.Job, *corev1.Pod) {
	t.Helper()
	return workerFixtureForRun(t, name, source, operation, terminal, message, testRunID(t, "0123456789abcdef"), false, false)
}

func terminalBackupFixture(t *testing.T, name string, id run.ID, message string, verify, prune bool) (*batchv1.Job, *corev1.Pod) {
	t.Helper()
	return workerFixtureForRun(t, name, "data", run.OperationBackup, true, message, id, verify, prune)
}

func workerFixtureForRun(t *testing.T, name, source string, operation run.Operation, terminal bool, message string, id run.ID, verify, prune bool) (*batchv1.Job, *corev1.Pod) {
	t.Helper()
	identity := kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: source, Operation: operation}
	spec := kube.WorkerSpec{Name: name, Namespace: "apps", Identity: identity, Image: "example/repo:v1", Args: []string{string(operation)}, ActiveDeadline: time.Minute}
	ref, err := repository.NewRepositoryRef("home", "apps", source)
	if err != nil {
		t.Fatal(err)
	}
	if operation == run.OperationBackup {
		spec.ClonePVCName = resourceName("clone", source, id)
		if verify {
			spec.VerificationPVCName = resourceName("verify", source, id)
		}
		spec.Env = backupWorkerEnv(ref, id, false, verify, run.RetentionPolicy{KeepDaily: 7, KeepWeekly: 4}, prune)
	} else {
		spec.TargetPVCName = source
		spec.Env = restoreWorkerEnv(ref, id, strings.Repeat("a", 64), false)
	}
	job, err := kube.BuildWorkerJob(spec)
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID(name + "-uid")
	job.CreationTimestamp = metav1.NewTime(time.Now())
	if terminal {
		job.Status.Failed = 1
	}
	pod := workerPod(job, terminal, message)
	return job, pod
}

func inspectionFixture(t *testing.T, name, source string, operation run.Operation, terminal bool, message string) (*batchv1.Job, *corev1.Pod) {
	t.Helper()
	id := testRunID(t, "0123456789abcdef")
	ref, err := repository.NewRepositoryRef("home", "apps", source)
	if err != nil {
		t.Fatal(err)
	}
	request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: id, Operation: operation, Repository: ref}
	encoded, err := restic.EncodeInspectionRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	identity := kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: source, Operation: operation}
	job, err := kube.BuildInspectionJob(kube.InspectionJobSpec{Name: name, Namespace: "apps", Identity: identity, Request: request, Image: "example/repo:v1", Args: restic.InspectionArgs(), Env: []corev1.EnvVar{{Name: restic.InspectionRequestEnvironment, Value: encoded}, {Name: restic.InspectionMountRootEnvironment, Value: kube.NFSMountPath}}, ActiveDeadline: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID(name + "-uid")
	job.CreationTimestamp = metav1.NewTime(time.Now())
	if terminal {
		job.Status.Succeeded = 1
	}
	if message == "" && terminal {
		result := repository.InspectionResult{Version: repository.InspectionVersion, RunID: id, Operation: operation, Repository: ref, Status: repository.InspectionRepositoryAbsent}
		encodedResult, err := repository.EncodeInspectionResult(result)
		if err != nil {
			t.Fatal(err)
		}
		message = string(encodedResult)
	}
	return job, workerPod(job, terminal, message)
}

func workerPod(job *batchv1.Job, terminal bool, message string) *corev1.Pod {
	labels := make(map[string]string, len(job.Spec.Template.Labels)+1)
	for key, value := range job.Spec.Template.Labels {
		labels[key] = value
	}
	labels["job-name"] = job.Name
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-pod", Namespace: job.Namespace, Labels: labels, OwnerReferences: []metav1.OwnerReference{{UID: job.UID, Name: job.Name, Kind: "Job", Controller: ptrBool(true)}}}, Spec: job.Spec.Template.Spec, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if terminal {
		pod.Status.Phase = corev1.PodFailed
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: kube.WorkerContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: message}}}}
	}
	return pod
}

func enabledPVC(namespace, name string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, UID: types.UID("source-" + name), Labels: map[string]string{run.LabelEnabled: "true"}},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse("10G")}},
			VolumeName:  "pv-" + name,
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase:    corev1.ClaimBound,
			Capacity: corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse("10Gi")},
		},
	}
}

func fixedIDs() run.IDSource {
	return run.IDSource{Now: func() time.Time { return time.Date(2026, 8, 4, 14, 0, 0, 0, time.UTC) }, NewID: func() (string, error) { return "1111111111111111", nil }}
}

func jobCount(t *testing.T, client *fake.Clientset, namespace string) int {
	t.Helper()
	jobs, err := client.BatchV1().Jobs(namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return len(jobs.Items)
}

func createdJob(t *testing.T, client *fake.Clientset, namespace, name string) (*batchv1.Job, bool) {
	t.Helper()
	for _, action := range client.Actions() {
		if !action.Matches("create", "jobs") || action.GetNamespace() != namespace {
			continue
		}
		job := action.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
		if job.Name == name {
			return job.DeepCopy(), true
		}
	}
	return nil, false
}

var testSnapshotGVR = schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}

func newDynamicClient(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{testSnapshotGVR: "VolumeSnapshotList"}, objects...)
}

func testOrchestratorWithDynamic(client *fake.Clientset, dynamic *dynamicfake.FakeDynamicClient) *Orchestrator {
	o := testOrchestrator(client)
	o.kube = kube.NewClient(client, dynamic)
	return o
}

func fullRunID(t *testing.T, value string) run.ID {
	t.Helper()
	id, err := run.ParseID(value)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (o *Orchestrator) createBackup(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, init bool, state backupState) error {
	spec, err := o.prepareBackupWorker(ctx, pvc, id, init, state)
	if err != nil {
		return err
	}
	if _, err := o.kube.CreateWorker(ctx, spec); err != nil {
		reasons := []run.ProblemReason{run.ProblemWorkerFailed}
		cleanupErr := o.cleanupBackupArtifacts(ctx, pvc.Namespace, spec.Identity)
		if cleanupErr != nil {
			reasons = append(reasons, run.ProblemCleanupFailed)
		}
		return o.backupFailure(ctx, pvc, id, errors.Join(err, cleanupErr), reasons...)
	}
	return nil
}
