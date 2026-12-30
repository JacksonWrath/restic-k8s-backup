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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func copyStringMap(source map[string]string) map[string]string {
	copy := make(map[string]string, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

const (
	testInstance = "homelab"
	testRunID    = "20260804t120000.000000000z-0123456789abcdef"
)

func testIdentity(t *testing.T, operation run.Operation) ManagedIdentity {
	t.Helper()
	id, err := run.ParseID(testRunID)
	if err != nil {
		t.Fatal(err)
	}
	return ManagedIdentity{Instance: testInstance, RunID: id, SourcePVC: "data", Operation: operation}
}

func TestFinalMetadataUsesOnlyRunContractLabels(t *testing.T) {
	identity := testIdentity(t, run.OperationBackup)
	metadata, err := identity.metadata()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		run.LabelManagedBy: run.ManagedByValue,
		run.LabelInstance:  testInstance,
		run.LabelRunID:     testRunID,
		run.LabelSourcePVC: "data",
		run.LabelOperation: string(run.OperationBackup),
	}
	if len(metadata.Labels) != len(want) {
		t.Fatalf("metadata labels = %#v, want only %#v", metadata.Labels, want)
	}
	for key, value := range want {
		if metadata.Labels[key] != value {
			t.Errorf("label %s = %q, want %q", key, metadata.Labels[key], value)
		}
	}
}

func TestListEnabledPVCsAndManagedWorkersNarrowByIdentity(t *testing.T) {
	identity := testIdentity(t, run.OperationBackup)
	stable, err := StableMetadata(testInstance)
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := identity.metadata()
	if err != nil {
		t.Fatal(err)
	}
	other := metadata.Labels
	other = copyStringMap(other)
	other[run.LabelSourcePVC] = "other"
	client := fake.NewSimpleClientset(
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "included", Namespace: "apps", Labels: map[string]string{run.LabelEnabled: "true"}}},
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "excluded", Namespace: "apps", Labels: map[string]string{run.LabelEnabled: "false"}}},
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "wanted", Namespace: "apps", Labels: metadata.Labels}},
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "apps", Labels: other}},
		&batchv1.Job{ObjectMeta: stable.objectMeta("orchestrator", "apps")},
	)
	kubeClient := NewClient(client, nil)
	pvcs, err := kubeClient.ListEnabledPVCs(context.Background(), "apps")
	if err != nil || len(pvcs) != 1 || pvcs[0].Name != "included" {
		t.Fatalf("ListEnabledPVCs = %#v, %v", pvcs, err)
	}
	managed, err := kubeClient.ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance, SourcePVC: "data", Operation: run.OperationBackup})
	if err != nil || len(managed.Workers) != 1 || managed.Workers[0].Job.Name != "wanted" || len(managed.Inspections) != 0 {
		t.Fatalf("ListManagedWork = %#v, %v", managed, err)
	}
}

func TestListManagedWorkFailsClosedForMalformedEphemeralJob(t *testing.T) {
	stable, err := StableMetadata(testInstance)
	if err != nil {
		t.Fatal(err)
	}
	stable.Labels[run.LabelRunID] = ""
	client := fake.NewSimpleClientset(&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "malformed", Namespace: "apps", Labels: stable.Labels}})
	_, err = NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
	if err == nil || !strings.Contains(err.Error(), "run ID") {
		t.Fatalf("malformed ephemeral worker error = %v", err)
	}
}

func TestListManagedWorkAccountsForActivePods(t *testing.T) {
	identity := testIdentity(t, run.OperationBackup)
	metadata, _ := identity.metadata()
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "apps", UID: types.UID("job-uid"), Labels: metadata.Labels}}
	t.Run("active orphan fails closed", func(t *testing.T) {
		orphan := controlledWorkerPod("orphan", job)
		client := fake.NewSimpleClientset(orphan)
		_, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
		if err == nil || !strings.Contains(err.Error(), "inventoried exact Job UID") {
			t.Fatalf("active orphan discovery error = %v", err)
		}
	})
	t.Run("exact controlled Pod is accepted", func(t *testing.T) {
		pod := controlledWorkerPod("controlled", job)
		client := fake.NewSimpleClientset(job, pod)
		managed, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
		if err != nil || len(managed.Workers) != 1 || managed.Workers[0].Job.Name != job.Name || len(managed.Inspections) != 0 {
			t.Fatalf("exact controlled Pod discovery = %#v, %v", managed, err)
		}
	})
	t.Run("Pod appearing after the first Job list triggers one exact refresh", func(t *testing.T) {
		pod := controlledWorkerPod("controlled", job)
		client := fake.NewSimpleClientset(job, pod)
		jobLists := 0
		client.PrependReactor("list", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
			jobLists++
			if jobLists == 1 {
				return true, &batchv1.JobList{}, nil
			}
			return false, nil, nil
		})
		managed, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
		if err != nil || jobLists != 2 || len(managed.Workers) != 1 || managed.Workers[0].Job.Name != job.Name {
			t.Fatalf("refreshed exact discovery = %#v, Job lists=%d, error=%v", managed, jobLists, err)
		}
	})
	t.Run("terminal orphan does not reserve capacity", func(t *testing.T) {
		orphan := controlledWorkerPod("terminal", job)
		orphan.Status.Phase = corev1.PodSucceeded
		client := fake.NewSimpleClientset(orphan)
		managed, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
		if err != nil || len(managed.Workers) != 0 || len(managed.Inspections) != 0 {
			t.Fatalf("terminal orphan discovery = %#v, %v", managed, err)
		}
	})
}

func TestObserveManagedWorkerRequiresExactlyOneMatchingUIDPod(t *testing.T) {
	identity := testIdentity(t, run.OperationBackup)
	metadata, _ := identity.metadata()
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "apps", UID: types.UID("job-uid"), Labels: metadata.Labels}}
	client := fake.NewSimpleClientset(job)
	kubeClient := NewClient(client, nil)
	if _, _, err := kubeClient.ObserveManagedWorker(context.Background(), "apps", "worker", identity); err == nil || !strings.Contains(err.Error(), "0 controlled Pods") {
		t.Fatalf("zero Pod observation error = %v", err)
	}
	pod := controlledWorkerPod("one", job)
	if _, err := client.CoreV1().Pods("apps").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, observed, err := kubeClient.ObserveManagedWorker(context.Background(), "apps", "worker", identity); err != nil || observed.Name != "one" {
		t.Fatalf("single Pod observation = %v, %v", observed, err)
	}
	second := controlledWorkerPod("two", job)
	if _, err := client.CoreV1().Pods("apps").Create(context.Background(), second, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := kubeClient.ObserveManagedWorker(context.Background(), "apps", "worker", identity); err == nil || !strings.Contains(err.Error(), "2 controlled Pods") {
		t.Fatalf("multiple Pod observation error = %v", err)
	}
}

func TestBuildWorkerJobHasFinalLifecycleAndMountContract(t *testing.T) {
	identity := testIdentity(t, run.OperationBackup)
	job, err := BuildWorkerJob(WorkerSpec{Name: "worker", Namespace: "apps", Identity: identity, Image: "example/worker@sha256:abc", ActiveDeadline: 5 * time.Minute, ClonePVCName: "clone", VerificationPVCName: "verify", Args: []string{"backup"}})
	if err != nil {
		t.Fatal(err)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 || job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != 300 || job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("worker Job lifecycle = %#v", job.Spec)
	}
	container := job.Spec.Template.Spec.Containers[0]
	if container.ImagePullPolicy != corev1.PullIfNotPresent || container.TerminationMessagePath != run.TerminationLogPath || container.TerminationMessagePolicy != corev1.TerminationMessageFallbackToLogsOnError {
		t.Fatalf("worker termination handling = %#v", container)
	}
	if envNamed(container.Env, "RESTIC_PASSWORD") == nil || envNamed(container.Env, "RESTIC_PASSWORD").ValueFrom.SecretKeyRef.Name != ManagedCredentialSecretName {
		t.Fatalf("worker credential env = %#v", container.Env)
	}
	want := map[string]struct {
		claim, path string
		readOnly    bool
	}{
		NFSVolumeName:          {ManagedNFSClaimName, NFSMountPath, false},
		CloneVolumeName:        {"clone", CloneMountPath, true},
		VerificationVolumeName: {"verify", VerificationMountPath, false},
	}
	for name, expected := range want {
		volume, mount := workerVolume(container, job, name)
		if volume == nil || mount == nil || volume.ClaimName != expected.claim || volume.ReadOnly != expected.readOnly || mount.MountPath != expected.path || mount.ReadOnly != expected.readOnly {
			t.Errorf("volume %s = %#v / %#v", name, volume, mount)
		}
	}
}

func TestWorkerResultChecksRunAndOperation(t *testing.T) {
	identity := testIdentity(t, run.OperationRestore)
	metadata, _ := identity.metadata()
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "restore", Namespace: "apps", UID: types.UID("job-uid"), Labels: metadata.Labels}}
	job.Status.Succeeded = 1
	result := run.Result{Version: run.ResultVersion, RunID: identity.RunID, Operation: run.OperationRestore, Restore: run.ComponentResult{Attempted: true, Succeeded: true}, RestoreSnapshotID: strings.Repeat("a", run.FullSnapshotIDLength), RestoreCompletedAt: "2026-08-04T12:00:00Z"}
	encoded, err := run.Encode(result)
	if err != nil {
		t.Fatal(err)
	}
	pod := controlledWorkerPod("pod", job)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: WorkerContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: string(encoded)}}}}
	client := fake.NewSimpleClientset(job, pod)
	got, err := NewClient(client, nil).WorkerResult(context.Background(), ManagedWorker{Job: job, Identity: identity, Terminal: true, Succeeded: true})
	if err != nil || got.RestoreSnapshotID != result.RestoreSnapshotID {
		t.Fatalf("WorkerResult = %#v, %v", got, err)
	}
}

func TestDeleteManagedWorkerDeletesExactWorkerOnly(t *testing.T) {
	identity := testIdentity(t, run.OperationBackup)
	metadata, _ := identity.metadata()
	t.Run("success", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "apps", UID: types.UID("job-uid"), Labels: metadata.Labels}}
		pod := controlledWorkerPod("worker-pod", job)
		client := fake.NewSimpleClientset(job, pod)
		if err := NewClient(client, nil).DeleteManagedWorker(context.Background(), "apps", job.Name, identity, time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if _, err := client.BatchV1().Jobs("apps").Get(context.Background(), job.Name, metav1.GetOptions{}); err == nil {
			t.Fatal("managed worker Job survived deletion")
		}
		if _, err := client.CoreV1().Pods("apps").Get(context.Background(), pod.Name, metav1.GetOptions{}); err == nil {
			t.Fatal("managed worker Pod survived deletion")
		}
		for _, action := range client.Actions() {
			if action.GetVerb() == "delete" && action.GetResource().Resource == "jobs" {
				policy := action.(k8stesting.DeleteAction).GetDeleteOptions().PropagationPolicy
				if policy == nil || *policy != metav1.DeletePropagationForeground {
					t.Fatalf("Job deletion propagation policy=%v, want foreground", policy)
				}
				return
			}
		}
		t.Fatal("managed worker Job delete action not found")
	})
	t.Run("waits for Pod disappearance", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "apps", UID: types.UID("job-uid"), Labels: metadata.Labels}}
		pod := controlledWorkerPod("worker-pod", job)
		client := fake.NewSimpleClientset(job, pod)
		client.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, nil
		})
		gets := 0
		client.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			gets++
			if gets == 2 {
				if err := client.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), "apps", pod.Name); err != nil {
					return true, nil, err
				}
			}
			return false, nil, nil
		})
		if err := NewClient(client, nil).DeleteManagedWorker(context.Background(), "apps", job.Name, identity, time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if gets < 2 {
			t.Fatalf("Pod deletion checks=%d, want at least 2", gets)
		}
	})
	t.Run("unmanaged collision", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "apps", UID: types.UID("job-uid")}}
		client := fake.NewSimpleClientset(job)
		err := NewClient(client, nil).DeleteManagedWorker(context.Background(), "apps", job.Name, identity, time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "refuse") {
			t.Fatalf("unmanaged collision error = %v", err)
		}
		assertNoDeleteActions(t, client.Actions())
	})
	t.Run("uncertain Pod", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "apps", UID: types.UID("job-uid"), Labels: metadata.Labels}}
		pod := controlledWorkerPod("worker-pod", job)
		pod.OwnerReferences[0].UID = types.UID("other-job")
		client := fake.NewSimpleClientset(job, pod)
		err := NewClient(client, nil).DeleteManagedWorker(context.Background(), "apps", job.Name, identity, time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "uncertain") {
			t.Fatalf("uncertain Pod error = %v", err)
		}
		assertNoDeleteActions(t, client.Actions())
	})
	for _, tc := range []struct {
		name     string
		terminal bool
	}{
		{name: "missing Job with active Pod"},
		{name: "missing Job with terminal Pod", terminal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orphan := controlledWorkerPod("orphan", &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "apps", UID: types.UID("job-uid"), Labels: metadata.Labels}})
			if tc.terminal {
				orphan.Status.Phase = corev1.PodSucceeded
			}
			client := fake.NewSimpleClientset(orphan)
			err := NewClient(client, nil).DeleteManagedWorker(context.Background(), "apps", "worker", identity, time.Millisecond)
			if err == nil || !strings.Contains(err.Error(), "still carries run ID") {
				t.Fatalf("missing Job preflight error = %v", err)
			}
			assertNoDeleteActions(t, client.Actions())
		})
	}
}

func TestFinalBuildersRejectContradictorySourcePVC(t *testing.T) {
	backup := testIdentity(t, run.OperationBackup)
	if _, err := BuildManagedVolumeSnapshot(SnapshotSpec{Name: "snapshot", Namespace: "apps", Identity: backup, SourcePVCName: "other", SnapshotClass: "class"}); err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("contradictory snapshot source error = %v", err)
	}
	source := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "apps"}}
	if _, err := BuildManagedPVC(ManagedPVCSpec{Name: "clone", SourcePVC: source, Identity: backup, SnapshotName: "snapshot"}); err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("contradictory clone source error = %v", err)
	}
	restore := testIdentity(t, run.OperationRestore)
	if _, err := BuildWorkerJob(WorkerSpec{Name: "restore", Namespace: "apps", Identity: restore, Image: "image", ActiveDeadline: time.Minute, TargetPVCName: "other"}); err == nil || !strings.Contains(err.Error(), "restore worker") {
		t.Fatalf("contradictory restore target error = %v", err)
	}
}

func TestBuildManagedVolumeSnapshotCreatesWithDynamicClient(t *testing.T) {
	identity := testIdentity(t, run.OperationBackup)
	snapshot, err := BuildManagedVolumeSnapshot(SnapshotSpec{Name: "snapshot", Namespace: "apps", Identity: identity, SourcePVCName: identity.SourcePVC, SnapshotClass: "class"})
	if err != nil {
		t.Fatal(err)
	}
	dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{volumeSnapshotGVR: "VolumeSnapshotList"})
	created, err := dynamic.Resource(volumeSnapshotGVR).Namespace(snapshot.GetNamespace()).Create(context.Background(), snapshot, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create VolumeSnapshot through dynamic client: %v", err)
	}
	if got := created.GetLabels()[run.LabelManagedBy]; got != run.ManagedByValue {
		t.Fatalf("managed-by label = %q", got)
	}
}

func TestManagedNFSOnlyCreatesBothOrReusesExactPair(t *testing.T) {
	pv, pvc, err := BuildManagedNFSInfrastructure(ManagedNFSInfrastructureSpec{Namespace: "apps", Instance: testInstance, Server: "nfs", Share: "/export", CSIDriver: "nfs.csi.k8s.io"})
	if err != nil {
		t.Fatal(err)
	}
	if pv.Labels[run.LabelNamespace] != pvc.Namespace {
		t.Fatal("new PV does not identify the claim namespace")
	}
	if _, found := pvc.Labels[run.LabelNamespace]; found {
		t.Fatal("PV namespace label leaked onto the namespaced claim")
	}
	client := fake.NewSimpleClientset()
	kubeClient := NewClient(client, nil)
	if err := kubeClient.EnsureManagedNFSInfrastructure(context.Background(), pv, pvc, testInstance); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.EnsureManagedNFSInfrastructure(context.Background(), pv, pvc, testInstance); err != nil {
		t.Fatalf("exact reuse: %v", err)
	}
	currentPV, err := client.CoreV1().PersistentVolumes().Get(context.Background(), pv.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	currentPV.Spec.MountOptions = []string{"nfsvers=4"} // not part of configured export identity
	if _, err := client.CoreV1().PersistentVolumes().Update(context.Background(), currentPV, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.EnsureManagedNFSInfrastructure(context.Background(), pv, pvc, testInstance); err != nil {
		t.Fatalf("reuse with irrelevant defaulted field: %v", err)
	}
	partialClient := fake.NewSimpleClientset(pv)
	err = NewClient(partialClient, nil).EnsureManagedNFSInfrastructure(context.Background(), pv, pvc, testInstance)
	if err == nil || !strings.Contains(err.Error(), "partial") {
		t.Fatalf("partial pair error = %v", err)
	}
	if _, getErr := partialClient.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), pvc.Name, metav1.GetOptions{}); getErr == nil {
		t.Fatal("partial pair was repaired by creating a PVC")
	}
}

func TestManagedCredentialRejectsUnmanagedCollision(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: ManagedCredentialSecretName, Namespace: "apps"}})
	err := NewClient(client, nil).CreateManagedCredentialSecret(context.Background(), "apps", testInstance, "password")
	if err == nil || !strings.Contains(err.Error(), "left untouched") {
		t.Fatalf("credential collision error = %v", err)
	}
}

func cleanupNFSPair(t *testing.T) (*corev1.PersistentVolume, *corev1.PersistentVolumeClaim) {
	t.Helper()
	pv, pvc, err := BuildManagedNFSInfrastructure(ManagedNFSInfrastructureSpec{
		Namespace: "apps", Instance: testInstance, Server: "nfs.example.test", Share: "/export", CSIDriver: "nfs.csi.k8s.io",
	})
	if err != nil {
		t.Fatal(err)
	}
	pv.UID = "pv-uid"
	return pv, pvc
}

func cleanupApps(typed *fake.Clientset) error {
	dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{volumeSnapshotGVR: "VolumeSnapshotList"})
	return NewClient(typed, dynamic).CleanupManagedInstallation(context.Background(), "apps", testInstance)
}

func TestCleanupManagedInstallationPreservesActiveNFSMountAndPV(t *testing.T) {
	stable, err := StableMetadata(testInstance)
	if err != nil {
		t.Fatal(err)
	}
	identity := testIdentity(t, run.OperationBackup)
	ephemeral, _ := identity.metadata()
	nfsPV, nfsPVC := cleanupNFSPair(t)
	clone := &corev1.PersistentVolumeClaim{ObjectMeta: ephemeral.objectMeta("clone", "apps")}
	workerJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: "apps", UID: types.UID("worker-job"), Labels: ephemeral.Labels}}
	workerPod := controlledWorkerPod("worker-pod", workerJob)
	orchestratorJob := &batchv1.Job{ObjectMeta: stable.objectMeta("orchestrator", "apps")}
	orchestratorPod := &corev1.Pod{ObjectMeta: stable.objectMeta("orchestrator-pod", "apps")}
	exporter := &corev1.Pod{ObjectMeta: stable.objectMeta("metrics", "apps")}
	exporter.Labels["app.kubernetes.io/component"] = "backup-metrics-exporter"
	activePod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "active", Namespace: "apps"}, Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "nfs", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: nfsPVC.Name}}}}}}
	typed := fake.NewSimpleClientset(nfsPV, nfsPVC, clone, workerJob, workerPod, orchestratorJob, orchestratorPod, exporter, activePod, &corev1.Secret{ObjectMeta: stable.objectMeta("credential", "apps")})
	if err := cleanupApps(typed); err != nil {
		t.Fatal(err)
	}
	if _, err := typed.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), clone.Name, metav1.GetOptions{}); err == nil {
		t.Fatal("ephemeral clone PVC survived cleanup")
	}
	if _, err := typed.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), nfsPVC.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("active NFS PVC was deleted: %v", err)
	}
	if _, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), nfsPV.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("PV backing an active NFS PVC was deleted: %v", err)
	}
	if _, err := typed.CoreV1().Secrets("apps").Get(context.Background(), "credential", metav1.GetOptions{}); err == nil {
		t.Fatal("managed Secret survived cleanup")
	}
	if _, err := typed.CoreV1().Pods("apps").Get(context.Background(), exporter.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("exporter was deleted: %v", err)
	}
	if _, err := typed.BatchV1().Jobs("apps").Get(context.Background(), orchestratorJob.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("stable-only orchestrator Job was deleted: %v", err)
	}
	if _, err := typed.CoreV1().Pods("apps").Get(context.Background(), orchestratorPod.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("stable-only orchestrator Pod was deleted: %v", err)
	}
	if _, err := typed.BatchV1().Jobs("apps").Get(context.Background(), workerJob.Name, metav1.GetOptions{}); err == nil {
		t.Fatal("ephemeral worker Job survived cleanup")
	}
	if _, err := typed.CoreV1().Pods("apps").Get(context.Background(), workerPod.Name, metav1.GetOptions{}); err == nil {
		t.Fatal("ephemeral worker Pod survived cleanup")
	}
	assertJobDeletedBeforePod(t, typed.Actions(), workerJob.Name, workerPod.Name)
}

func TestCleanupManagedInstallationPreservesAmbiguousPVs(t *testing.T) {
	for name, ref := range map[string]*corev1.ObjectReference{
		"missing reference": nil,
		"missing namespace": {Name: ManagedNFSClaimName},
		"missing name":      {Namespace: "apps"},
		"invalid name":      {Namespace: "apps", Name: "invalid/name"},
		"field reference":   {Namespace: "apps", Name: ManagedNFSClaimName, FieldPath: "spec.volumeName"},
		"wrong kind":        {Namespace: "apps", Name: ManagedNFSClaimName, Kind: "Pod"},
		"wrong API version": {Namespace: "apps", Name: ManagedNFSClaimName, APIVersion: "apps/v1"},
	} {
		t.Run(name, func(t *testing.T) {
			pv, _ := cleanupNFSPair(t)
			pv.Spec.ClaimRef = ref
			typed := fake.NewSimpleClientset(pv)
			if err := cleanupApps(typed); err != nil {
				t.Fatal(err)
			}
			assertNoDeleteActions(t, typed.Actions())
		})
	}
}

func TestCleanupManagedInstallationRechecksPVBeforeDeletion(t *testing.T) {
	pv, _ := cleanupNFSPair(t)
	for _, tt := range []struct {
		name                  string
		change                func(*corev1.PersistentVolume)
		wantDelete, wantError bool
	}{
		{name: "prebound without PVC", wantDelete: true},
		{name: "missing reference", change: func(pv *corev1.PersistentVolume) { pv.Spec.ClaimRef = nil }},
		{name: "foreign namespace", change: func(pv *corev1.PersistentVolume) { pv.Spec.ClaimRef.Namespace = "other" }},
		{name: "lost namespace label", change: func(pv *corev1.PersistentVolume) { delete(pv.Labels, run.LabelNamespace) }},
		{name: "changed namespace label", change: func(pv *corev1.PersistentVolume) { pv.Labels[run.LabelNamespace] = "other" }},
		{name: "lost management label", change: func(pv *corev1.PersistentVolume) { delete(pv.Labels, run.LabelManagedBy) }, wantError: true},
		{name: "changed instance", change: func(pv *corev1.PersistentVolume) { pv.Labels[run.LabelInstance] = "other" }, wantError: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			typed := fake.NewSimpleClientset(pv)
			fresh := pv.DeepCopy()
			if tt.change != nil {
				tt.change(fresh)
			}
			typed.PrependReactor("get", "persistentvolumes", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, fresh, nil
			})
			err := cleanupApps(typed)
			if (err != nil) != tt.wantError {
				t.Fatalf("cleanup error = %v, want error = %t", err, tt.wantError)
			}
			if !tt.wantDelete {
				assertNoDeleteActions(t, typed.Actions())
				return
			}
			for _, action := range typed.Actions() {
				if action.Matches("delete", "persistentvolumes") {
					request := action.(k8stesting.DeleteAction)
					pre := request.GetDeleteOptions().Preconditions
					if request.GetName() != pv.Name || pre == nil || pre.UID == nil || *pre.UID != fresh.UID {
						t.Fatalf("PV deletion did not target the checked UID of %s", pv.Name)
					}
					return
				}
			}
			t.Fatal("no deletion requested for prebound PV without a PVC")
		})
	}
}

func controlledWorkerPod(name string, job *batchv1.Job) *corev1.Pod {
	labels := copyStringMap(job.Labels)
	labels["job-name"] = job.Name
	controller := true
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: job.Namespace, UID: types.UID(name), Labels: labels, OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID, Controller: &controller}}}}
}

func envNamed(env []corev1.EnvVar, name string) *corev1.EnvVar {
	for index := range env {
		if env[index].Name == name {
			return &env[index]
		}
	}
	return nil
}

func workerVolume(container corev1.Container, job *batchv1.Job, name string) (*corev1.PersistentVolumeClaimVolumeSource, *corev1.VolumeMount) {
	var volume *corev1.PersistentVolumeClaimVolumeSource
	for _, candidate := range job.Spec.Template.Spec.Volumes {
		if candidate.Name == name {
			volume = candidate.PersistentVolumeClaim
		}
	}
	for index := range container.VolumeMounts {
		if container.VolumeMounts[index].Name == name {
			return volume, &container.VolumeMounts[index]
		}
	}
	return volume, nil
}

func assertNoDeleteActions(t *testing.T, actions []k8stesting.Action) {
	t.Helper()
	for _, action := range actions {
		if action.GetVerb() == "delete" {
			t.Fatalf("unexpected delete action: %s %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
}

func assertJobDeletedBeforePod(t *testing.T, actions []k8stesting.Action, jobName, podName string) {
	t.Helper()
	jobDelete, podDelete := -1, -1
	for index, action := range actions {
		deleteAction, ok := action.(k8stesting.DeleteAction)
		if !ok {
			continue
		}
		switch {
		case action.GetResource().Resource == "jobs" && deleteAction.GetName() == jobName:
			jobDelete = index
		case action.GetResource().Resource == "pods" && deleteAction.GetName() == podName:
			podDelete = index
		}
	}
	if jobDelete < 0 || podDelete < 0 || jobDelete >= podDelete {
		t.Fatalf("worker cleanup deletion order: Job action=%d Pod action=%d", jobDelete, podDelete)
	}
}
