package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestCleanupAllManagedResources(t *testing.T) {
	t.Parallel()

	nfsPV, nfsPVC, err := kube.BuildNFSResources(kube.NFSInfrastructureSpec{
		Namespace: "ns-1",
		Server:    "nfs.internal",
		Share:     "/exports/restic",
		CSIDriver: "nfs.csi.k8s.io",
	})
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-1"}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name:      kube.RunnerCredentialSecretName,
			Namespace: "ns-1",
			Labels: map[string]string{
				managedByLabel: managedByValue,
				stageLabel:     string(pipeline.StageCredentials),
			},
		}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "source-password", Namespace: "ns-1"}},
		nfsPV,
		&corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "unmanaged-pv",
				Labels: map[string]string{"other-label": "value"},
			},
		},
		nfsPVC,
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "unmanaged-pvc",
				Namespace: "ns-1",
				Labels:    map[string]string{"other-label": "value"},
			},
		},
	)

	dynamicClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}: "VolumeSnapshotList",
	})
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, dynamicClient),
		config: config.Config{
			Namespace:               "ns-1",
			CleanupManagedResources: true,
			NFSServer:               "nfs.internal",
			NFSPath:                 "/exports/restic",
			NFSCSIDriver:            "nfs.csi.k8s.io",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := o.cleanupAllManagedResources(context.Background()); err != nil {
		t.Fatalf("cleanupAllManagedResources returned error: %v", err)
	}

	pvs, err := client.CoreV1().PersistentVolumes().List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list PVs returned error: %v", err)
	}
	if len(pvs.Items) != 1 || pvs.Items[0].Name != "unmanaged-pv" {
		t.Fatalf("expected only unmanaged-pv remaining, got %v", pvs.Items)
	}

	pvcs, err := client.CoreV1().PersistentVolumeClaims("ns-1").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list PVCs returned error: %v", err)
	}
	if len(pvcs.Items) != 1 || pvcs.Items[0].Name != "unmanaged-pvc" {
		t.Fatalf("expected only unmanaged-pvc remaining, got %v", pvcs.Items)
	}
	secrets, err := client.CoreV1().Secrets("ns-1").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list Secrets returned error: %v", err)
	}
	if len(secrets.Items) != 1 || secrets.Items[0].Name != "source-password" {
		t.Fatalf("expected only source-password Secret remaining, got %v", secrets.Items)
	}
}

func TestCleanupAllManagedResourcesPreservesNFSWithoutConfiguration(t *testing.T) {
	t.Parallel()

	nfsPV, nfsPVC, err := kube.BuildNFSResources(kube.NFSInfrastructureSpec{
		Namespace: "ns-1",
		Server:    "nfs.internal",
		Share:     "/exports/restic",
		CSIDriver: "nfs.csi.k8s.io",
	})
	if err != nil {
		t.Fatal(err)
	}
	pipelinePVC := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name:      "backup-clone-data",
		Namespace: "ns-1",
		Labels: map[string]string{
			managedByLabel: managedByValue,
			stageLabel:     string(pipeline.StageClone),
		},
	}}
	client := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-1"}},
		nfsPV,
		nfsPVC,
		pipelinePVC,
	)
	dynamicClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}: "VolumeSnapshotList",
	})
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, dynamicClient),
		config: config.Config{
			Namespace:               "ns-1",
			CleanupManagedResources: true,
			NFSSubpath:              "subpath-without-base-path",
			NFSCSIDriver:            "nfs.csi.k8s.io",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	err = o.cleanupAllManagedResources(context.Background())
	if err == nil || !strings.Contains(err.Error(), "cleanup configuration is insufficient") || !strings.Contains(err.Error(), "--nfs-path is required") {
		t.Fatalf("cleanupAllManagedResources error = %v, want actionable missing NFS configuration", err)
	}
	if _, getErr := client.CoreV1().PersistentVolumeClaims("ns-1").Get(context.Background(), pipelinePVC.Name, metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
		t.Fatalf("independently validated pipeline PVC cleanup error = %v, want not found", getErr)
	}
	if _, getErr := client.CoreV1().PersistentVolumes().Get(context.Background(), nfsPV.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("NFS PV was not preserved: %v", getErr)
	}
	if _, getErr := client.CoreV1().PersistentVolumeClaims("ns-1").Get(context.Background(), nfsPVC.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("NFS PVC was not preserved: %v", getErr)
	}
}

func TestCleanupAllManagedResourcesTimesOutOnStuckPodAndStopsDependentDeletion(t *testing.T) {
	t.Parallel()

	job := managedCleanupJob("stuck-job")
	pod := terminatedRunnerPod("stuck-pod", job.Namespace, job.Name, "restic", 0, "")
	pvc := managedCleanupPVC("derived-pvc")
	typed := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: job.Namespace}},
		job,
		pod,
		pvc,
	)
	// Simulate an API server accepting deletion while a finalizer keeps the Pod
	// visible indefinitely.
	typed.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})
	o := managedCleanupOrchestrator(typed, 40*time.Millisecond)

	started := time.Now()
	err := o.cleanupAllManagedResources(context.Background())
	if err == nil || !strings.Contains(err.Error(), "exceeded its 40ms deadline") || !strings.Contains(err.Error(), job.Name) {
		t.Fatalf("cleanupAllManagedResources error = %v, want actionable bounded timeout for %s", err, job.Name)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("cleanup exceeded bounded test window: %s", elapsed)
	}
	if _, getErr := typed.BatchV1().Jobs(job.Namespace).Get(context.Background(), job.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("Job evidence was deleted while its Pod remained: %v", getErr)
	}
	if _, getErr := typed.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("stuck Pod is no longer inspectable: %v", getErr)
	}
	if _, getErr := typed.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("dependent PVC was deleted after runner timeout: %v", getErr)
	}
}

func TestCleanupAllManagedResourcesInventoryFailureCausesNoMutation(t *testing.T) {
	t.Parallel()

	job := managedCleanupJob("preserved-job")
	pod := terminatedRunnerPod("preserved-pod", job.Namespace, job.Name, "restic", 0, "")
	typed := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: job.Namespace}},
		job,
		pod,
	)
	typed.PrependReactor("list", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "persistentvolumeclaims"}, "", errors.New("denied"))
	})
	o := managedCleanupOrchestrator(typed, time.Second)
	actionStart := len(typed.Actions())

	err := o.cleanupAllManagedResources(context.Background())
	if err == nil || !strings.Contains(err.Error(), "preflight managed cleanup inventory") || !strings.Contains(err.Error(), "list managed PVCs") {
		t.Fatalf("cleanupAllManagedResources error = %v, want inventory failure", err)
	}
	for _, action := range typed.Actions()[actionStart:] {
		if action.GetVerb() == "delete" {
			t.Fatalf("cleanup mutated resources after failed inventory: %#v", typed.Actions()[actionStart:])
		}
	}
}

func TestCleanupAllManagedResourcesJoinsIndependentRunnerErrors(t *testing.T) {
	t.Parallel()

	jobA := managedCleanupJob("job-a")
	jobB := managedCleanupJob("job-b")
	podA := terminatedRunnerPod("pod-a", jobA.Namespace, jobA.Name, "restic", 0, "")
	podB := terminatedRunnerPod("pod-b", jobB.Namespace, jobB.Name, "restic", 0, "")
	pvc := managedCleanupPVC("derived-pvc")
	typed := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: jobA.Namespace}},
		jobA,
		jobB,
		podA,
		podB,
		pvc,
	)
	typed.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		name := action.(k8stesting.DeleteAction).GetName()
		return true, nil, fmt.Errorf("injected deletion failure for %s", name)
	})
	o := managedCleanupOrchestrator(typed, time.Second)

	err := o.cleanupAllManagedResources(context.Background())
	if err == nil || !strings.Contains(err.Error(), jobA.Name) || !strings.Contains(err.Error(), jobB.Name) || !strings.Contains(err.Error(), "later cleanup phases were preserved") {
		t.Fatalf("cleanupAllManagedResources error = %v, want joined runner errors and dependency stop", err)
	}
	if _, getErr := typed.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("dependent PVC was deleted after runner cleanup errors: %v", getErr)
	}
}

func TestCleanupAllManagedResourcesHonorsCancellationWithoutBackgroundEscape(t *testing.T) {
	t.Parallel()

	job := managedCleanupJob("cancel-job")
	pod := terminatedRunnerPod("cancel-pod", job.Namespace, job.Name, "restic", 0, "")
	typed := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: job.Namespace}},
		job,
		pod,
	)
	deleteStarted := make(chan struct{})
	typed.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		close(deleteStarted)
		return true, nil, nil
	})
	o := managedCleanupOrchestrator(typed, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-deleteStarted
		cancel()
	}()

	err := o.cleanupAllManagedResources(ctx)
	if err == nil || !strings.Contains(err.Error(), "cleanup was canceled") {
		t.Fatalf("cleanupAllManagedResources error = %v, want cancellation", err)
	}
	if _, getErr := typed.BatchV1().Jobs(job.Namespace).Get(context.Background(), job.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("Job evidence was deleted after cancellation: %v", getErr)
	}
}

func managedCleanupJob(name string) *batchv1.Job {
	return &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: "ns-1", UID: types.UID(name + "-uid"),
		Labels: map[string]string{managedByLabel: managedByValue, stageLabel: string(pipeline.StageBackup)},
	}}
}

func managedCleanupPVC(name string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: "ns-1",
		Labels: map[string]string{managedByLabel: managedByValue, stageLabel: string(pipeline.StageClone)},
	}}
}

func managedCleanupOrchestrator(typed *fake.Clientset, timeout time.Duration) *Orchestrator {
	dynamicClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}: "VolumeSnapshotList",
	})
	return &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamicClient),
		config: config.Config{
			Namespace:               "ns-1",
			CleanupManagedResources: true,
			CleanupTimeout:          timeout,
			NFSServer:               "nfs.internal",
			NFSPath:                 "/exports/restic",
			NFSCSIDriver:            "nfs.csi.k8s.io",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}
