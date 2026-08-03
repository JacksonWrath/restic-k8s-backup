package orchestrator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestRunWithNoWorkDoesNotReadSourcePassword(t *testing.T) {
	t.Parallel()

	typed := fake.NewSimpleClientset()
	typed.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("source password must not be read")
	})
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient()),
		config: config.Config{
			Namespace: "apps", ResticSecretNamespace: "controller", ResticSecretName: "source", ResticSecretKey: "password",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := o.Run(context.Background()); err != nil {
		t.Fatalf("Run returned error for idle scope: %v", err)
	}
	assertNoRunnerPrerequisiteActions(t, typed.Actions())
}

func TestRunCleanupOnlyDoesNotReconcileRunnerPrerequisites(t *testing.T) {
	t.Parallel()

	fixture := newBackupDiscoveryFixture(t)
	fixture.source.Labels = map[string]string{backupEnabledLabel: "true"}
	fixture.source.Annotations = successfulBackupFinalization(fixture.identity.PipelineID, strings.Repeat("a", 64))
	typed := fake.NewSimpleClientset(fixture.source)
	dynamic := newSnapshotDynamicClient(fixture.snapshot)
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamic),
		config: config.Config{
			Namespace: fixture.source.Namespace, ResticSecretNamespace: "controller", ResticSecretName: "missing", ResticSecretKey: "password",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := o.Run(context.Background()); err != nil {
		t.Fatalf("cleanup-only Run returned error: %v", err)
	}
	assertNoRunnerPrerequisiteActions(t, typed.Actions())
	deletedSnapshot := false
	for _, action := range dynamic.Actions() {
		if action.GetVerb() == "delete" && action.GetResource().Resource == "volumesnapshots" {
			deletedSnapshot = true
		}
	}
	if !deletedSnapshot {
		t.Fatal("cleanup-only Run did not delete the remaining VolumeSnapshot")
	}
}

func TestRunNeedsAttentionDoesNotReconcileRunnerPrerequisites(t *testing.T) {
	t.Parallel()

	fixture := newBackupDiscoveryFixture(t)
	fixture.source.Labels = map[string]string{backupEnabledLabel: "true"}
	if err := unstructured.SetNestedField(fixture.snapshot.Object, "other-pvc", "spec", "source", "persistentVolumeClaimName"); err != nil {
		t.Fatal(err)
	}
	typed := fake.NewSimpleClientset(fixture.source)
	dynamic := newSnapshotDynamicClient(fixture.snapshot)
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamic),
		config: config.Config{
			Namespace: fixture.source.Namespace, ResticSecretNamespace: "controller", ResticSecretName: "missing", ResticSecretKey: "password",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	err := o.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "needs attention") {
		t.Fatalf("Run error = %v, want needs-attention result", err)
	}
	assertNoRunnerPrerequisiteActions(t, typed.Actions())
	assertNoMutations(t, dynamic.Actions())
}

func TestRunRestoreOnlyFilteredWorkDoesNotReconcileRunnerPrerequisites(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data", Namespace: "apps", Labels: map[string]string{backupEnabledLabel: "true"},
		Annotations: map[string]string{lastBackupAtAnnotation: "2026-08-01T12:00:00Z"},
	}}
	typed := fake.NewSimpleClientset(pvc)
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient()),
		config: config.Config{
			Namespace: "apps", RestoreOnly: true, ResticSecretNamespace: "controller", ResticSecretName: "missing", ResticSecretKey: "password",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := o.Run(context.Background()); err != nil {
		t.Fatalf("restore-only filtered Run returned error: %v", err)
	}
	assertNoRunnerPrerequisiteActions(t, typed.Actions())
}

func TestEnsureRunnerPrerequisitesForReadyBackupAndRestore(t *testing.T) {
	t.Parallel()

	for _, operation := range []pipeline.Operation{pipeline.OperationBackup, pipeline.OperationRestore} {
		operation := operation
		t.Run(string(operation), func(t *testing.T) {
			t.Parallel()
			sourceSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "source", Namespace: "controller"}, Data: map[string][]byte{"password": []byte("secret")}}
			typed := fake.NewSimpleClientset(sourceSecret)
			o := &Orchestrator{
				kubeClient: kube.NewClient(typed, nil),
				config: config.Config{
					ResticSecretNamespace: "controller", ResticSecretName: "source", ResticSecretKey: "password",
					NFSServer: "nfs.internal", NFSPath: "/exports/restic", NFSCSIDriver: "nfs.csi.k8s.io",
				},
				logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			state, err := pipeline.Ready(pipeline.Identity{SourcePVC: "data", PipelineID: "pipeline", Operation: operation})
			if err != nil {
				t.Fatal(err)
			}
			work := []pipelineWork{{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}, state: state}}
			if err := o.ensureRunnerPrerequisites(context.Background(), work); err != nil {
				t.Fatalf("ensureRunnerPrerequisites returned error: %v", err)
			}
			if _, err := typed.CoreV1().Secrets("apps").Get(context.Background(), kube.RunnerCredentialSecretName, metav1.GetOptions{}); err != nil {
				t.Fatalf("runner credential was not reconciled: %v", err)
			}
			if _, err := typed.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), kube.NFSClaimName, metav1.GetOptions{}); err != nil {
				t.Fatalf("NFS PVC was not reconciled: %v", err)
			}
			if _, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), kube.NFSPVName("apps"), metav1.GetOptions{}); err != nil {
				t.Fatalf("NFS PV was not reconciled: %v", err)
			}
		})
	}
}

func assertNoRunnerPrerequisiteActions(t *testing.T, actions []k8stesting.Action) {
	t.Helper()
	for _, action := range actions {
		resource := action.GetResource().Resource
		if resource == "secrets" && (action.GetVerb() == "get" || action.GetVerb() == "create" || action.GetVerb() == "update") {
			t.Fatalf("runner credential prerequisite action occurred: %s %s", action.GetVerb(), resource)
		}
		if (resource == "persistentvolumes" || resource == "persistentvolumeclaims") && (action.GetVerb() == "create" || action.GetVerb() == "update") {
			t.Fatalf("NFS prerequisite action occurred: %s %s", action.GetVerb(), resource)
		}
	}
}

func TestListBackupPVCsAcrossNamespacesSkipsForbidden(t *testing.T) {
	t.Parallel()

	client := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "allowed-a"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "blocked"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "allowed-b"}},
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-a",
				Namespace: "allowed-a",
				Labels:    map[string]string{backupEnabledLabel: "true"},
			},
		},
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-b",
				Namespace: "allowed-b",
				Labels:    map[string]string{backupEnabledLabel: "true"},
			},
		},
	)

	client.PrependReactor("list", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetNamespace() != "blocked" {
			return false, nil, nil
		}
		return true, nil, apierrors.NewForbidden(
			schema.GroupResource{Group: "", Resource: "persistentvolumeclaims"},
			"",
			nil,
		)
	})

	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config: config.Config{
			Namespace: "",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	pvcs, err := orchestrator.listBackupPVCsInNamespaces(context.Background(), []string{"allowed-a", "blocked", "allowed-b"})
	if err != nil {
		t.Fatalf("listBackupPVCsInNamespaces returned error: %v", err)
	}

	if len(pvcs.Items) != 2 {
		t.Fatalf("expected 2 PVCs, got %d", len(pvcs.Items))
	}

	got := map[string]bool{}
	for _, pvc := range pvcs.Items {
		got[pvc.Namespace+"/"+pvc.Name] = true
	}

	for _, key := range []string{"allowed-a/pvc-a", "allowed-b/pvc-b"} {
		if !got[key] {
			t.Fatalf("expected PVC %s to be returned", key)
		}
	}
}

func TestListTargetNamespacesSingleNamespace(t *testing.T) {
	t.Parallel()

	orchestrator := &Orchestrator{
		config: config.Config{
			Namespace: "app-space",
		},
	}

	namespaces, err := orchestrator.listTargetNamespaces(context.Background())
	if err != nil {
		t.Fatalf("listTargetNamespaces returned error: %v", err)
	}

	if len(namespaces) != 1 || namespaces[0] != "app-space" {
		t.Fatalf("expected only app-space, got %v", namespaces)
	}
}

func TestRunDryRunDoesNotLoadResticPassword(t *testing.T) {
	t.Parallel()

	client := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps"}},
	)
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config: config.Config{
			Namespace: "apps",
			DryRun:    true,
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := o.Run(context.Background()); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	for _, action := range client.Actions() {
		if action.GetResource().Resource == "secrets" {
			t.Fatalf("dry-run unexpectedly accessed Secrets: %s %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
}
