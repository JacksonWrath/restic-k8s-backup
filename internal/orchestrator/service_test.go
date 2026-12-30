package orchestrator

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestNewSuppliesPerOrchestratorRuntimeDefaults(t *testing.T) {
	o := testOrchestrator(fake.NewSimpleClientset())
	if o.now == nil || o.ids.NewID == nil {
		t.Fatal("clock or run-ID source was not supplied")
	}
	if o.pollInterval != defaultPollInterval {
		t.Fatalf("poll interval=%s, want %s", o.pollInterval, defaultPollInterval)
	}
}

func TestJoinNFS(t *testing.T) {
	tests := map[string]struct {
		root string
		sub  string
		want string
	}{
		"root export":              {root: "/", want: "/"},
		"root export with subpath": {root: "/", sub: "/data/", want: "/data"},
		"export with subpath":      {root: "/exports/", sub: "/data/", want: "/exports/data"},
		"export without subpath":   {root: "/exports/", want: "/exports"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := joinNFS(tt.root, tt.sub); got != tt.want {
				t.Fatalf("joinNFS(%q, %q) = %q, want %q", tt.root, tt.sub, got, tt.want)
			}
		})
	}
}

func TestRunNormalPreparesNamespaceAndContinuesIndependentPVCs(t *testing.T) {
	bad := enabledPVC("apps", "bad")
	bad.Annotations = map[string]string{run.AnnotationForceBackup: "invalid"}
	good := enabledPVC("apps", "good")
	client := fake.NewSimpleClientset(runtimeSourceSecret(), bad, good)
	o := runtimeOrchestrator(client, config.ModeNormal, "apps")

	err := o.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "apps/bad") {
		t.Fatalf("normal Run error = %v, want independent PVC failure", err)
	}
	if _, err := client.CoreV1().PersistentVolumes().Get(context.Background(), "backup-nfs-pv-apps", metav1.GetOptions{}); err != nil {
		t.Fatalf("normal Run did not prepare managed NFS infrastructure: %v", err)
	}
	if _, err := client.CoreV1().Secrets("apps").Get(context.Background(), "backup-restic-credentials", metav1.GetOptions{}); err != nil {
		t.Fatalf("normal Run did not prepare namespace credential: %v", err)
	}
	jobs, err := client.BatchV1().Jobs("apps").List(context.Background(), metav1.ListOptions{})
	if err != nil || len(jobs.Items) != 1 || jobs.Items[0].Labels[run.LabelSourcePVC] != "good" || jobs.Items[0].Labels[run.LabelOperation] != string(run.OperationBackup) {
		t.Fatalf("normal Run inspection jobs = %#v, %v", jobs.Items, err)
	}
}

func TestRunNormalSkipsInfrastructureInNamespacesWithoutEnabledPVCs(t *testing.T) {
	client := fake.NewSimpleClientset(
		runtimeSourceSecret(),
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps-with-backup"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps-without-backup"}},
		enabledPVC("apps-with-backup", "data"),
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps-without-backup"}},
	)
	o := runtimeOrchestrator(client, config.ModeNormal, "")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := o.Run(ctx); err == nil {
		t.Fatal("normal Run completed while its dispatched inspection was unresolved")
	}
	if _, err := client.CoreV1().PersistentVolumes().Get(context.Background(), "backup-nfs-pv-apps-with-backup", metav1.GetOptions{}); err != nil {
		t.Fatalf("managed NFS PV was not created for enabled PVC namespace: %v", err)
	}
	if _, err := client.CoreV1().PersistentVolumes().Get(context.Background(), "backup-nfs-pv-apps-without-backup", metav1.GetOptions{}); err == nil {
		t.Fatal("managed NFS PV was created for namespace without enabled PVCs")
	}
	if _, err := client.CoreV1().PersistentVolumeClaims("apps-without-backup").Get(context.Background(), kube.ManagedNFSClaimName, metav1.GetOptions{}); err == nil {
		t.Fatal("managed NFS PVC was created for namespace without enabled PVCs")
	}
	if _, err := client.CoreV1().Secrets("apps-without-backup").Get(context.Background(), kube.ManagedCredentialSecretName, metav1.GetOptions{}); err == nil {
		t.Fatal("managed credential was created for namespace without enabled PVCs")
	}
}

func TestRunRestoreOnlyDispatchesRestoreInspection(t *testing.T) {
	client := fake.NewSimpleClientset(runtimeSourceSecret(), enabledPVC("apps", "data"))
	o := runtimeOrchestrator(client, config.ModeRestoreOnly, "apps")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := o.Run(ctx); err == nil {
		t.Fatal("restore-only Run completed while its dispatched inspection was unresolved")
	}
	jobs, err := client.BatchV1().Jobs("apps").List(context.Background(), metav1.ListOptions{})
	if err != nil || len(jobs.Items) != 1 || jobs.Items[0].Labels[run.LabelOperation] != string(run.OperationRestore) || len(jobs.Items[0].Spec.Template.Spec.Containers) != 1 || jobs.Items[0].Spec.Template.Spec.Containers[0].Args[0] != "inspect" {
		t.Fatalf("restore-only Run inspection jobs = %#v, %v", jobs.Items, err)
	}
}

func TestRunNormalHonorsGlobalCapacityAcrossNamespaces(t *testing.T) {
	busy, busyPod := workerFixture(t, "busy", "other", run.OperationBackup, false, "")
	busy.Namespace, busyPod.Namespace = "apps-a", "apps-a"
	client := fake.NewSimpleClientset(
		runtimeSourceSecret(),
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps-a"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps-b"}},
		busy, busyPod,
		enabledPVC("apps-b", "data"),
	)
	o := runtimeOrchestrator(client, config.ModeNormal, "")
	o.pollInterval = time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := o.Run(ctx); err == nil {
		t.Fatal("normal Run completed while inventory-only active work exhausted capacity")
	}
	jobs, err := client.BatchV1().Jobs("apps-b").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 0 {
		t.Fatalf("global capacity allowed a new inspection: %#v", jobs.Items)
	}
}

func TestRunCleanupScopesPVDeletionToClaimNamespace(t *testing.T) {
	const instance = "test"
	pv, pvc, err := kube.BuildManagedNFSInfrastructure(kube.ManagedNFSInfrastructureSpec{
		Namespace: "apps-b", Instance: instance, Server: "nfs.example.test", Share: "/export", CSIDriver: "nfs.csi.k8s.io",
	})
	if err != nil {
		t.Fatal(err)
	}
	pvc.UID = "claim-uid"
	pv.Spec.ClaimRef.UID = pvc.UID
	pv.Spec.ClaimRef.Kind, pv.Spec.ClaimRef.APIVersion = "PersistentVolumeClaim", "v1"

	for _, tt := range []struct {
		name, namespace   string
		mounted, deletePV bool
	}{
		{"empty namespace", "apps-a", true, false},
		{"own namespace mounted", "apps-b", true, false},
		{"all namespaces mounted", "", true, false},
		{"other namespace unmounted", "apps-a", false, false},
		{"own namespace unmounted", "apps-b", false, true},
		{"all namespaces unmounted", "", false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewSimpleClientset(pv, pvc,
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps-a"}},
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps-b"}},
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps-c"}},
			)
			if tt.mounted {
				if err := client.Tracker().Add(mountingPod(pvc.Namespace, "reader", pvc.Name)); err != nil {
					t.Fatal(err)
				}
			}
			cfg := config.Config{Mode: config.ModeCleanup, ClusterName: instance, Namespace: tt.namespace}
			o := New(kube.NewClient(client, newDynamicClient()), cfg, nil)
			if err := o.Run(context.Background()); err != nil {
				t.Fatal(err)
			}
			deleted := false
			for _, action := range client.Actions() {
				if action.Matches("delete", "persistentvolumes") && action.(k8stesting.DeleteAction).GetName() == pv.Name {
					deleted = true
				}
			}
			if deleted != tt.deletePV {
				t.Fatalf("DELETE requested for %s = %t, want %t", pv.Name, deleted, tt.deletePV)
			}
		})
	}
}

func TestRunCleanupAggregatesNamespaceFailures(t *testing.T) {
	client := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps-a"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps-b"}},
	)
	o := runtimeOrchestrator(client, config.ModeCleanup, "")

	err := o.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "cleanup apps-a") || !strings.Contains(err.Error(), "cleanup apps-b") {
		t.Fatalf("cleanup Run error = %v, want both namespace failures", err)
	}
}

func runtimeSourceSecret() *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "source", Namespace: "secrets"}, Data: map[string][]byte{"password": []byte("secret")}}
}

func runtimeOrchestrator(client *fake.Clientset, mode config.Mode, namespace string) *Orchestrator {
	o := testOrchestrator(client)
	o.config.Mode = mode
	o.config.Namespace = namespace
	o.config.ResticSecretNamespace = "secrets"
	o.config.ResticSecretName = "source"
	o.config.ResticSecretKey = "password"
	o.config.NFSServer = "nfs.example.test"
	o.config.NFSPath = "/export"
	o.config.NFSCSIDriver = "nfs.csi.k8s.io"
	o.ids = fixedIDs()
	return o
}

func TestRunCleanupMigratesOnlyLocalLegacyPVs(t *testing.T) {
	const instance = "test"
	legacy := func(ns string) *corev1.PersistentVolume {
		pv, _, err := kube.BuildManagedNFSInfrastructure(kube.ManagedNFSInfrastructureSpec{
			Namespace: ns, Instance: instance, Server: "nfs.example.test", Share: "/export", CSIDriver: "nfs.csi.k8s.io",
		})
		if err != nil {
			t.Fatal(err)
		}
		delete(pv.Labels, run.LabelNamespace)
		pv.UID = "pv-uid"
		return pv
	}
	local, other, ambiguous := legacy("apps"), legacy("other"), legacy("unknown")
	local.Name = "previous-name"
	ambiguous.Spec.ClaimRef = nil
	conflict := legacy("conflict")
	conflict.Spec.ClaimRef.Namespace = "apps"
	conflict.Labels[run.LabelNamespace] = "other"
	client := fake.NewSimpleClientset(local, other, ambiguous, conflict)
	o := New(kube.NewClient(client, newDynamicClient()), config.Config{Mode: config.ModeCleanup, ClusterName: instance, Namespace: "apps"}, nil)
	if err := o.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	var patched, deleted, scoped bool
	for _, a := range client.Actions() {
		switch {
		case a.Matches("patch", "persistentvolumes"):
			if a.(k8stesting.PatchAction).GetName() != local.Name {
				t.Fatal("patched foreign or ambiguous PV")
			}
			patched = true
		case a.Matches("list", "persistentvolumes"):
			sel := a.(k8stesting.ListAction).GetListRestrictions().Labels
			if ns, ok := sel.RequiresExactMatch(run.LabelNamespace); ok && ns == "apps" {
				scoped = true
			}
		case a.Matches("delete", "persistentvolumes"):
			if a.(k8stesting.DeleteAction).GetName() != local.Name || !patched || !scoped {
				t.Fatal("deleted outside the scoped, labeled candidates")
			}
			deleted = true
		}
	}
	if !deleted {
		t.Fatal("legacy prebinding without a PVC survived explicit cleanup")
	}
}

func TestRunCleanupStopsBeforeDeletingClaimsIfPVLabelPatchFails(t *testing.T) {
	cfg := config.Config{Mode: config.ModeCleanup, ClusterName: "test", Namespace: "apps"}
	pv, pvc, err := kube.BuildManagedNFSInfrastructure(kube.ManagedNFSInfrastructureSpec{
		Namespace: cfg.Namespace, Instance: cfg.ClusterName, Server: "nfs.example.test", Share: "/export", CSIDriver: "nfs.csi.k8s.io",
	})
	if err != nil {
		t.Fatal(err)
	}
	pv.UID = "pv-uid"
	delete(pv.Labels, run.LabelNamespace)
	client := fake.NewSimpleClientset(pv, pvc)
	denied := errors.New("PV patch denied")
	client.PrependReactor("patch", "persistentvolumes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, denied
	})
	o := New(kube.NewClient(client, newDynamicClient()), cfg, nil)
	if err := o.Run(context.Background()); !errors.Is(err, denied) {
		t.Fatalf("cleanup error = %v, want patch failure", err)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() == "delete" {
			t.Fatalf("unexpected %s deletion after failed backfill", action.GetResource().Resource)
		}
	}
}
