package main

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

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
		k8sClient: client,
		config: BackupConfig{
			Namespace: "",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	pvcs, err := orchestrator.listBackupPVCs(context.Background())
	if err != nil {
		t.Fatalf("listBackupPVCs returned error: %v", err)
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
		config: BackupConfig{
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

func TestRestoreScript(t *testing.T) {
	t.Parallel()

	o := &Orchestrator{}
	scriptLatest := o.restoreScript("latest")
	if !strings.Contains(scriptLatest, "SNAPSHOT_ID=\"latest\"") {
		t.Errorf("expected script to contain SNAPSHOT_ID=\"latest\", got:\n%s", scriptLatest)
	}
	if !strings.Contains(scriptLatest, "snapshots --latest 1 --json") {
		t.Errorf("expected script to resolve latest snapshot, got:\n%s", scriptLatest)
	}

	scriptSpecific := o.restoreScript("abc123xyz")
	if !strings.Contains(scriptSpecific, "SNAPSHOT_ID=\"abc123xyz\"") {
		t.Errorf("expected script to contain specific SNAPSHOT_ID, got:\n%s", scriptSpecific)
	}
	if !strings.Contains(scriptSpecific, "restore \"$SNAPSHOT_ID\" --target /target") {
		t.Errorf("expected script to run restore with resolved SNAPSHOT_ID, got:\n%s", scriptSpecific)
	}
}

func TestResticScriptSafetyCheck(t *testing.T) {
	t.Parallel()

	o := &Orchestrator{
		config: BackupConfig{
			ClusterName: "test-cluster",
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pvc",
			Namespace: "test-ns",
		},
	}
	settings := PVCSettings{
		KeepDaily:  7,
		KeepWeekly: 4,
	}

	script := o.resticScript(pvc, settings)
	if !strings.Contains(script, "CHECK_EMPTY_SAFETY") {
		t.Errorf("expected script to contain CHECK_EMPTY_SAFETY logic, got:\n%s", script)
	}
	if !strings.Contains(script, "exit 10") || !strings.Contains(script, "exit 11") {
		t.Errorf("expected script to contain empty/non-empty exit codes, got:\n%s", script)
	}
}
