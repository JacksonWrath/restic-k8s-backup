package kube

import (
	"context"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestManagedNFSBackfillsOnlyMissingPVNamespaceOnce(t *testing.T) {
	ctx := context.Background()
	expected, claim := cleanupNFSPair(t)
	old := expected.DeepCopy()
	delete(old.Labels, run.LabelNamespace)
	old.Labels["example.test/other"] = "keep"
	old.Spec.ClaimRef.UID, claim.UID = "claim-uid", "claim-uid"
	old.Status.Phase = corev1.VolumeBound
	typed := fake.NewSimpleClientset(old, claim)
	client := NewClient(typed, nil)
	for range 2 {
		if err := client.EnsureManagedNFSInfrastructure(ctx, expected, claim, testInstance); err != nil {
			t.Fatal(err)
		}
	}
	got, err := typed.CoreV1().PersistentVolumes().Get(ctx, old.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := old.DeepCopy()
	want.Labels[run.LabelNamespace] = claim.Namespace
	if !apiequality.Semantic.DeepEqual(got, want) {
		t.Fatalf("backfill should only add the namespace label, got %#v", got)
	}
	patches := 0
	for _, action := range typed.Actions() {
		if action.Matches("patch", "persistentvolumes") {
			patches++
		} else if action.GetVerb() != "get" {
			t.Fatalf("unexpected %s on %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
	if patches != 1 {
		t.Fatalf("got %d PV patches, want 1", patches)
	}
}

func TestManagedNFSRefusesUnsafeNamespaceBackfill(t *testing.T) {
	for name, change := range map[string]func(*corev1.PersistentVolume){
		"unmanaged":         func(pv *corev1.PersistentVolume) { delete(pv.Labels, run.LabelManagedBy) },
		"wrong instance":    func(pv *corev1.PersistentVolume) { pv.Labels[run.LabelInstance] = "other" },
		"wrong namespace":   func(pv *corev1.PersistentVolume) { pv.Labels[run.LabelNamespace] = "other" },
		"empty label":       func(pv *corev1.PersistentVolume) { pv.Labels[run.LabelNamespace] = "" },
		"wrong export":      func(pv *corev1.PersistentVolume) { pv.Spec.CSI.VolumeAttributes["share"] = "/other" },
		"wrong claim":       func(pv *corev1.PersistentVolume) { pv.Spec.ClaimRef.UID = "other" },
		"invalid reference": func(pv *corev1.PersistentVolume) { pv.Spec.ClaimRef.Kind = "Pod" },
	} {
		t.Run(name, func(t *testing.T) {
			pv, claim := cleanupNFSPair(t)
			old := pv.DeepCopy()
			delete(old.Labels, run.LabelNamespace)
			change(old)
			typed := fake.NewSimpleClientset(old, claim)
			if err := NewClient(typed, nil).EnsureManagedNFSInfrastructure(context.Background(), pv, claim, testInstance); err == nil {
				t.Fatal("accepted incompatible PV")
			}
			for _, action := range typed.Actions() {
				if action.GetVerb() != "get" {
					t.Fatalf("unexpected %s on %s", action.GetVerb(), action.GetResource().Resource)
				}
			}
		})
	}
}

func TestManagedNFSBackfillDoesNotOverwriteConcurrentChanges(t *testing.T) {
	for name, change := range map[string]func(*corev1.PersistentVolume){
		"replacement": func(pv *corev1.PersistentVolume) { pv.UID = "replacement" },
		"label added": func(pv *corev1.PersistentVolume) { pv.Labels[run.LabelNamespace] = "other" },
		"rebound":     func(pv *corev1.PersistentVolume) { pv.Spec.ClaimRef.Namespace = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			pv, claim := cleanupNFSPair(t)
			old := pv.DeepCopy()
			delete(old.Labels, run.LabelNamespace)
			typed := fake.NewSimpleClientset(old, claim)
			typed.PrependReactor("patch", "persistentvolumes", func(a k8stesting.Action) (bool, runtime.Object, error) {
				changed := old.DeepCopy()
				change(changed)
				if err := typed.Tracker().Update(a.GetResource(), changed, ""); err != nil {
					t.Fatal(err)
				}
				return false, nil, nil
			})
			if err := NewClient(typed, nil).EnsureManagedNFSInfrastructure(context.Background(), pv, claim, testInstance); err == nil {
				t.Fatal("stale PV patch succeeded")
			}
		})
	}
}
