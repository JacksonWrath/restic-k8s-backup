package kube

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func verificationClaim(t *testing.T, clone bool) (ManagedPVCSpec, *corev1.PersistentVolumeClaim) {
	t.Helper()
	identity := testIdentity(t, run.OperationBackup)
	source := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: identity.SourcePVC, Namespace: "apps", UID: "source-uid"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: stringPointer("test-storage"),
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		},
	}
	spec := ManagedPVCSpec{Name: "scratch", SourcePVC: source, Identity: identity, StorageCapacity: resource.MustParse("77Mi"), Verification: !clone}
	if clone {
		spec.Name, spec.SnapshotName = "clone", "snapshot"
	}
	pvc, err := BuildManagedPVC(spec)
	if err != nil {
		t.Fatal(err)
	}
	if clone {
		src := pvc.Spec.DataSource
		pvc.Spec.DataSourceRef = &corev1.TypedObjectReference{APIGroup: src.APIGroup, Kind: src.Kind, Name: src.Name}
	}
	pvc.UID = types.UID(pvc.Name + "-uid")
	pvc.Spec.VolumeName = "pv-" + pvc.Name
	pvc.Status.Phase = corev1.ClaimBound
	pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("80Mi")}
	return spec, pvc
}

func TestRestoreTargetBytesRequiresConfirmedFilesystemCapacity(t *testing.T) {
	_, pvc := verificationClaim(t, false)
	pvc.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{Type: corev1.PersistentVolumeClaimFileSystemResizePending, Status: corev1.ConditionFalse}}
	if got, err := RestoreTargetBytes(pvc); err != nil || got != 80<<20 {
		t.Fatalf("bound capacity = %d, %v", got, err)
	}
	for name, change := range map[string]func(*corev1.PersistentVolumeClaim){
		"missing UID":    func(p *corev1.PersistentVolumeClaim) { p.UID = "" },
		"missing PV":     func(p *corev1.PersistentVolumeClaim) { p.Spec.VolumeName = "" },
		"pending":        func(p *corev1.PersistentVolumeClaim) { p.Status.Phase = corev1.ClaimPending },
		"terminating":    func(p *corev1.PersistentVolumeClaim) { now := metav1.Now(); p.DeletionTimestamp = &now },
		"raw block":      func(p *corev1.PersistentVolumeClaim) { *p.Spec.VolumeMode = corev1.PersistentVolumeBlock },
		"missing status": func(p *corev1.PersistentVolumeClaim) { p.Status.Capacity = nil },
		"fractional status": func(p *corev1.PersistentVolumeClaim) {
			p.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("90000000.5")
		},
		"requested increase": func(p *corev1.PersistentVolumeClaim) {
			p.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("96Mi")
		},
		"filesystem pending": func(p *corev1.PersistentVolumeClaim) { p.Status.Conditions[0].Status = corev1.ConditionTrue },
		"resize error": func(p *corev1.PersistentVolumeClaim) {
			p.Status.Conditions[0] = corev1.PersistentVolumeClaimCondition{Type: corev1.PersistentVolumeClaimNodeResizeError, Status: corev1.ConditionUnknown}
		},
		"node resize": func(p *corev1.PersistentVolumeClaim) {
			p.Status.AllocatedResourceStatuses = map[corev1.ResourceName]corev1.ClaimResourceStatus{corev1.ResourceStorage: corev1.PersistentVolumeClaimNodeResizePending}
		},
		"allocated increase": func(p *corev1.PersistentVolumeClaim) {
			p.Status.AllocatedResources = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("100Mi")}
		},
	} {
		t.Run(name, func(t *testing.T) {
			target := pvc.DeepCopy()
			change(target)
			if _, err := RestoreTargetBytes(target); err == nil {
				t.Fatal("accepted unconfirmed capacity")
			}
		})
	}
}

func TestManagedPVCBindingValidatedOnReconciliationAndCleanup(t *testing.T) {
	ctx := context.Background()
	for _, clone := range []bool{false, true} {
		spec, pvc := verificationClaim(t, clone)
		t.Run(spec.Name, func(t *testing.T) {
			typed := fake.NewSimpleClientset(pvc)
			client := NewClient(typed, nil)
			uid, err := client.EnsureManagedPVC(ctx, spec)
			if err != nil || uid != pvc.UID {
				t.Fatalf("reconcile existing bound PVC = %q, %v", uid, err)
			}
			pin := PVCBinding{UID: uid, VolumeName: pvc.Spec.VolumeName, Bytes: 80 << 20}
			for _, prior := range []PVCBinding{{}, {UID: uid}, pin} {
				if got, err := client.ManagedPVCBinding(ctx, spec, prior); err != nil || got != pin {
					t.Fatalf("binding from %+v = %+v, %v", prior, got, err)
				}
			}
			for name, change := range map[string]func(*corev1.PersistentVolumeClaim){
				"replacement": func(p *corev1.PersistentVolumeClaim) { p.UID = "replacement" },
				"rebound":     func(p *corev1.PersistentVolumeClaim) { p.Spec.VolumeName = "other" },
				"resized": func(p *corev1.PersistentVolumeClaim) {
					p.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("96Mi")
				},
				"wrong request": func(p *corev1.PersistentVolumeClaim) {
					p.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("78Mi")
				},
				"wrong labels": func(p *corev1.PersistentVolumeClaim) { delete(p.Labels, run.LabelInstance) },
				"wrong class":  func(p *corev1.PersistentVolumeClaim) { *p.Spec.StorageClassName = "other" },
				"wrong source": func(p *corev1.PersistentVolumeClaim) {
					p.Spec.DataSource = &corev1.TypedLocalObjectReference{Kind: "VolumeSnapshot", Name: "other"}
				},
				"wrong reference": func(p *corev1.PersistentVolumeClaim) {
					p.Spec.DataSourceRef = &corev1.TypedObjectReference{Kind: "VolumeSnapshot", Name: "other"}
				},
			} {
				t.Run(name, func(t *testing.T) {
					changed := pvc.DeepCopy()
					change(changed)
					replaced := fake.NewSimpleClientset(changed)
					guard := NewClient(replaced, nil)
					if _, err := guard.ManagedPVCBinding(ctx, spec, pin); err == nil {
						t.Fatal("reused changed PVC")
					}
					if err := guard.DeletePinnedPVC(ctx, spec, pin, time.Millisecond); err == nil {
						t.Fatal("deleted changed PVC")
					}
					assertNoPinnedDeletes(t, replaced.Actions())
				})
			}
			for range 2 {
				if err := client.DeletePinnedPVC(ctx, spec, pin, time.Millisecond); err != nil {
					t.Fatal(err)
				}
			}
			assertPinnedDeletes(t, typed.Actions(), uid)
			if _, err := client.ManagedPVCBinding(ctx, spec, pin); !IsNotFound(err) {
				t.Fatalf("missing pinned claim = %v", err)
			}
		})
	}
}

func TestPinnedPVCUnboundAndTerminating(t *testing.T) {
	spec, pvc := verificationClaim(t, false)
	pvc.Status = corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending}
	pvc.Spec.VolumeName = ""
	pin := PVCBinding{UID: pvc.UID}
	client := NewClient(fake.NewSimpleClientset(pvc), nil)
	if _, err := client.ManagedPVCBinding(context.Background(), spec, pin); err == nil {
		t.Fatal("used pending claim")
	}
	if err := client.DeletePinnedPVC(context.Background(), spec, pin, time.Millisecond); err != nil {
		t.Fatal(err)
	}

	now := metav1.Now()
	pvc.DeletionTimestamp = &now
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	typed := fake.NewSimpleClientset(pvc)
	client = NewClient(typed, nil)
	if err := client.DeletePinnedPVC(ctx, spec, pin, time.Minute); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait for already deleting PVC = %v", err)
	}
	assertNoPinnedDeletes(t, typed.Actions())
}

func TestManagedSnapshotUIDValidatesIdentityAndReadiness(t *testing.T) {
	identity := testIdentity(t, run.OperationBackup)
	spec := SnapshotSpec{Name: "snapshot", Namespace: "apps", Identity: identity, SourcePVCName: identity.SourcePVC, SnapshotClass: "test-snap"}
	snapshot, err := BuildManagedVolumeSnapshot(spec)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.SetUID("snap-uid")
	ctx := context.Background()
	newClient := func(snapshot *unstructured.Unstructured) *Client {
		return NewClient(nil, dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), snapshot))
	}
	if _, err := newClient(snapshot).ManagedSnapshotUID(ctx, spec, ""); err == nil {
		t.Fatal("unready snapshot accepted")
	}
	if err := unstructured.SetNestedField(snapshot.Object, true, "status", "readyToUse"); err != nil {
		t.Fatal(err)
	}
	client := newClient(snapshot)
	uid, err := client.ManagedSnapshotUID(ctx, spec, "")
	if err != nil || uid != snapshot.GetUID() {
		t.Fatalf("snapshot pin = %q, %v", uid, err)
	}
	for _, other := range []types.UID{"other", uid} {
		changed := snapshot.DeepCopy()
		if other == uid {
			if err := unstructured.SetNestedField(changed.Object, "other", "spec", "source", "persistentVolumeClaimName"); err != nil {
				t.Fatal(err)
			}
		}
		guard := newClient(changed)
		if _, err := guard.ManagedSnapshotUID(ctx, spec, other); err == nil {
			t.Fatal("reused different snapshot")
		}
		if err := guard.DeletePinnedSnapshot(ctx, spec, other, time.Millisecond); err == nil {
			t.Fatal("deleted different snapshot")
		}
	}
	for range 2 {
		if err := client.DeletePinnedSnapshot(ctx, spec, uid, time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

func assertNoPinnedDeletes(t *testing.T, actions []k8stesting.Action) {
	t.Helper()
	assertPinnedDeletes(t, actions)
}

func assertPinnedDeletes(t *testing.T, actions []k8stesting.Action, want ...types.UID) {
	t.Helper()
	for _, action := range actions {
		if action.GetVerb() != "delete" {
			continue
		}
		opts := action.(k8stesting.DeleteAction).GetDeleteOptions()
		if len(want) == 0 || opts.Preconditions == nil || opts.Preconditions.UID == nil || *opts.Preconditions.UID != want[0] {
			t.Fatalf("unexpected deletion of %s, wanted UIDs %v", action.GetResource().Resource, want)
		}
		want = want[1:]
	}
	if len(want) != 0 {
		t.Fatalf("missing deletions of UIDs %v", want)
	}
}
