package kube

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/retry"
)

func TestCompareAndPatchPVCAnnotationsRequiresExactOldProjectionAndReadsBack(t *testing.T) {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data", Namespace: "apps", ResourceVersion: "7",
		Annotations: map[string]string{"old": "value", "remove": "me", "unrelated": "preserve"},
	}}
	client := NewClient(fake.NewSimpleClientset(pvc), nil)
	old := "value"
	updated, err := client.CompareAndPatchPVCAnnotations(context.Background(), pvc, map[string]*string{
		"old": &old, "new": nil,
	}, map[string]string{"old": "changed", "new": "added"}, "remove")
	if err != nil {
		t.Fatal(err)
	}
	if updated.Annotations["old"] != "changed" || updated.Annotations["new"] != "added" || updated.Annotations["unrelated"] != "preserve" {
		t.Fatalf("updated annotations = %#v", updated.Annotations)
	}
	if _, found := updated.Annotations["remove"]; found {
		t.Fatal("exact patch retained removed annotation")
	}
	if _, err := client.CompareAndPatchPVCAnnotations(context.Background(), pvc, map[string]*string{"old": &old}, nil); err == nil {
		t.Fatal("exact patch accepted a changed old projection")
	}
}

// The ordinary fake tracker accepts stale resourceVersions. Inject real API
// conflict semantics and check the version sent on each attempt explicitly.
func TestCompareAndPatchPVCAnnotationsConflictHandling(t *testing.T) {
	for _, tc := range []struct {
		name        string
		change      map[string]string
		replace     bool
		alwaysFail  bool
		forbidden   bool
		cancel      bool
		wantPatches int
		wantErr     bool
	}{
		{name: "unrelated update retries fresh version", change: map[string]string{"unrelated": "new"}, wantPatches: 2},
		{name: "changed run fails revalidation", change: map[string]string{"current-run": "other"}, wantPatches: 1, wantErr: true},
		{name: "appeared one-shot request fails revalidation", change: map[string]string{"force": "true"}, wantPatches: 1, wantErr: true},
		{name: "recreated source with identical annotations", replace: true, wantPatches: 1, wantErr: true},
		{name: "conflicts are bounded", alwaysFail: true, wantPatches: retry.DefaultRetry.Steps, wantErr: true},
		{name: "forbidden is not retried", forbidden: true, wantPatches: 1, wantErr: true},
		{name: "cancellation stops retry", cancel: true, wantPatches: 1, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Name: "data", Namespace: "apps", ResourceVersion: "7",
				Annotations: map[string]string{"current-run": "run", "unrelated": "old"},
			}}
			client := fake.NewSimpleClientset(pvc)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			patches := 0
			resource := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
			client.PrependReactor("patch", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
				patches++
				var patch struct {
					Metadata struct{ ResourceVersion string } `json:"metadata"`
				}
				if err := json.Unmarshal(action.(k8stesting.PatchAction).GetPatch(), &patch); err != nil {
					t.Fatal(err)
				}
				wantVersion := "7"
				if patches > 1 {
					wantVersion = "8"
				}
				if patch.Metadata.ResourceVersion != wantVersion {
					t.Fatalf("attempt %d sent resourceVersion %q, want %q", patches, patch.Metadata.ResourceVersion, wantVersion)
				}
				if tc.forbidden {
					return true, nil, apierrors.NewForbidden(resource.GroupResource(), "data", errors.New("denied"))
				}
				if patches == 1 || tc.alwaysFail {
					changed := pvc.DeepCopy()
					changed.ResourceVersion = "8"
					if tc.replace {
						changed.UID = "another-claim"
					}
					for key, value := range tc.change {
						changed.Annotations[key] = value
					}
					if err := client.Tracker().Update(resource, changed, "apps"); err != nil {
						t.Fatal(err)
					}
					if tc.cancel {
						cancel()
					}
					return true, nil, apierrors.NewConflict(resource.GroupResource(), "data", errors.New("modified"))
				}
				return false, nil, nil
			})
			old := "run"
			updated, err := NewClient(client, nil).CompareAndPatchPVCAnnotations(ctx, pvc, map[string]*string{"current-run": &old, "force": nil}, map[string]string{"last-run": "run"}, "current-run")
			if (err != nil) != tc.wantErr || patches != tc.wantPatches {
				t.Fatalf("patches=%d, err=%v", patches, err)
			}
			if tc.change["current-run"] != "" || tc.change["force"] != "" {
				if !errors.Is(err, ErrPVCAnnotationPrecondition) {
					t.Fatalf("want precondition error, got %v", err)
				}
			}
			if tc.alwaysFail && !apierrors.IsConflict(err) {
				t.Fatalf("exhausted conflict lost its cause: %v", err)
			}
			if tc.cancel && !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation lost its cause: %v", err)
			}
			if !tc.wantErr && (updated.Annotations["unrelated"] != "new" || updated.Annotations["last-run"] != "run") {
				t.Fatalf("updated annotations = %#v", updated.Annotations)
			}
			if tc.wantErr {
				stored, err := client.Tracker().Get(resource, "apps", "data")
				if err != nil {
					t.Fatal(err)
				}
				if _, found := stored.(*corev1.PersistentVolumeClaim).Annotations["last-run"]; found {
					t.Fatal("failed exact patch wrote a milestone")
				}
			}
		})
	}
}
