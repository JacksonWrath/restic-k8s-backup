package kube

import (
	"encoding/json"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestBuildDerivedPVCExplicitPurposes(t *testing.T) {
	t.Parallel()

	storageClass := "fast"
	source := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &storageClass,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse("10Gi")},
			},
		},
	}
	metadata := Metadata{Labels: map[string]string{"managed": "true"}}

	clone, err := BuildDerivedPVC(DerivedPVCSpec{
		Name: "data-clone", SourcePVC: source, Purpose: DerivedPVCClone,
		SnapshotName: "data-snapshot", Metadata: metadata,
	})
	if err != nil {
		t.Fatalf("BuildDerivedPVC(clone) returned error: %v", err)
	}
	if clone.Spec.DataSource == nil || clone.Spec.DataSource.Kind != "VolumeSnapshot" || clone.Spec.DataSource.Name != "data-snapshot" {
		t.Fatalf("clone data source = %#v, want VolumeSnapshot data-snapshot", clone.Spec.DataSource)
	}

	verification, err := BuildDerivedPVC(DerivedPVCSpec{
		Name: "data-verify", SourcePVC: source, Purpose: DerivedPVCVerificationTarget,
		Metadata: metadata,
	})
	if err != nil {
		t.Fatalf("BuildDerivedPVC(verification target) returned error: %v", err)
	}
	if verification.Spec.DataSource != nil {
		t.Fatalf("verification target data source = %#v, want nil", verification.Spec.DataSource)
	}
	if verification.Spec.StorageClassName == nil || *verification.Spec.StorageClassName != storageClass {
		t.Fatalf("verification target storage class = %#v, want %q", verification.Spec.StorageClassName, storageClass)
	}
}

func TestBuildVolumeSnapshot(t *testing.T) {
	t.Parallel()

	snapshot := BuildVolumeSnapshot(VolumeSnapshotSpec{
		Name: "data-snapshot", Namespace: "apps", SourcePVCName: "data",
		SnapshotClass: "csi-snapshots", Metadata: Metadata{Labels: map[string]string{"managed": "true"}},
	})
	if snapshot.GetName() != "data-snapshot" || snapshot.GetNamespace() != "apps" {
		t.Fatalf("snapshot identity = %s/%s, want apps/data-snapshot", snapshot.GetNamespace(), snapshot.GetName())
	}
	if got, _, _ := unstructured.NestedString(snapshot.Object, "spec", "source", "persistentVolumeClaimName"); got != "data" {
		t.Fatalf("snapshot source PVC = %q, want data", got)
	}
	if got, _, _ := unstructured.NestedString(snapshot.Object, "spec", "volumeSnapshotClassName"); got != "csi-snapshots" {
		t.Fatalf("snapshot class = %q, want csi-snapshots", got)
	}
}

func TestBuildAnnotationMergePatchSetsAndRemoves(t *testing.T) {
	t.Parallel()

	body, err := BuildAnnotationMergePatch(map[string]string{"backup.restic.io/status": "Succeeded"}, "backup.restic.io/trigger")
	if err != nil {
		t.Fatalf("BuildAnnotationMergePatch returned error: %v", err)
	}
	var payload struct {
		Metadata struct {
			Annotations map[string]*string `json:"annotations"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("unmarshal patch: %v", err)
	}
	if value := payload.Metadata.Annotations["backup.restic.io/status"]; value == nil || *value != "Succeeded" {
		t.Fatalf("status patch = %#v, want Succeeded", value)
	}
	if value, found := payload.Metadata.Annotations["backup.restic.io/trigger"]; !found || value != nil {
		t.Fatalf("trigger patch = %#v (found %t), want explicit null", value, found)
	}
}
