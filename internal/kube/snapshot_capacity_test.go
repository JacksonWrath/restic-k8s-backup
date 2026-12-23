package kube

import (
	"context"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
)

func TestResolveManagedSnapshotStorageCapacityPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name         string
		restoreSize  *string
		pvCapacity   string
		pvcCapacity  string
		want         string
		wantError    string
		omitSourcePV bool
	}{
		{name: "snapshot restore size wins", restoreSize: stringPointer("10Gi"), pvCapacity: "20Gi", pvcCapacity: "30Gi", want: "10Gi"},
		{name: "zero restore size falls back to PV", restoreSize: stringPointer("0"), pvCapacity: "20Gi", pvcCapacity: "30Gi", want: "20Gi"},
		{name: "absent restore size falls back to PV", pvCapacity: "20Gi", pvcCapacity: "30Gi", want: "20Gi"},
		{name: "absent PV capacity falls back to PVC status", pvcCapacity: "30Gi", want: "30Gi"},
		{name: "missing source PV falls back to PVC status", pvcCapacity: "30Gi", want: "30Gi", omitSourcePV: true},
		{name: "non-positive values fail", restoreSize: stringPointer("0"), pvCapacity: "0", pvcCapacity: "0", wantError: "all absent or non-positive"},
		{name: "malformed restore size fails closed", restoreSize: stringPointer("invalid"), pvCapacity: "20Gi", pvcCapacity: "30Gi", wantError: "parse managed VolumeSnapshot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			identity := testIdentity(t, run.OperationBackup)
			source := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: identity.SourcePVC, Namespace: "apps"},
				Spec: corev1.PersistentVolumeClaimSpec{
					VolumeName: "source-pv",
					Resources:  corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse("10G")}},
				},
			}
			if tc.pvcCapacity != "" {
				source.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse(tc.pvcCapacity)}
			}

			typedObjects := []runtime.Object{}
			if !tc.omitSourcePV {
				pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: source.Spec.VolumeName}}
				if tc.pvCapacity != "" {
					pv.Spec.Capacity = corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse(tc.pvCapacity)}
				}
				typedObjects = append(typedObjects, pv)
			}

			snapshot, err := BuildManagedVolumeSnapshot(SnapshotSpec{Name: "snapshot", Namespace: source.Namespace, Identity: identity, SourcePVCName: source.Name, SnapshotClass: "snap"})
			if err != nil {
				t.Fatal(err)
			}
			if err := unstructured.SetNestedField(snapshot.Object, true, "status", "readyToUse"); err != nil {
				t.Fatal(err)
			}
			if tc.restoreSize != nil {
				if err := unstructured.SetNestedField(snapshot.Object, *tc.restoreSize, "status", "restoreSize"); err != nil {
					t.Fatal(err)
				}
			}
			dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{volumeSnapshotGVR: "VolumeSnapshotList"}, snapshot)
			client := NewClient(fake.NewSimpleClientset(typedObjects...), dynamic)

			got, err := client.ResolveManagedSnapshotStorageCapacity(context.Background(), source, snapshot.GetName(), identity)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("error = %v, want substring %q", err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if want := apiresource.MustParse(tc.want); got.Cmp(want) != 0 {
				t.Fatalf("capacity = %s, want %s", got.String(), want.String())
			}
		})
	}
}

func stringPointer(value string) *string { return &value }
