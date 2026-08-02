package kube

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestCleanupNFSResourcesFailsClosedWhenPodListFails(t *testing.T) {
	t.Parallel()

	pv, pvc := testNFSResources(t)
	typed := fake.NewSimpleClientset(pv, pvc)
	typed.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("denied"))
	})
	client := NewClient(typed, nil)

	if _, err := client.CleanupNFSResources(context.Background(), pv, pvc); err == nil {
		t.Fatal("CleanupNFSResources returned nil error after pod list failure")
	}
	if _, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), pv.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("PV was deleted after pod list failure: %v", err)
	}
	if _, err := typed.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), pvc.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("PVC was deleted after pod list failure: %v", err)
	}
}

func TestBuildNFSResourcesBindsManagedPair(t *testing.T) {
	t.Parallel()

	pv, pvc := testNFSResources(t)
	if pv.Name != NFSPVName("apps") || pvc.Name != NFSClaimName {
		t.Fatalf("unexpected NFS resource names: PV=%q PVC=%q", pv.Name, pvc.Name)
	}
	if pv.Labels[LabelManagedBy] != ManagedByValue || pv.Labels[LabelStage] != "nfs" {
		t.Fatalf("PV has incomplete management metadata: %v", pv.Labels)
	}
	if pvc.Labels[LabelNFSPVName] != SafeLabelValue(pv.Name) || pv.Labels[LabelNFSPVCName] != SafeLabelValue(pvc.Name) {
		t.Fatalf("NFS pair relationship metadata is incomplete: PV=%v PVC=%v", pv.Labels, pvc.Labels)
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace != pvc.Namespace || pv.Spec.ClaimRef.Name != pvc.Name || pvc.Spec.VolumeName != pv.Name {
		t.Fatalf("NFS pair is not statically bound: PV claimRef=%#v PVC volumeName=%q", pv.Spec.ClaimRef, pvc.Spec.VolumeName)
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != "nfs.csi.k8s.io" || pv.Spec.CSI.VolumeAttributes["server"] != "nfs.internal" || pv.Spec.CSI.VolumeAttributes["share"] != "/exports/restic" {
		t.Fatalf("unexpected NFS CSI source: %#v", pv.Spec.CSI)
	}
}

func TestEnsureNFSResourcesReusesCompatibleManagedPair(t *testing.T) {
	t.Parallel()

	expectedPV, expectedPVC := testNFSResources(t)
	existingPV := expectedPV.DeepCopy()
	existingPVC := expectedPVC.DeepCopy()
	// Pair labels were introduced in Phase 8. Earlier resources remain reusable
	// when their management identity and immutable specification still match.
	delete(existingPV.Labels, LabelNFSPVName)
	delete(existingPV.Labels, LabelNFSPVCName)
	delete(existingPVC.Labels, LabelNFSPVName)
	delete(existingPVC.Labels, LabelNFSPVCName)
	existingPVC.UID = types.UID("claim-uid")
	existingPV.Spec.ClaimRef.UID = existingPVC.UID
	existingPV.Spec.ClaimRef.APIVersion = "v1"
	existingPV.Spec.ClaimRef.Kind = "PersistentVolumeClaim"
	existingPV.Spec.ClaimRef.ResourceVersion = "server-owned"

	typed := fake.NewSimpleClientset(existingPV, existingPVC)
	client := NewClient(typed, nil)
	if err := client.EnsureNFSResources(context.Background(), expectedPV, expectedPVC); err != nil {
		t.Fatalf("EnsureNFSResources returned error for compatible pair: %v", err)
	}
	assertNoMutatingActions(t, typed.Actions())
}

func TestEnsureNFSResourcesIgnoresDefaultedAndIrrelevantFields(t *testing.T) {
	t.Parallel()

	expectedPV, expectedPVC := testNFSResources(t)
	expectedPV.Spec.AccessModes = append(expectedPV.Spec.AccessModes, corev1.ReadOnlyMany)
	expectedPVC.Spec.AccessModes = append(expectedPVC.Spec.AccessModes, corev1.ReadOnlyMany)
	actualPV := expectedPV.DeepCopy()
	actualPVC := expectedPVC.DeepCopy()
	actualPV.Spec.AccessModes[0], actualPV.Spec.AccessModes[1] = actualPV.Spec.AccessModes[1], actualPV.Spec.AccessModes[0]
	actualPVC.Spec.AccessModes[0], actualPVC.Spec.AccessModes[1] = actualPVC.Spec.AccessModes[1], actualPVC.Spec.AccessModes[0]
	actualPV.Spec.VolumeMode = nil
	actualPVC.Spec.VolumeMode = nil
	actualPV.Spec.MountOptions = []string{"hard", "timeo=600"}
	actualPV.Spec.Capacity[corev1.ResourceEphemeralStorage] = apiresource.MustParse("1Gi")
	actualPVC.Spec.Resources.Limits = corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse("200Ti")}
	actualPVC.Spec.Resources.Requests[corev1.ResourceEphemeralStorage] = apiresource.MustParse("1Gi")
	actualPVC.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"api-default": "ignored"}}

	typed := fake.NewSimpleClientset(actualPV, actualPVC)
	client := NewClient(typed, nil)
	if err := client.EnsureNFSResources(context.Background(), expectedPV, expectedPVC); err != nil {
		t.Fatalf("EnsureNFSResources rejected compatible normalized fields: %v", err)
	}
	assertNoMutatingActions(t, typed.Actions())
}

func TestEnsureNFSResourcesRejectsUnmanagedPVCBeforeRepairingPV(t *testing.T) {
	t.Parallel()

	expectedPV, expectedPVC := testNFSResources(t)
	existingPV := expectedPV.DeepCopy()
	existingPV.Spec.ClaimRef.UID = types.UID("stale-claim")
	existingPVC := expectedPVC.DeepCopy()
	existingPVC.Labels = nil
	existingPVC.UID = types.UID("unmanaged-claim")

	typed := fake.NewSimpleClientset(existingPV, existingPVC)
	client := NewClient(typed, nil)
	err := client.EnsureNFSResources(context.Background(), expectedPV, expectedPVC)
	if err == nil || !strings.Contains(err.Error(), "name collision") || !strings.Contains(err.Error(), "left untouched") {
		t.Fatalf("EnsureNFSResources error = %v, want untouched unmanaged collision", err)
	}
	actualPV, getErr := typed.CoreV1().PersistentVolumes().Get(context.Background(), existingPV.Name, metav1.GetOptions{})
	if getErr != nil {
		t.Fatal(getErr)
	}
	if actualPV.Spec.ClaimRef.UID != types.UID("stale-claim") {
		t.Fatalf("PV claimRef was changed before PVC ownership validation: %#v", actualPV.Spec.ClaimRef)
	}
	assertNoMutatingActions(t, typed.Actions())
}

func TestEnsureNFSResourcesRejectsUnmanagedPVBeforeCreatingPVC(t *testing.T) {
	t.Parallel()

	expectedPV, expectedPVC := testNFSResources(t)
	existingPV := expectedPV.DeepCopy()
	existingPV.Labels = nil
	typed := fake.NewSimpleClientset(existingPV)
	client := NewClient(typed, nil)

	err := client.EnsureNFSResources(context.Background(), expectedPV, expectedPVC)
	if err == nil || !strings.Contains(err.Error(), "name collision") {
		t.Fatalf("EnsureNFSResources error = %v, want unmanaged PV collision", err)
	}
	if _, getErr := typed.CoreV1().PersistentVolumeClaims(expectedPVC.Namespace).Get(context.Background(), expectedPVC.Name, metav1.GetOptions{}); getErr == nil {
		t.Fatal("PVC was created before PV ownership validation")
	}
	assertNoMutatingActions(t, typed.Actions())
}

func TestEnsureNFSResourcesRepairsStaleClaimRefOnlyAfterPreflight(t *testing.T) {
	t.Parallel()

	expectedPV, expectedPVC := testNFSResources(t)
	existingPV := expectedPV.DeepCopy()
	existingPV.Spec.ClaimRef.UID = types.UID("old-claim")
	existingPVC := expectedPVC.DeepCopy()
	existingPVC.UID = types.UID("current-claim")
	typed := fake.NewSimpleClientset(existingPV, existingPVC)
	client := NewClient(typed, nil)

	if err := client.EnsureNFSResources(context.Background(), expectedPV, expectedPVC); err != nil {
		t.Fatalf("EnsureNFSResources returned error: %v", err)
	}
	actualPV, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), expectedPV.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if actualPV.Spec.ClaimRef.UID != "" {
		t.Fatalf("stale managed claimRef UID was not cleared: %#v", actualPV.Spec.ClaimRef)
	}
}

func TestEnsureNFSResourcesPreservesStaleClaimRefWhenPairedPVCIsIncompatible(t *testing.T) {
	t.Parallel()

	expectedPV, expectedPVC := testNFSResources(t)
	existingPV := expectedPV.DeepCopy()
	existingPV.Spec.ClaimRef.UID = types.UID("stale-claim")
	existingPVC := expectedPVC.DeepCopy()
	existingPVC.UID = types.UID("current-claim")
	otherStorageClass := "other"
	existingPVC.Spec.StorageClassName = &otherStorageClass
	typed := fake.NewSimpleClientset(existingPV, existingPVC)
	client := NewClient(typed, nil)

	if err := client.EnsureNFSResources(context.Background(), expectedPV, expectedPVC); err == nil || !strings.Contains(err.Error(), "incompatible immutable configuration") {
		t.Fatalf("EnsureNFSResources error = %v, want incompatible paired PVC", err)
	}
	actualPV, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), expectedPV.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if actualPV.Spec.ClaimRef.UID != types.UID("stale-claim") {
		t.Fatalf("PV claimRef was repaired before full-pair validation: %#v", actualPV.Spec.ClaimRef)
	}
	assertNoMutatingActions(t, typed.Actions())
}

func TestCleanupNFSResourcesPrevalidatesPairOwnership(t *testing.T) {
	t.Parallel()

	expectedPV, expectedPVC := testNFSResources(t)
	actualPV := expectedPV.DeepCopy()
	actualPV.Labels = nil
	typed := fake.NewSimpleClientset(actualPV, expectedPVC.DeepCopy())
	client := NewClient(typed, nil)

	if _, err := client.CleanupNFSResources(context.Background(), expectedPV, expectedPVC); err == nil || !strings.Contains(err.Error(), "refuse NFS cleanup") {
		t.Fatalf("CleanupNFSResources error = %v, want ownership error", err)
	}
	if _, err := typed.CoreV1().PersistentVolumeClaims(expectedPVC.Namespace).Get(context.Background(), expectedPVC.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("managed PVC was deleted before paired PV ownership validation: %v", err)
	}
}

func TestNFSResourcesRejectIncompatiblePVConfigurationForReuseAndCleanup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*corev1.PersistentVolume)
	}{
		{
			name: "server",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.CSI.VolumeAttributes["server"] = "other.internal"
			},
		},
		{
			name: "share",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.CSI.VolumeAttributes["share"] = "/other/export"
			},
		},
		{
			name: "driver",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.CSI.Driver = "other.csi.example"
			},
		},
		{
			name: "volume handle",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.CSI.VolumeHandle = "other-handle"
			},
		},
		{
			name: "source type",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.CSI = nil
				pv.Spec.HostPath = &corev1.HostPathVolumeSource{Path: "/tmp/other"}
			},
		},
		{
			name: "multiple sources",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.NFS = &corev1.NFSVolumeSource{Server: "other.internal", Path: "/other"}
			},
		},
		{
			name: "storage class",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.StorageClassName = "other"
			},
		},
		{
			name: "access modes",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
			},
		},
		{
			name: "capacity",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.Capacity[corev1.ResourceStorage] = apiresource.MustParse("99Ti")
			},
		},
		{
			name: "volume mode",
			mutate: func(pv *corev1.PersistentVolume) {
				mode := corev1.PersistentVolumeBlock
				pv.Spec.VolumeMode = &mode
			},
		},
		{
			name: "reclaim policy",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
			},
		},
		{
			name: "claim namespace",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.ClaimRef.Namespace = "other"
			},
		},
		{
			name: "claim name",
			mutate: func(pv *corev1.PersistentVolume) {
				pv.Spec.ClaimRef.Name = "other"
			},
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			expectedPV, expectedPVC := testNFSResources(t)
			assertNFSConfigurationRejectedForReuseAndCleanup(t, expectedPV, expectedPVC, test.mutate, nil)
		})
	}
}

func TestNFSResourcesRejectIncompatibleHostPathConfigurationForReuseAndCleanup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*corev1.PersistentVolume)
	}{
		{name: "path", mutate: func(pv *corev1.PersistentVolume) { pv.Spec.HostPath.Path = "/other" }},
		{name: "type", mutate: func(pv *corev1.PersistentVolume) {
			hostPathType := corev1.HostPathDirectory
			pv.Spec.HostPath.Type = &hostPathType
		}},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			expectedPV, expectedPVC := testHostPathNFSResources(t)
			assertNFSConfigurationRejectedForReuseAndCleanup(t, expectedPV, expectedPVC, test.mutate, nil)
		})
	}
}

func TestNFSResourcesRejectIncompatiblePVCConfigurationForReuseAndCleanup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*corev1.PersistentVolumeClaim)
	}{
		{
			name: "volume name",
			mutate: func(pvc *corev1.PersistentVolumeClaim) {
				pvc.Spec.VolumeName = "other-pv"
			},
		},
		{
			name: "storage class",
			mutate: func(pvc *corev1.PersistentVolumeClaim) {
				value := "other"
				pvc.Spec.StorageClassName = &value
			},
		},
		{
			name: "access modes",
			mutate: func(pvc *corev1.PersistentVolumeClaim) {
				pvc.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
			},
		},
		{
			name: "size",
			mutate: func(pvc *corev1.PersistentVolumeClaim) {
				pvc.Spec.Resources.Requests[corev1.ResourceStorage] = apiresource.MustParse("99Ti")
			},
		},
		{
			name: "volume mode",
			mutate: func(pvc *corev1.PersistentVolumeClaim) {
				mode := corev1.PersistentVolumeBlock
				pvc.Spec.VolumeMode = &mode
			},
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			expectedPV, expectedPVC := testNFSResources(t)
			assertNFSConfigurationRejectedForReuseAndCleanup(t, expectedPV, expectedPVC, nil, test.mutate)
		})
	}
}

func TestCleanupNFSResourcesRejectsAmbiguousPairLabels(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*corev1.PersistentVolume, *corev1.PersistentVolumeClaim)
	}{
		{
			name: "wrong relationship",
			mutate: func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
				pv.Labels[LabelNFSPVCName] = SafeLabelValue("other-claim")
			},
		},
		{
			name: "partial labels",
			mutate: func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
				delete(pv.Labels, LabelNFSPVCName)
			},
		},
		{
			name: "mixed generations",
			mutate: func(pv *corev1.PersistentVolume, _ *corev1.PersistentVolumeClaim) {
				delete(pv.Labels, LabelNFSPVName)
				delete(pv.Labels, LabelNFSPVCName)
			},
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			expectedPV, expectedPVC := testNFSResources(t)
			actualPV := expectedPV.DeepCopy()
			actualPVC := expectedPVC.DeepCopy()
			test.mutate(actualPV, actualPVC)
			typed := fake.NewSimpleClientset(actualPV, actualPVC)
			client := NewClient(typed, nil)

			if _, err := client.CleanupNFSResources(context.Background(), expectedPV, expectedPVC); err == nil || (!strings.Contains(err.Error(), "incompatible NFS pair labels") && !strings.Contains(err.Error(), "ambiguous mix")) {
				t.Fatalf("CleanupNFSResources error = %v, want pair-label mismatch", err)
			}
			assertNoMutatingActions(t, typed.Actions())
		})
	}
}

func TestCleanupNFSResourcesAcceptsCompatibleLegacyPairWithoutPairLabels(t *testing.T) {
	t.Parallel()

	expectedPV, expectedPVC := testNFSResources(t)
	actualPV := expectedPV.DeepCopy()
	actualPVC := expectedPVC.DeepCopy()
	for _, object := range []metav1.Object{actualPV, actualPVC} {
		delete(object.GetLabels(), LabelNFSPVName)
		delete(object.GetLabels(), LabelNFSPVCName)
	}
	typed := fake.NewSimpleClientset(actualPV, actualPVC)
	client := NewClient(typed, nil)

	activePod, err := client.CleanupNFSResources(context.Background(), expectedPV, expectedPVC)
	if err != nil {
		t.Fatalf("CleanupNFSResources returned error for compatible legacy pair: %v", err)
	}
	if activePod != "" {
		t.Fatalf("CleanupNFSResources returned unexpected active pod %q", activePod)
	}
	if _, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), expectedPV.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("legacy PV cleanup error = %v, want not found", err)
	}
	if _, err := typed.CoreV1().PersistentVolumeClaims(expectedPVC.Namespace).Get(context.Background(), expectedPVC.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("legacy PVC cleanup error = %v, want not found", err)
	}
}

func TestCleanupNFSResourcesPreservesTerminatingActivePod(t *testing.T) {
	t.Parallel()

	pv, pvc := testNFSResources(t)
	deleting := metav1.NewTime(time.Now())
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "terminating-runner", Namespace: pvc.Namespace, DeletionTimestamp: &deleting, Finalizers: []string{"test"}},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "nfs", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
		}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	typed := fake.NewSimpleClientset(pv, pvc, pod)
	client := NewClient(typed, nil)

	activePod, err := client.CleanupNFSResources(context.Background(), pv, pvc)
	if err != nil {
		t.Fatalf("CleanupNFSResources returned error: %v", err)
	}
	if activePod != pod.Name {
		t.Fatalf("active pod = %q, want %q", activePod, pod.Name)
	}
	if _, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), pv.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("PV was deleted while terminating running pod may still mount it: %v", err)
	}
}

func TestCleanupNFSResourcesDeletesPairAfterTerminalPod(t *testing.T) {
	t.Parallel()

	pv, pvc := testNFSResources(t)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "completed-runner", Namespace: pvc.Namespace},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "nfs", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
		}}}},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	typed := fake.NewSimpleClientset(pv, pvc, pod)
	client := NewClient(typed, nil)

	activePod, err := client.CleanupNFSResources(context.Background(), pv, pvc)
	if err != nil {
		t.Fatalf("CleanupNFSResources returned error: %v", err)
	}
	if activePod != "" {
		t.Fatalf("terminal pod was treated as active: %q", activePod)
	}
	if _, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), pv.Name, metav1.GetOptions{}); err == nil {
		t.Fatal("managed NFS PV still exists after explicit cleanup")
	}
	if _, err := typed.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); err == nil {
		t.Fatal("managed NFS PVC still exists after explicit cleanup")
	}
}

func testNFSResources(t *testing.T) (*corev1.PersistentVolume, *corev1.PersistentVolumeClaim) {
	t.Helper()
	pv, pvc, err := BuildNFSResources(NFSInfrastructureSpec{
		Namespace: "apps",
		Server:    "nfs.internal",
		Share:     "/exports/restic",
		CSIDriver: "nfs.csi.k8s.io",
	})
	if err != nil {
		t.Fatal(err)
	}
	return pv, pvc
}

func testHostPathNFSResources(t *testing.T) (*corev1.PersistentVolume, *corev1.PersistentVolumeClaim) {
	t.Helper()
	pv, pvc, err := BuildNFSResources(NFSInfrastructureSpec{Namespace: "apps", Share: "/tmp/restic", CSIDriver: "hostPath"})
	if err != nil {
		t.Fatal(err)
	}
	return pv, pvc
}

func assertNFSConfigurationRejectedForReuseAndCleanup(
	t *testing.T,
	expectedPV *corev1.PersistentVolume,
	expectedPVC *corev1.PersistentVolumeClaim,
	mutatePV func(*corev1.PersistentVolume),
	mutatePVC func(*corev1.PersistentVolumeClaim),
) {
	t.Helper()
	for _, operation := range []string{"reuse", "cleanup"} {
		actualPV := expectedPV.DeepCopy()
		actualPVC := expectedPVC.DeepCopy()
		if mutatePV != nil {
			mutatePV(actualPV)
		}
		if mutatePVC != nil {
			mutatePVC(actualPVC)
		}
		typed := fake.NewSimpleClientset(actualPV, actualPVC)
		client := NewClient(typed, nil)
		var err error
		if operation == "reuse" {
			err = client.EnsureNFSResources(context.Background(), expectedPV, expectedPVC)
		} else {
			_, err = client.CleanupNFSResources(context.Background(), expectedPV, expectedPVC)
		}
		if err == nil || !strings.Contains(err.Error(), "incompatible immutable configuration") {
			t.Fatalf("%s error = %v, want immutable configuration mismatch", operation, err)
		}
		assertNoMutatingActions(t, typed.Actions())
	}
}

func assertNoMutatingActions(t *testing.T, actions []k8stesting.Action) {
	t.Helper()
	for _, action := range actions {
		switch action.GetVerb() {
		case "create", "update", "patch", "delete", "deletecollection":
			t.Fatalf("unexpected mutation after NFS validation failure: %#v", actions)
		}
	}
}
