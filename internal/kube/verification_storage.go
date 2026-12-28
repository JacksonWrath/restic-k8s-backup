package kube

import (
	"context"
	"fmt"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// PVCBinding pins both the claim and the volume Kubernetes bound to it.
// Capacity is the observed claim status, never the requested minimum.
type PVCBinding struct {
	UID        types.UID `json:"uid"`
	VolumeName string    `json:"volumeName"`
	Bytes      int64     `json:"bytes"`
}

func RestoreTargetBytes(pvc *corev1.PersistentVolumeClaim) (int64, error) {
	if pvc == nil || pvc.DeletionTimestamp != nil {
		return 0, fmt.Errorf("restore target PVC is absent or terminating")
	}
	return boundPVCBytes(pvc)
}

func boundPVCBytes(pvc *corev1.PersistentVolumeClaim) (int64, error) {
	if pvc.UID == "" || pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" {
		return 0, fmt.Errorf("PVC %s/%s has no confirmed binding", pvc.Namespace, pvc.Name)
	}
	if pvc.Spec.VolumeMode != nil && *pvc.Spec.VolumeMode != corev1.PersistentVolumeFilesystem {
		return 0, fmt.Errorf("PVC %s/%s is not a filesystem", pvc.Namespace, pvc.Name)
	}
	for _, condition := range pvc.Status.Conditions {
		switch condition.Type {
		case corev1.PersistentVolumeClaimResizing, corev1.PersistentVolumeClaimFileSystemResizePending,
			corev1.PersistentVolumeClaimControllerResizeError, corev1.PersistentVolumeClaimNodeResizeError:
			if condition.Status != corev1.ConditionFalse {
				return 0, fmt.Errorf("PVC %s/%s has unresolved resize condition %s", pvc.Namespace, pvc.Name, condition.Type)
			}
		}
	}
	capacity := pvc.Status.Capacity[corev1.ResourceStorage]
	quantity, err := run.ParseCapacity(capacity.String())
	if err != nil {
		return 0, fmt.Errorf("PVC %s/%s has unconfirmed bound capacity: %w", pvc.Namespace, pvc.Name, err)
	}
	if pvc.Status.AllocatedResourceStatuses[corev1.ResourceStorage] != "" ||
		quantity.Cmp(pvc.Status.AllocatedResources[corev1.ResourceStorage]) < 0 ||
		quantity.Cmp(pvc.Spec.Resources.Requests[corev1.ResourceStorage]) < 0 {
		return 0, fmt.Errorf("PVC %s/%s has incomplete storage provisioning or resize", pvc.Namespace, pvc.Name)
	}
	return quantity.Value(), nil
}

// Bound claims acquire a volumeName and the API server may mirror a local
// snapshot reference into dataSourceRef. No external data source is allowed.
func validateManagedPVCSpec(actual, expected *corev1.PersistentVolumeClaim, identity ManagedIdentity) error {
	if err := validateManagedObject(actual, identity.Instance, &identity); err != nil {
		return err
	}
	spec := actual.Spec
	spec.VolumeName = ""
	if src := expected.Spec.DataSource; src != nil && spec.DataSourceRef != nil {
		ref := &corev1.TypedObjectReference{APIGroup: src.APIGroup, Kind: src.Kind, Name: src.Name}
		if apiequality.Semantic.DeepEqual(spec.DataSourceRef, ref) {
			spec.DataSourceRef = nil
		}
	}
	if !apiequality.Semantic.DeepEqual(spec, expected.Spec) {
		return fmt.Errorf("managed PVC %s/%s has incompatible immutable configuration", actual.Namespace, actual.Name)
	}
	return nil
}

// LookupManagedPVC checks a claim even after preparation expires. A volume
// can be assigned before binding completes. Expose its name for collision
// checks, but report capacity only for a confirmed binding.
func (c *Client) LookupManagedPVC(ctx context.Context, spec ManagedPVCSpec) (PVCBinding, error) {
	expected, err := BuildManagedPVC(spec)
	if err != nil {
		return PVCBinding{}, err
	}
	pvc, err := c.GetPVC(ctx, expected.Namespace, expected.Name)
	if apierrors.IsNotFound(err) {
		return PVCBinding{}, nil
	}
	if err != nil {
		return PVCBinding{}, fmt.Errorf("get managed PVC %s/%s: %w", expected.Namespace, expected.Name, err)
	}
	if pvc.DeletionTimestamp != nil || pvc.UID == "" || pvc.Name != expected.Name || pvc.Namespace != expected.Namespace {
		return PVCBinding{}, fmt.Errorf("managed PVC %s/%s is terminating or has inconsistent identity", expected.Namespace, expected.Name)
	}
	if err := validateManagedPVCSpec(pvc, expected, spec.Identity); err != nil {
		return PVCBinding{}, err
	}
	if pvc.Status.Phase == corev1.ClaimBound {
		return checkPVCBinding(pvc, PVCBinding{})
	}
	return PVCBinding{UID: pvc.UID, VolumeName: pvc.Spec.VolumeName}, nil
}

// EnsureManagedPVC is only for the unpinned creation phase. A lost create
// response can be reconciled against the same deterministic specification.
func (c *Client) EnsureManagedPVC(ctx context.Context, spec ManagedPVCSpec) (types.UID, error) {
	expected, err := BuildManagedPVC(spec)
	if err != nil {
		return "", err
	}
	pvc, err := c.createManagedPVC(ctx, expected, spec.Identity)
	if err != nil {
		return "", err
	}
	if pvc.UID == "" {
		return "", fmt.Errorf("managed PVC %s/%s has no UID", pvc.Namespace, pvc.Name)
	}
	return pvc.UID, nil
}

func (c *Client) ManagedPVCBinding(ctx context.Context, spec ManagedPVCSpec, pin PVCBinding) (PVCBinding, error) {
	expected, err := BuildManagedPVC(spec)
	if err != nil {
		return PVCBinding{}, err
	}
	pvc, err := c.GetPVC(ctx, expected.Namespace, expected.Name)
	if err != nil {
		return PVCBinding{}, fmt.Errorf("read managed PVC %s/%s binding: %w", expected.Namespace, expected.Name, err)
	}
	if pvc.DeletionTimestamp != nil {
		return PVCBinding{}, fmt.Errorf("managed PVC %s/%s is terminating", pvc.Namespace, pvc.Name)
	}
	if err := validateManagedPVCSpec(pvc, expected, spec.Identity); err != nil {
		return PVCBinding{}, err
	}
	return checkPVCBinding(pvc, pin)
}

func checkPVCBinding(pvc *corev1.PersistentVolumeClaim, pin PVCBinding) (PVCBinding, error) {
	size, err := boundPVCBytes(pvc)
	if err != nil {
		return PVCBinding{}, err
	}
	binding := PVCBinding{UID: pvc.UID, VolumeName: pvc.Spec.VolumeName, Bytes: size}
	if pin != (PVCBinding{}) && pin != (PVCBinding{UID: pvc.UID}) && pin != binding {
		return PVCBinding{}, fmt.Errorf("managed PVC %s/%s binding does not match its pin", pvc.Namespace, pvc.Name)
	}
	return binding, nil
}

func (c *Client) DeletePinnedPVC(ctx context.Context, spec ManagedPVCSpec, pin PVCBinding, interval time.Duration) error {
	if interval <= 0 || pin.UID == "" {
		return fmt.Errorf("managed PVC deletion requires a UID and positive wait interval")
	}
	expected, err := BuildManagedPVC(spec)
	if err != nil {
		return err
	}
	claims := c.typed.CoreV1().PersistentVolumeClaims(expected.Namespace)
	deleting := false
	return managedPoll(ctx, interval, func() (bool, error) {
		pvc, err := claims.Get(ctx, expected.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("get managed PVC %s/%s during cleanup: %w", expected.Namespace, expected.Name, err)
		}
		if pvc.UID != pin.UID {
			return false, fmt.Errorf("managed PVC %s/%s was replaced", pvc.Namespace, pvc.Name)
		}
		if err := validateManagedPVCSpec(pvc, expected, spec.Identity); err != nil {
			return false, err
		}
		// A preparation failure can leave a claim that never finished binding.
		if pin.VolumeName != "" || pin.Bytes != 0 {
			if _, err := checkPVCBinding(pvc, pin); err != nil {
				return false, err
			}
		}
		if deleting || pvc.DeletionTimestamp != nil {
			return false, nil
		}
		if err := c.AssertPVCNotMountedByActivePod(ctx, pvc.Namespace, pvc.Name); err != nil {
			return false, err
		}
		if err := claims.Delete(ctx, pvc.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pin.UID}}); err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("delete managed PVC %s/%s: %w", pvc.Namespace, pvc.Name, err)
		}
		deleting = true
		return false, nil
	})
}

func (c *Client) pinnedSnapshot(ctx context.Context, spec SnapshotSpec, pin types.UID) (*unstructured.Unstructured, error) {
	if c.dynamic == nil {
		return nil, fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshots")
	}
	expected, err := BuildManagedVolumeSnapshot(spec)
	if err != nil {
		return nil, err
	}
	snapshot, err := c.dynamic.Resource(volumeSnapshotGVR).Namespace(spec.Namespace).Get(ctx, spec.Name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get managed VolumeSnapshot %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateManagedObject(snapshot, spec.Identity.Instance, &spec.Identity); err != nil {
		return nil, err
	}
	if snapshot.GetUID() == "" || (pin != "" && snapshot.GetUID() != pin) ||
		!apiequality.Semantic.DeepEqual(snapshot.Object["spec"], expected.Object["spec"]) {
		return nil, fmt.Errorf("managed VolumeSnapshot %s/%s identity or specification changed", spec.Namespace, spec.Name)
	}
	return snapshot, nil
}

func (c *Client) ManagedSnapshotUID(ctx context.Context, spec SnapshotSpec, pin types.UID) (types.UID, error) {
	snapshot, err := c.pinnedSnapshot(ctx, spec, pin)
	if err != nil {
		return "", err
	}
	ready, _, err := unstructured.NestedBool(snapshot.Object, "status", "readyToUse")
	if err != nil || !ready || snapshot.GetDeletionTimestamp() != nil {
		return "", fmt.Errorf("managed VolumeSnapshot %s/%s is not ready or is terminating", spec.Namespace, spec.Name)
	}
	return snapshot.GetUID(), nil
}

func (c *Client) DeletePinnedSnapshot(ctx context.Context, spec SnapshotSpec, uid types.UID, interval time.Duration) error {
	if interval <= 0 || uid == "" {
		return fmt.Errorf("managed VolumeSnapshot deletion requires a UID and positive wait interval")
	}
	deleting := false
	return managedPoll(ctx, interval, func() (bool, error) {
		snapshot, err := c.pinnedSnapshot(ctx, spec, uid)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if deleting || snapshot.GetDeletionTimestamp() != nil {
			return false, nil
		}
		resources := c.dynamic.Resource(volumeSnapshotGVR).Namespace(spec.Namespace)
		err = resources.Delete(ctx, spec.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		if err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("delete managed VolumeSnapshot %s/%s: %w", spec.Namespace, spec.Name, err)
		}
		deleting = true
		return false, nil
	})
}
