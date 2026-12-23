package kube

import (
	"context"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// ResolveManagedSnapshotStorageCapacity returns the best authoritative storage
// capacity available for a temporary PVC that will receive a ready snapshot.
// The source PVC request is deliberately excluded because a provisioner may
// have rounded the bound volume above that requested minimum.
func (c *Client) ResolveManagedSnapshotStorageCapacity(ctx context.Context, source *corev1.PersistentVolumeClaim, snapshotName string, identity ManagedIdentity) (apiresource.Quantity, error) {
	if source == nil || snapshotName == "" {
		return apiresource.Quantity{}, fmt.Errorf("source PVC and managed VolumeSnapshot name are required")
	}
	if c.dynamic == nil {
		return apiresource.Quantity{}, fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshots")
	}
	if identity.Operation != run.OperationBackup || source.Name != identity.SourcePVC {
		return apiresource.Quantity{}, fmt.Errorf("managed VolumeSnapshot capacity must belong to its backup source PVC")
	}

	snapshot, err := c.dynamic.Resource(volumeSnapshotGVR).Namespace(source.Namespace).Get(ctx, snapshotName, metav1.GetOptions{})
	if err != nil {
		return apiresource.Quantity{}, fmt.Errorf("get managed VolumeSnapshot %s/%s for capacity: %w", source.Namespace, snapshotName, err)
	}
	if err := validateManagedObject(snapshot, identity.Instance, &identity); err != nil {
		return apiresource.Quantity{}, fmt.Errorf("managed VolumeSnapshot %s/%s changed before capacity resolution: %w", source.Namespace, snapshotName, err)
	}
	ready, found, err := unstructured.NestedBool(snapshot.Object, "status", "readyToUse")
	if err != nil {
		return apiresource.Quantity{}, fmt.Errorf("read managed VolumeSnapshot %s/%s ready status for capacity: %w", source.Namespace, snapshotName, err)
	}
	if !found || !ready {
		return apiresource.Quantity{}, fmt.Errorf("managed VolumeSnapshot %s/%s is not ready for capacity resolution", source.Namespace, snapshotName)
	}

	if value, found, err := unstructured.NestedString(snapshot.Object, "status", "restoreSize"); err != nil {
		return apiresource.Quantity{}, fmt.Errorf("read managed VolumeSnapshot %s/%s restore size: %w", source.Namespace, snapshotName, err)
	} else if found {
		quantity, err := apiresource.ParseQuantity(value)
		if err != nil {
			return apiresource.Quantity{}, fmt.Errorf("parse managed VolumeSnapshot %s/%s restore size %q: %w", source.Namespace, snapshotName, value, err)
		}
		if quantity.Sign() > 0 {
			return quantity, nil
		}
	}

	if source.Spec.VolumeName != "" {
		pv, err := c.typed.CoreV1().PersistentVolumes().Get(ctx, source.Spec.VolumeName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return apiresource.Quantity{}, fmt.Errorf("get source PV %s for snapshot capacity: %w", source.Spec.VolumeName, err)
		}
		if err == nil {
			if quantity, found := pv.Spec.Capacity[corev1.ResourceStorage]; found && quantity.Sign() > 0 {
				return quantity.DeepCopy(), nil
			}
		}
	}

	if quantity, found := source.Status.Capacity[corev1.ResourceStorage]; found && quantity.Sign() > 0 {
		return quantity.DeepCopy(), nil
	}

	return apiresource.Quantity{}, fmt.Errorf("cannot determine storage capacity for ready managed VolumeSnapshot %s/%s: restoreSize, source PV spec.capacity.storage, and source PVC status.capacity.storage are all absent or non-positive", source.Namespace, snapshotName)
}
