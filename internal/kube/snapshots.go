package kube

import (
	"context"
	"fmt"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

type SnapshotInfo struct {
	Name              string
	Labels            map[string]string
	Annotations       map[string]string
	CreationTimestamp metav1.Time
	DeletionTimestamp *metav1.Time
}

func (c *Client) CreateOrValidateSnapshot(ctx context.Context, snapshot *unstructured.Unstructured) error {
	if c.dynamic == nil {
		return fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshots")
	}
	resources := c.dynamic.Resource(volumeSnapshotGVR).Namespace(snapshot.GetNamespace())
	if _, err := resources.Create(ctx, snapshot, metav1.CreateOptions{}); err == nil {
		return nil
	} else if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create VolumeSnapshot %s/%s: %w", snapshot.GetNamespace(), snapshot.GetName(), err)
	}

	existing, err := resources.Get(ctx, snapshot.GetName(), metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get existing VolumeSnapshot %s/%s: %w", snapshot.GetNamespace(), snapshot.GetName(), err)
	}
	if err := validateExpectedMetadata(existing, snapshot); err != nil {
		return fmt.Errorf("validate existing VolumeSnapshot %s/%s: %w", snapshot.GetNamespace(), snapshot.GetName(), err)
	}
	if !apiequality.Semantic.DeepEqual(existing.Object["spec"], snapshot.Object["spec"]) {
		return fmt.Errorf("existing VolumeSnapshot %s/%s has incompatible spec", snapshot.GetNamespace(), snapshot.GetName())
	}
	return nil
}

func (c *Client) WaitForSnapshotReady(ctx context.Context, namespace, name string, interval time.Duration) error {
	if c.dynamic == nil {
		return fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshots")
	}
	return poll(ctx, interval, func() (bool, error) {
		snapshot, err := c.dynamic.Resource(volumeSnapshotGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		ready, found, err := unstructured.NestedBool(snapshot.Object, "status", "readyToUse")
		if err != nil {
			return false, fmt.Errorf("read VolumeSnapshot %s/%s ready status: %w", namespace, name, err)
		}
		if found && ready {
			return true, nil
		}
		if message, found, _ := unstructured.NestedString(snapshot.Object, "status", "error", "message"); found && message != "" {
			return false, fmt.Errorf("VolumeSnapshot %s/%s reported error: %s", namespace, name, message)
		}
		return false, nil
	})
}

func (c *Client) ListSnapshots(ctx context.Context, namespace, selector string) ([]SnapshotInfo, error) {
	if c.dynamic == nil {
		return nil, fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshots")
	}
	list, err := c.dynamic.Resource(volumeSnapshotGVR).Namespace(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	items := make([]SnapshotInfo, 0, len(list.Items))
	for _, snapshot := range list.Items {
		items = append(items, SnapshotInfo{
			Name: snapshot.GetName(), Labels: snapshot.GetLabels(), Annotations: snapshot.GetAnnotations(),
			CreationTimestamp: snapshot.GetCreationTimestamp(), DeletionTimestamp: snapshot.GetDeletionTimestamp(),
		})
	}
	return items, nil
}

func (c *Client) DeleteSnapshot(ctx context.Context, namespace, name string, ownership Ownership, wait bool) error {
	if c.dynamic == nil {
		return fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshots")
	}
	resources := c.dynamic.Resource(volumeSnapshotGVR).Namespace(namespace)
	snapshot, err := resources.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get VolumeSnapshot %s/%s before deletion: %w", namespace, name, err)
	}
	if err := validateOwnership(snapshot, ownership); err != nil {
		return fmt.Errorf("refuse to delete VolumeSnapshot %s/%s: %w", namespace, name, err)
	}
	if err := resources.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete VolumeSnapshot %s/%s: %w", namespace, name, err)
	}
	if !wait {
		return nil
	}
	return poll(ctx, time.Second, func() (bool, error) {
		_, err := resources.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
}
