package kube

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (c *Client) CreateOrValidatePVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	claims := c.typed.CoreV1().PersistentVolumeClaims(pvc.Namespace)
	if _, err := claims.Create(ctx, pvc, metav1.CreateOptions{}); err == nil {
		return nil
	} else if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create PVC %s/%s: %w", pvc.Namespace, pvc.Name, err)
	}
	existing, err := claims.Get(ctx, pvc.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get existing PVC %s/%s: %w", pvc.Namespace, pvc.Name, err)
	}
	if err := validateExpectedMetadata(existing, pvc); err != nil {
		return fmt.Errorf("validate existing PVC %s/%s: %w", pvc.Namespace, pvc.Name, err)
	}
	if !apiequality.Semantic.DeepDerivative(pvc.Spec, existing.Spec) {
		return fmt.Errorf("existing PVC %s/%s has incompatible spec", pvc.Namespace, pvc.Name)
	}
	return nil
}

func (c *Client) WaitForPVCBound(ctx context.Context, namespace, name string, interval time.Duration) error {
	return poll(ctx, interval, func() (bool, error) {
		pvc, err := c.typed.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		if pvc.DeletionTimestamp != nil {
			return false, fmt.Errorf("PVC %s/%s is terminating", namespace, name)
		}
		return pvc.Status.Phase == corev1.ClaimBound, nil
	})
}

func (c *Client) DeletePVC(ctx context.Context, namespace, name string, ownership Ownership, wait bool) error {
	claims := c.typed.CoreV1().PersistentVolumeClaims(namespace)
	pvc, err := claims.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get PVC %s/%s before deletion: %w", namespace, name, err)
	}
	if err := validateOwnership(pvc, ownership); err != nil {
		return fmt.Errorf("refuse to delete PVC %s/%s: %w", namespace, name, err)
	}
	if err := claims.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete PVC %s/%s: %w", namespace, name, err)
	}
	if !wait {
		return nil
	}
	return poll(ctx, time.Second, func() (bool, error) {
		_, err := claims.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
}

func (c *Client) DeletePV(ctx context.Context, name string, ownership Ownership, wait bool) error {
	volumes := c.typed.CoreV1().PersistentVolumes()
	pv, err := volumes.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get PV %s before deletion: %w", name, err)
	}
	if err := validateOwnership(pv, ownership); err != nil {
		return fmt.Errorf("refuse to delete PV %s: %w", name, err)
	}
	if err := volumes.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete PV %s: %w", name, err)
	}
	if !wait {
		return nil
	}
	return poll(ctx, time.Second, func() (bool, error) {
		_, err := volumes.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
}

func poll(ctx context.Context, interval time.Duration, fn func() (bool, error)) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		done, err := fn()
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
