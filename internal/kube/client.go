package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
)

var volumeSnapshotGVR = schema.GroupVersionResource{
	Group:    "snapshot.storage.k8s.io",
	Version:  "v1",
	Resource: "volumesnapshots",
}

// Client is the concrete Kubernetes boundary used by the orchestrator. It
// owns both the typed client and the dynamic VolumeSnapshot client so callers
// do not need to coordinate raw Kubernetes API operations.
type Client struct {
	typed   kubernetes.Interface
	dynamic dynamic.Interface
	logger  *slog.Logger
}

func NewForConfig(config *rest.Config, loggers ...*slog.Logger) (*Client, error) {
	typed, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("build typed Kubernetes client: %w", err)
	}
	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("build dynamic Kubernetes client: %w", err)
	}
	return NewClient(typed, dynamicClient, loggers...), nil
}

// NewClient supports focused tests with client-go fake clients.
func NewClient(typed kubernetes.Interface, dynamicClient dynamic.Interface, loggers ...*slog.Logger) *Client {
	logger := slog.Default()
	if len(loggers) > 0 && loggers[0] != nil {
		logger = loggers[0]
	}
	return &Client{typed: typed, dynamic: dynamicClient, logger: logger}
}

func (c *Client) ListNamespaces(ctx context.Context) ([]string, error) {
	namespaces, err := c.typed.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list namespaces: %w", err)
	}
	items := make([]string, 0, len(namespaces.Items))
	for _, namespace := range namespaces.Items {
		items = append(items, namespace.Name)
	}
	sort.Strings(items)
	return items, nil
}

func (c *Client) ListPVCs(ctx context.Context, namespace, selector string) (*corev1.PersistentVolumeClaimList, error) {
	items, err := c.typed.CoreV1().PersistentVolumeClaims(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	return items, nil
}

func (c *Client) GetPVC(ctx context.Context, namespace, name string) (*corev1.PersistentVolumeClaim, error) {
	return c.typed.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
}

// RefreshPVC keeps the discovery identity across retries and lifecycle phases.
// The claim name may have been reused since the caller last observed it.
func (c *Client) RefreshPVC(ctx context.Context, source *corev1.PersistentVolumeClaim) (*corev1.PersistentVolumeClaim, error) {
	current, err := c.GetPVC(ctx, source.Namespace, source.Name)
	if err != nil {
		return nil, err
	}
	if current.UID != source.UID {
		return nil, fmt.Errorf("PVC %s/%s was replaced", source.Namespace, source.Name)
	}
	return current, nil
}

// AssertPVCNotMountedByActivePod rejects every non-terminal Pod that mounts
// the claim. A terminating Pod remains active: it can still write to the
// volume until Kubernetes reports a terminal phase.
func (c *Client) AssertPVCNotMountedByActivePod(ctx context.Context, namespace, claimName string) error {
	pods, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list Pods before restore target-use check: %w", err)
	}
	for _, pod := range pods.Items {
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, volume := range pod.Spec.Volumes {
			if volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ClaimName == claimName {
				return fmt.Errorf("non-terminal Pod %s mounts restore target PVC %s", pod.Name, claimName)
			}
		}
	}
	return nil
}

func (c *Client) ListPVs(ctx context.Context, selector string) (*corev1.PersistentVolumeList, error) {
	items, err := c.typed.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	return items, nil
}

func (c *Client) SecretValue(ctx context.Context, namespace, name, key string) (string, error) {
	secret, err := c.typed.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get Secret %s/%s: %w", namespace, name, err)
	}
	value, ok := secret.Data[key]
	if !ok {
		return "", fmt.Errorf("Secret %s/%s is missing key %q", namespace, name, key)
	}
	if len(value) == 0 {
		return "", fmt.Errorf("Secret %s/%s key %q is empty", namespace, name, key)
	}
	return string(value), nil
}

func (c *Client) PatchPVCAnnotations(ctx context.Context, namespace, name string, set map[string]string, remove ...string) error {
	annotations := make(map[string]any, len(set)+len(remove))
	for key, value := range set {
		annotations[key] = value
	}
	for _, key := range remove {
		annotations[key] = nil
	}
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": annotations}})
	if err != nil {
		return err
	}
	if _, err := c.typed.CoreV1().PersistentVolumeClaims(namespace).Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("patch PVC %s/%s annotations: %w", namespace, name, err)
	}
	return nil
}

// ErrPVCAnnotationPrecondition means a selected annotation no longer matches.
// Callers must revalidate their decision rather than blindly retrying it.
var ErrPVCAnnotationPrecondition = errors.New("PVC annotation precondition failed")

// CompareAndPatchPVCAnnotations performs an optimistic exact projection. Each
// conflict retry reads a fresh resourceVersion and rechecks every selected old
// value. Preconditions, readback failures, and non-conflict errors are not retried.
func (c *Client) CompareAndPatchPVCAnnotations(ctx context.Context, source *corev1.PersistentVolumeClaim, expected map[string]*string, set map[string]string, remove ...string) (*corev1.PersistentVolumeClaim, error) {
	return c.ValidateAndPatchPVCAnnotations(ctx, source, expected, set, nil, remove...)
}

// ValidateAndPatchPVCAnnotations also checks any external inputs on every
// attempt. The patch uses the resourceVersion of the PVC passed to validate.
func (c *Client) ValidateAndPatchPVCAnnotations(ctx context.Context, source *corev1.PersistentVolumeClaim, expected map[string]*string, set map[string]string, validate func(*corev1.PersistentVolumeClaim) error, remove ...string) (*corev1.PersistentVolumeClaim, error) {
	namespace, name := source.Namespace, source.Name
	var updated *corev1.PersistentVolumeClaim
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		current, err := c.RefreshPVC(ctx, source)
		if err != nil {
			return fmt.Errorf("get PVC %s/%s before exact annotation patch: %w", namespace, name, err)
		}
		for key, want := range expected {
			got, found := current.Annotations[key]
			if want == nil {
				if found {
					return fmt.Errorf("%w: PVC %s/%s annotation %s appeared before exact patch", ErrPVCAnnotationPrecondition, namespace, name, key)
				}
				continue
			}
			if !found || got != *want {
				return fmt.Errorf("%w: PVC %s/%s annotation %s changed before exact patch", ErrPVCAnnotationPrecondition, namespace, name, key)
			}
		}
		if validate != nil {
			if err := validate(current); err != nil {
				return err
			}
		}
		annotations := make(map[string]any, len(set)+len(remove))
		for key, value := range set {
			annotations[key] = value
		}
		for _, key := range remove {
			annotations[key] = nil
		}
		body, err := json.Marshal(map[string]any{"metadata": map[string]any{"resourceVersion": current.ResourceVersion, "annotations": annotations}})
		if err != nil {
			return fmt.Errorf("marshal exact PVC annotation patch: %w", err)
		}
		updated, err = c.typed.CoreV1().PersistentVolumeClaims(namespace).Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{})
		if err != nil {
			return fmt.Errorf("exactly patch PVC %s/%s annotations: %w", namespace, name, err)
		}
		if updated.UID != source.UID {
			return fmt.Errorf("PVC %s/%s was replaced during exact annotation patch", namespace, name)
		}
		for key, want := range set {
			if updated.Annotations[key] != want {
				return fmt.Errorf("PVC %s/%s exact annotation readback for %s differs", namespace, name, key)
			}
		}
		for _, key := range remove {
			if _, found := updated.Annotations[key]; found {
				return fmt.Errorf("PVC %s/%s exact annotation readback retained %s", namespace, name, key)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func IsAccessDenied(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err)
}

func IsNotFound(err error) bool {
	return apierrors.IsNotFound(err)
}
