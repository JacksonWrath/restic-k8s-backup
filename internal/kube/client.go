package kube

import (
	"context"
	"fmt"
	"sort"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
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
}

func NewForConfig(config *rest.Config) (*Client, error) {
	typed, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("build typed Kubernetes client: %w", err)
	}
	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("build dynamic Kubernetes client: %w", err)
	}
	return NewClient(typed, dynamicClient), nil
}

// NewClient supports focused tests with client-go fake clients.
func NewClient(typed kubernetes.Interface, dynamicClient dynamic.Interface) *Client {
	return &Client{typed: typed, dynamic: dynamicClient}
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
	body, err := BuildAnnotationMergePatch(set, remove...)
	if err != nil {
		return err
	}
	if _, err := c.typed.CoreV1().PersistentVolumeClaims(namespace).Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("patch PVC %s/%s annotations: %w", namespace, name, err)
	}
	return nil
}

func IsAccessDenied(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err)
}

func IsNotFound(err error) bool {
	return apierrors.IsNotFound(err)
}
