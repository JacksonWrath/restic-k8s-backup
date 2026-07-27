package kube

import (
	"context"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	RunnerCredentialSecretName = "backup-restic-credentials"
	RunnerCredentialSecretKey  = "password"
)

// BuildRunnerCredentialSecret renders the stable, orchestrator-owned Secret
// consumed by Restic runners in a target namespace. The source Secret remains
// separate so an operator-provisioned credential is never adopted or deleted.
func BuildRunnerCredentialSecret(namespace, password string) (*corev1.Secret, error) {
	if namespace == "" {
		return nil, fmt.Errorf("runner credential namespace is required")
	}
	if password == "" {
		return nil, fmt.Errorf("runner credential password is required")
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      RunnerCredentialSecretName,
			Namespace: namespace,
			Labels: map[string]string{
				LabelManagedBy:      ManagedByValue,
				LabelOrchestratedBy: SafeLabelValue("restic-backup-orchestrator"),
				LabelStage:          string(pipeline.StageCredentials),
			},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{RunnerCredentialSecretKey: []byte(password)},
	}, nil
}

// EnsureRunnerCredentialSecret creates or rotates an owned target-namespace
// credential. Same-named unmanaged or incompatible immutable Secrets are left
// untouched.
func (c *Client) EnsureRunnerCredentialSecret(ctx context.Context, expected *corev1.Secret) error {
	if expected == nil {
		return fmt.Errorf("runner credential Secret is required")
	}
	if expected.Name != RunnerCredentialSecretName {
		return fmt.Errorf("runner credential Secret name must be %q", RunnerCredentialSecretName)
	}
	if err := validateOwnership(expected, ManagedOwnership(pipeline.StageCredentials)); err != nil {
		return fmt.Errorf("invalid expected runner credential Secret metadata: %w", err)
	}
	secrets := c.typed.CoreV1().Secrets(expected.Namespace)
	existing, err := secrets.Get(ctx, expected.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if _, createErr := secrets.Create(ctx, expected, metav1.CreateOptions{}); createErr == nil {
			return nil
		} else if !apierrors.IsAlreadyExists(createErr) {
			return fmt.Errorf("create runner credential Secret %s/%s: %w", expected.Namespace, expected.Name, createErr)
		}
		existing, err = secrets.Get(ctx, expected.Name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get concurrently created runner credential Secret %s/%s: %w", expected.Namespace, expected.Name, err)
		}
	}
	if err != nil {
		return fmt.Errorf("get runner credential Secret %s/%s: %w", expected.Namespace, expected.Name, err)
	}
	if err := validateOwnership(existing, ManagedOwnership(pipeline.StageCredentials)); err != nil {
		return fmt.Errorf("runner credential Secret name collision %s/%s was left untouched: %w", expected.Namespace, expected.Name, err)
	}
	if existing.Type != corev1.SecretTypeOpaque {
		return fmt.Errorf("managed runner credential Secret %s/%s has incompatible type %q and was left untouched", expected.Namespace, expected.Name, existing.Type)
	}
	if apiequality.Semantic.DeepEqual(existing.Data, expected.Data) {
		return nil
	}
	if existing.Immutable != nil && *existing.Immutable {
		return fmt.Errorf("managed runner credential Secret %s/%s is immutable and cannot be rotated", expected.Namespace, expected.Name)
	}
	updated := existing.DeepCopy()
	updated.Data = expected.Data
	updated.Labels = expected.Labels
	if _, err := secrets.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("update runner credential Secret %s/%s: %w", expected.Namespace, expected.Name, err)
	}
	return nil
}

func (c *Client) DeleteRunnerCredentialSecret(ctx context.Context, namespace string) error {
	secret, err := c.preflightRunnerCredentialSecretDeletion(ctx, namespace)
	if err != nil || secret == nil {
		return err
	}
	secrets := c.typed.CoreV1().Secrets(namespace)
	if err := secrets.Delete(ctx, RunnerCredentialSecretName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete runner credential Secret %s/%s: %w", namespace, RunnerCredentialSecretName, err)
	}
	return nil
}

// PreflightRunnerCredentialSecretDeletion validates the exact managed Secret
// without mutating it. Deletion repeats this check to close the race window.
func (c *Client) PreflightRunnerCredentialSecretDeletion(ctx context.Context, namespace string) error {
	_, err := c.preflightRunnerCredentialSecretDeletion(ctx, namespace)
	return err
}

func (c *Client) preflightRunnerCredentialSecretDeletion(ctx context.Context, namespace string) (*corev1.Secret, error) {
	secrets := c.typed.CoreV1().Secrets(namespace)
	secret, err := secrets.Get(ctx, RunnerCredentialSecretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get runner credential Secret %s/%s before deletion: %w", namespace, RunnerCredentialSecretName, err)
	}
	if err := validateOwnership(secret, ManagedOwnership(pipeline.StageCredentials)); err != nil {
		return nil, fmt.Errorf("refuse to delete runner credential Secret %s/%s: %w", namespace, RunnerCredentialSecretName, err)
	}
	return secret.DeepCopy(), nil
}
