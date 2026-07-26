package kube

import (
	"context"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestEnsureRunnerCredentialSecretCreatesAndRotatesOwnedSecret(t *testing.T) {
	t.Parallel()

	typed := fake.NewSimpleClientset()
	client := NewClient(typed, nil)
	expected, err := BuildRunnerCredentialSecret("apps", "first-password")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.EnsureRunnerCredentialSecret(context.Background(), expected); err != nil {
		t.Fatalf("create runner credential Secret: %v", err)
	}

	created, err := typed.CoreV1().Secrets("apps").Get(context.Background(), RunnerCredentialSecretName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := string(created.Data[RunnerCredentialSecretKey]); got != "first-password" {
		t.Fatalf("created password = %q", got)
	}
	if created.Labels[LabelManagedBy] != ManagedByValue || created.Labels[LabelStage] != string(pipeline.StageCredentials) {
		t.Fatalf("created Secret lacks credential ownership metadata: %#v", created.Labels)
	}

	rotated, _ := BuildRunnerCredentialSecret("apps", "second-password")
	if err := client.EnsureRunnerCredentialSecret(context.Background(), rotated); err != nil {
		t.Fatalf("rotate runner credential Secret: %v", err)
	}
	updated, err := typed.CoreV1().Secrets("apps").Get(context.Background(), RunnerCredentialSecretName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := string(updated.Data[RunnerCredentialSecretKey]); got != "second-password" {
		t.Fatalf("rotated password = %q", got)
	}
}

func TestEnsureRunnerCredentialSecretRejectsUnmanagedCollision(t *testing.T) {
	t.Parallel()

	existing := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: RunnerCredentialSecretName, Namespace: "apps"}}
	typed := fake.NewSimpleClientset(existing)
	client := NewClient(typed, nil)
	expected, _ := BuildRunnerCredentialSecret("apps", "managed-password")

	err := client.EnsureRunnerCredentialSecret(context.Background(), expected)
	if err == nil || !strings.Contains(err.Error(), "left untouched") {
		t.Fatalf("EnsureRunnerCredentialSecret error = %v, want collision error", err)
	}
	after, getErr := typed.CoreV1().Secrets("apps").Get(context.Background(), RunnerCredentialSecretName, metav1.GetOptions{})
	if getErr != nil {
		t.Fatal(getErr)
	}
	if len(after.Data) != 0 {
		t.Fatalf("unmanaged Secret was mutated: %#v", after.Data)
	}
}

func TestDeleteRunnerCredentialSecretValidatesOwnership(t *testing.T) {
	t.Parallel()

	existing := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: RunnerCredentialSecretName, Namespace: "apps"}}
	typed := fake.NewSimpleClientset(existing)
	client := NewClient(typed, nil)
	if err := client.DeleteRunnerCredentialSecret(context.Background(), "apps"); err == nil || !strings.Contains(err.Error(), "refuse to delete") {
		t.Fatalf("DeleteRunnerCredentialSecret error = %v, want ownership error", err)
	}
	if _, err := typed.CoreV1().Secrets("apps").Get(context.Background(), RunnerCredentialSecretName, metav1.GetOptions{}); err != nil {
		t.Fatalf("unmanaged Secret was deleted: %v", err)
	}
}
