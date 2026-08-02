package kube

import (
	"context"
	"slices"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestDiscoverActiveRunnerJobsExcludesTerminalJobsAndRequiresUID(t *testing.T) {
	t.Parallel()

	active := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: "active", Namespace: "apps", Labels: map[string]string{LabelManagedBy: ManagedByValue},
	}}
	terminal := active.DeepCopy()
	terminal.Name = "terminal"
	terminal.Status.Succeeded = 1
	secret, err := BuildRunnerCredentialSecret("apps", "password")
	if err != nil {
		t.Fatal(err)
	}
	client := NewClient(fake.NewSimpleClientset(active, terminal, secret), nil)

	descriptions, err := client.DiscoverActiveRunnerJobs(context.Background(), "apps")
	if err != nil {
		t.Fatalf("DiscoverActiveRunnerJobs returned error: %v", err)
	}
	if len(descriptions) != 1 || descriptions[0].Name != active.Name {
		t.Fatalf("active descriptions = %#v, want only %q", descriptions, active.Name)
	}
	if !slices.Contains(descriptions[0].ValidationIssues, "active runner Job has no UID") {
		t.Fatalf("validation issues = %v, want missing UID", descriptions[0].ValidationIssues)
	}
}
