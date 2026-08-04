package orchestrator

import (
	"context"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

func TestConsumeTerminalInspectionDeletesDisabledAndMissingSources(t *testing.T) {
	for _, tc := range []struct {
		name    string
		source  string
		objects []runtime.Object
	}{
		{name: "disabled", source: "disabled", objects: []runtime.Object{&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "disabled", Namespace: "apps"}}}},
		{name: "missing", source: "missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job, pod := inspectionFixture(t, "inspect-"+tc.name, tc.source, run.OperationBackup, true, "")
			objects := append([]runtime.Object{job, pod}, tc.objects...)
			client := fake.NewSimpleClientset(objects...)
			o := testOrchestrator(client)
			inv, err := o.inventory(context.Background(), []string{"apps"})
			if err != nil {
				t.Fatal(err)
			}
			if err := o.consumeTerminalInspections(context.Background(), inv); err != nil {
				t.Fatal(err)
			}
			if jobCount(t, client, "apps") != 0 {
				t.Fatal("terminal inspection was retained")
			}
		})
	}
}

func TestTerminalInspectionUncertainEvidenceIsPreserved(t *testing.T) {
	job, pod := inspectionFixture(t, "inspect", "missing", run.OperationBackup, true, "not-json")
	client := fake.NewSimpleClientset(job, pod)
	o := testOrchestrator(client)
	inv, err := o.inventory(context.Background(), []string{"apps"})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.consumeTerminalInspections(context.Background(), inv); err == nil {
		t.Fatal("unreadable inspection was accepted")
	}
	if jobCount(t, client, "apps") != 1 {
		t.Fatal("unreadable inspection was deleted")
	}
}

func TestInspectionRejectsDuplicateAndMalformedRequests(t *testing.T) {
	t.Run("duplicate active", func(t *testing.T) {
		first, firstPod := inspectionFixture(t, "inspect-one", "data", run.OperationBackup, false, "")
		second, secondPod := inspectionFixture(t, "inspect-two", "data", run.OperationBackup, false, "")
		client := fake.NewSimpleClientset(first, firstPod, second, secondPod, enabledPVC("apps", "data"))
		o := testOrchestrator(client)
		inv, err := o.inventory(context.Background(), []string{"apps"})
		if err != nil {
			t.Fatal(err)
		}
		if err := o.runNamespace(context.Background(), "apps", inv); err == nil {
			t.Fatal("duplicate active inspections were silently skipped")
		}
		if jobCount(t, client, "apps") != 2 {
			t.Fatal("duplicate active inspection evidence was changed")
		}
	})
	t.Run("malformed active request", func(t *testing.T) {
		job, pod := inspectionFixture(t, "inspect", "data", run.OperationBackup, false, "")
		setInspectionRequest(job, "not-json")
		client := fake.NewSimpleClientset(job, pod, enabledPVC("apps", "data"))
		o := testOrchestrator(client)
		inv, err := o.inventory(context.Background(), []string{"apps"})
		if err != nil {
			t.Fatal(err)
		}
		if err := o.runNamespace(context.Background(), "apps", inv); err == nil {
			t.Fatal("malformed active inspection was silently skipped")
		}
		if jobCount(t, client, "apps") != 1 {
			t.Fatal("malformed active inspection was changed")
		}
	})
	t.Run("malformed terminal request", func(t *testing.T) {
		job, pod := inspectionFixture(t, "inspect", "data", run.OperationBackup, true, "")
		setInspectionRequest(job, "not-json")
		client := fake.NewSimpleClientset(job, pod, enabledPVC("apps", "data"))
		o := testOrchestrator(client)
		inv, err := o.inventory(context.Background(), []string{"apps"})
		if err != nil {
			t.Fatal(err)
		}
		if err := o.runNamespace(context.Background(), "apps", inv); err == nil {
			t.Fatal("malformed terminal inspection was accepted")
		}
		if jobCount(t, client, "apps") != 1 {
			t.Fatal("malformed terminal inspection was changed")
		}
	})
}

func TestTerminalStaleInspectionIsConsumedBeforeOptionalReplacement(t *testing.T) {
	job, pod := inspectionFixture(t, "inspect-old", "data", run.OperationBackup, true, "")
	client := fake.NewSimpleClientset(job, pod)
	o := testOrchestrator(client)
	ref, err := repository.NewRepositoryRef("home", "apps", "data")
	if err != nil {
		t.Fatal(err)
	}
	current := testRunID(t, "fedcba9876543210")
	items := []kube.ManagedInspection{{Job: job, Identity: kube.ManagedIdentity{Instance: "home", RunID: testRunID(t, "0123456789abcdef"), SourcePVC: "data", Operation: run.OperationBackup}, Terminal: true, Succeeded: true}}
	if _, ready, created, err := o.inspect(context.Background(), enabledPVC("apps", "data"), ref, run.OperationBackup, current, "", items, false); err != nil || ready || created {
		t.Fatalf("ready=%t created=%t err=%v", ready, created, err)
	}
	if jobCount(t, client, "apps") != 0 {
		t.Fatal("stale inspection was not consumed without capacity")
	}

	job, pod = inspectionFixture(t, "inspect-old", "data", run.OperationBackup, true, "")
	client = fake.NewSimpleClientset(job, pod)
	o = testOrchestrator(client)
	o.ids = fixedIDs()
	items[0].Job = job
	if _, ready, created, err := o.inspect(context.Background(), enabledPVC("apps", "data"), ref, run.OperationBackup, current, "", items, true); err != nil || ready || !created {
		t.Fatalf("ready=%t created=%t err=%v", ready, created, err)
	}
	if jobCount(t, client, "apps") != 1 {
		t.Fatal("stale inspection was not replaced")
	}
}

func setInspectionRequest(job *batchv1.Job, value string) {
	for container := range job.Spec.Template.Spec.Containers {
		for env := range job.Spec.Template.Spec.Containers[container].Env {
			if job.Spec.Template.Spec.Containers[container].Env[env].Name == restic.InspectionRequestEnvironment {
				job.Spec.Template.Spec.Containers[container].Env[env].Value = value
				return
			}
		}
	}
}
