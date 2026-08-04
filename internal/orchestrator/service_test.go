package orchestrator

import (
	"testing"

	"k8s.io/client-go/kubernetes/fake"
)

func TestNewSuppliesPerOrchestratorRuntimeDefaults(t *testing.T) {
	o := testOrchestrator(fake.NewSimpleClientset())
	if o.now == nil || o.ids.NewID == nil {
		t.Fatal("clock or run-ID source was not supplied")
	}
	if o.pollInterval != defaultPollInterval {
		t.Fatalf("poll interval=%s, want %s", o.pollInterval, defaultPollInterval)
	}
}
