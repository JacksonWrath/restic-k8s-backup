package kube

import (
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"k8s.io/apimachinery/pkg/util/validation"
)

type fixedClock struct {
	value time.Time
}

func (c fixedClock) Now() time.Time {
	return c.value
}

func TestMetadataBuilderPreservesFullValuesOutsideLabels(t *testing.T) {
	t.Parallel()

	longSource := strings.Repeat("source-pvc-", 10)
	longSnapshot := strings.Repeat("snapshot-selector/", 6)
	identity := pipeline.Identity{
		PipelineID: "20260722t120000.000000000z-abc123",
		SourcePVC:  longSource,
		Operation:  pipeline.OperationRestore,
	}
	metadata := MetadataBuilder{
		OrchestratedBy: strings.Repeat("cronjob/", 12),
		Clock:          fixedClock{value: time.Unix(1234, 0)},
	}.Build(identity, pipeline.StageRestore, Relationships{SnapshotName: longSnapshot})

	for key, value := range metadata.Labels {
		if problems := validation.IsValidLabelValue(value); len(problems) != 0 {
			t.Errorf("label %s=%q is invalid: %v", key, value, problems)
		}
	}
	if got := metadata.Annotations[AnnotationSourcePVC]; got != longSource {
		t.Errorf("full source annotation = %q, want %q", got, longSource)
	}
	if got := metadata.Annotations[AnnotationSnapshotName]; got != longSnapshot {
		t.Errorf("full snapshot annotation = %q, want %q", got, longSnapshot)
	}
	if got := metadata.Annotations[AnnotationTimestamp]; got != "1234" {
		t.Errorf("timestamp annotation = %q, want 1234", got)
	}
	for key, want := range map[string]string{
		LabelManagedBy:  ManagedByValue,
		LabelOperation:  string(pipeline.OperationRestore),
		LabelStage:      string(pipeline.StageRestore),
		LabelPipelineID: identity.PipelineID,
	} {
		if got := metadata.Labels[key]; got != want {
			t.Errorf("label %s = %q, want %q", key, got, want)
		}
	}
}
