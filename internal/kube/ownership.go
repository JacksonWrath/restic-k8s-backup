package kube

import (
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Ownership describes the management identity a resource must have before it
// can be reused, mutated, or deleted. Empty identity fields are deliberately
// not checked, which supports explicit cluster-wide managed cleanup.
type Ownership struct {
	SourcePVC  string
	PipelineID string
	Operation  pipeline.Operation
	Stages     []pipeline.Stage
}

func ManagedOwnership(stages ...pipeline.Stage) Ownership {
	return Ownership{Stages: stages}
}

func PipelineOwnership(identity pipeline.Identity, stages ...pipeline.Stage) Ownership {
	return Ownership{
		SourcePVC:  identity.SourcePVC,
		PipelineID: identity.PipelineID,
		Operation:  identity.Operation,
		Stages:     stages,
	}
}

// ValidateOwnership exposes the facade's ownership rule for callers that have
// already listed an object as part of a read-only cleanup preflight. Mutating
// methods repeat this validation against the current object before deletion.
func ValidateOwnership(object metav1.Object, expected Ownership) error {
	return validateOwnership(object, expected)
}

func validateOwnership(object metav1.Object, expected Ownership) error {
	labels := object.GetLabels()
	annotations := object.GetAnnotations()
	if labels[LabelManagedBy] != ManagedByValue {
		return fmt.Errorf("resource %s is not managed by %s", object.GetName(), ManagedByValue)
	}
	if expected.SourcePVC != "" {
		actual := annotations[AnnotationSourcePVC]
		if actual == "" {
			actual = labels[LabelSourcePVC]
		}
		if actual != expected.SourcePVC && actual != SafeLabelValue(expected.SourcePVC) {
			return fmt.Errorf("resource %s belongs to source PVC %q, expected %q", object.GetName(), actual, expected.SourcePVC)
		}
	}
	if expected.PipelineID != "" && labels[LabelPipelineID] != SafeLabelValue(expected.PipelineID) {
		return fmt.Errorf("resource %s belongs to pipeline %q, expected %q", object.GetName(), labels[LabelPipelineID], expected.PipelineID)
	}
	if expected.Operation != "" && labels[LabelOperation] != string(expected.Operation) {
		return fmt.Errorf("resource %s belongs to operation %q, expected %q", object.GetName(), labels[LabelOperation], expected.Operation)
	}
	if len(expected.Stages) > 0 {
		actual := pipeline.Stage(labels[LabelStage])
		for _, stage := range expected.Stages {
			if actual == stage {
				return nil
			}
		}
		return fmt.Errorf("resource %s belongs to stage %q, expected one of %v", object.GetName(), actual, expected.Stages)
	}
	return nil
}

func validateExpectedMetadata(actual, expected metav1.Object) error {
	labels := expected.GetLabels()
	identity := pipeline.Identity{
		SourcePVC:  labels[LabelSourcePVC],
		PipelineID: labels[LabelPipelineID],
		Operation:  pipeline.Operation(labels[LabelOperation]),
	}
	if fullSource := expected.GetAnnotations()[AnnotationSourcePVC]; fullSource != "" {
		identity.SourcePVC = fullSource
	}
	ownership := PipelineOwnership(identity)
	if stage := pipeline.Stage(labels[LabelStage]); stage != "" {
		ownership.Stages = []pipeline.Stage{stage}
	}
	if err := validateOwnership(actual, ownership); err != nil {
		return err
	}

	for _, key := range []string{LabelSnapshotName, LabelClonePVCName, LabelRestorePVCName, LabelResticSnapshotID} {
		if value := labels[key]; value != "" && actual.GetLabels()[key] != value {
			return fmt.Errorf("resource %s has %s=%q, expected %q", actual.GetName(), key, actual.GetLabels()[key], value)
		}
	}
	for _, key := range []string{AnnotationSnapshotName, AnnotationClonePVCName, AnnotationRestorePVCName, AnnotationResticSnapshotID, AnnotationRepositoryScope, AnnotationRestoreRequest} {
		if value := expected.GetAnnotations()[key]; value != "" && actual.GetAnnotations()[key] != value {
			return fmt.Errorf("resource %s has %s=%q, expected %q", actual.GetName(), key, actual.GetAnnotations()[key], value)
		}
	}
	return nil
}
