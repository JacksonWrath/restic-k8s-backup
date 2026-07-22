package kube

import (
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

type VolumeSnapshotSpec struct {
	Name          string
	Namespace     string
	SourcePVCName string
	SnapshotClass string
	Metadata      Metadata
}

func BuildVolumeSnapshot(spec VolumeSnapshotSpec) *unstructured.Unstructured {
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]any{
				"name":        spec.Name,
				"namespace":   spec.Namespace,
				"labels":      spec.Metadata.Labels,
				"annotations": spec.Metadata.Annotations,
			},
			"spec": map[string]any{
				"source": map[string]any{
					"persistentVolumeClaimName": spec.SourcePVCName,
				},
				"volumeSnapshotClassName": spec.SnapshotClass,
			},
		},
	}
}

type DerivedPVCPurpose string

const (
	DerivedPVCClone              DerivedPVCPurpose = "clone"
	DerivedPVCVerificationTarget DerivedPVCPurpose = "verification-target"
)

type DerivedPVCSpec struct {
	Name         string
	SourcePVC    *corev1.PersistentVolumeClaim
	Purpose      DerivedPVCPurpose
	SnapshotName string
	Metadata     Metadata
}

func BuildDerivedPVC(spec DerivedPVCSpec) (*corev1.PersistentVolumeClaim, error) {
	if spec.SourcePVC == nil {
		return nil, fmt.Errorf("source PVC is required")
	}
	if spec.Name == "" {
		return nil, fmt.Errorf("derived PVC name is required")
	}

	mode := corev1.PersistentVolumeFilesystem
	if spec.SourcePVC.Spec.VolumeMode != nil {
		mode = *spec.SourcePVC.Spec.VolumeMode
	}

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        spec.Name,
			Namespace:   spec.SourcePVC.Namespace,
			Labels:      spec.Metadata.Labels,
			Annotations: spec.Metadata.Annotations,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: spec.SourcePVC.Spec.AccessModes,
			Resources:   spec.SourcePVC.Spec.Resources,
			VolumeMode:  &mode,
		},
	}
	if spec.SourcePVC.Spec.StorageClassName != nil {
		pvc.Spec.StorageClassName = spec.SourcePVC.Spec.StorageClassName
	}

	switch spec.Purpose {
	case DerivedPVCClone:
		if spec.SnapshotName == "" {
			return nil, fmt.Errorf("snapshot name is required for clone PVC")
		}
		pvc.Spec.DataSource = &corev1.TypedLocalObjectReference{
			APIGroup: stringPointer("snapshot.storage.k8s.io"),
			Kind:     "VolumeSnapshot",
			Name:     spec.SnapshotName,
		}
	case DerivedPVCVerificationTarget:
		if spec.SnapshotName != "" {
			return nil, fmt.Errorf("verification target PVC cannot have a snapshot data source")
		}
	default:
		return nil, fmt.Errorf("unsupported derived PVC purpose %q", spec.Purpose)
	}

	return pvc, nil
}

func BuildAnnotationMergePatch(set map[string]string, remove ...string) ([]byte, error) {
	annotations := make(map[string]*string, len(set)+len(remove))
	for key, value := range set {
		valueCopy := value
		annotations[key] = &valueCopy
	}
	for _, key := range remove {
		annotations[key] = nil
	}

	payload := annotationPatch{
		Metadata: annotationPatchMetadata{Annotations: annotations},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal annotation merge patch: %w", err)
	}
	return body, nil
}

type annotationPatch struct {
	Metadata annotationPatchMetadata `json:"metadata"`
}

type annotationPatchMetadata struct {
	Annotations map[string]*string `json:"annotations"`
}

func stringPointer(value string) *string {
	return &value
}
