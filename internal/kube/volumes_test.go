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

func TestDeletePVCRejectsPipelineMismatch(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "clone", Namespace: "apps",
		Labels: managedPipelineLabels("data", "pipeline-a", pipeline.OperationBackup, pipeline.StageClone),
	}}
	typed := fake.NewSimpleClientset(pvc)
	client := NewClient(typed, nil)

	err := client.DeletePVC(context.Background(), "apps", "clone", PipelineOwnership(
		pipeline.Identity{SourcePVC: "data", PipelineID: "pipeline-b", Operation: pipeline.OperationBackup},
		pipeline.StageClone,
	), false)
	if err == nil || !strings.Contains(err.Error(), "refuse to delete") {
		t.Fatalf("DeletePVC error = %v, want ownership error", err)
	}
	if _, getErr := typed.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), "clone", metav1.GetOptions{}); getErr != nil {
		t.Fatalf("mismatched PVC was deleted: %v", getErr)
	}
}
