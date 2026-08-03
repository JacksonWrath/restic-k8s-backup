package kube

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestCompareAndPatchPVCAnnotationsRequiresExactOldProjectionAndReadsBack(t *testing.T) {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data", Namespace: "apps", ResourceVersion: "7",
		Annotations: map[string]string{"old": "value", "remove": "me", "unrelated": "preserve"},
	}}
	client := NewClient(fake.NewSimpleClientset(pvc), nil)
	old := "value"
	updated, err := client.CompareAndPatchPVCAnnotations(context.Background(), "apps", "data", map[string]*string{
		"old": &old, "new": nil,
	}, map[string]string{"old": "changed", "new": "added"}, "remove")
	if err != nil {
		t.Fatal(err)
	}
	if updated.Annotations["old"] != "changed" || updated.Annotations["new"] != "added" || updated.Annotations["unrelated"] != "preserve" {
		t.Fatalf("updated annotations = %#v", updated.Annotations)
	}
	if _, found := updated.Annotations["remove"]; found {
		t.Fatal("exact patch retained removed annotation")
	}
	if _, err := client.CompareAndPatchPVCAnnotations(context.Background(), "apps", "data", map[string]*string{"old": &old}, nil); err == nil {
		t.Fatal("exact patch accepted a changed old projection")
	}
}
