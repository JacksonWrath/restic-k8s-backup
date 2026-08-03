package kube

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestAssertPVCNotMountedByActivePodRejectsActiveAndTerminatingPods(t *testing.T) {
	t.Parallel()

	terminatingAt := metav1.NewTime(time.Unix(1, 0))
	tests := []struct {
		name string
		pod  *corev1.Pod
	}{
		{
			name: "active",
			pod:  restoreTargetMountingPod("writer", corev1.PodRunning, nil),
		},
		{
			name: "terminating but non-terminal",
			pod:  restoreTargetMountingPod("terminating-writer", corev1.PodRunning, &terminatingAt),
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			client := NewClient(fake.NewSimpleClientset(test.pod), nil)
			err := client.AssertPVCNotMountedByActivePod(context.Background(), "apps", "data")
			if err == nil {
				t.Fatal("AssertPVCNotMountedByActivePod returned nil error")
			}
			if !strings.Contains(err.Error(), test.pod.Name) || !strings.Contains(err.Error(), "data") {
				t.Fatalf("error %q does not identify the blocking Pod and PVC", err)
			}
		})
	}
}

func TestAssertPVCNotMountedByActivePodIgnoresTerminalPods(t *testing.T) {
	t.Parallel()

	for _, phase := range []corev1.PodPhase{corev1.PodSucceeded, corev1.PodFailed} {
		phase := phase
		t.Run(string(phase), func(t *testing.T) {
			t.Parallel()

			pod := restoreTargetMountingPod("finished-writer", phase, nil)
			client := NewClient(fake.NewSimpleClientset(pod), nil)
			if err := client.AssertPVCNotMountedByActivePod(context.Background(), "apps", "data"); err != nil {
				t.Fatalf("AssertPVCNotMountedByActivePod rejected terminal Pod: %v", err)
			}
		})
	}
}

func TestAssertPVCNotMountedByActivePodFailsClosedOnListError(t *testing.T) {
	t.Parallel()

	typed := fake.NewSimpleClientset()
	typed.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("denied"))
	})
	client := NewClient(typed, nil)

	err := client.AssertPVCNotMountedByActivePod(context.Background(), "apps", "data")
	if err == nil || !strings.Contains(err.Error(), "list Pods before restore target-use check") {
		t.Fatalf("AssertPVCNotMountedByActivePod error = %v, want wrapped Pod list failure", err)
	}
}

func restoreTargetMountingPod(name string, phase corev1.PodPhase, deletionTimestamp *metav1.Time) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "apps", DeletionTimestamp: deletionTimestamp},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name: "target",
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: "data",
			}},
		}}},
		Status: corev1.PodStatus{Phase: phase},
	}
}
