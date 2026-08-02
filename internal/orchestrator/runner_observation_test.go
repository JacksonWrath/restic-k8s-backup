package orchestrator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func TestWaitForJobCompletionPodPendingTimeout(t *testing.T) {
	origTimeout := podPendingTimeout
	podPendingTimeout = 50 * time.Millisecond
	defer func() { podPendingTimeout = origTimeout }()

	jobName := "test-pending-job"
	namespace := "default"
	podName := "test-pending-pod"

	client := fake.NewSimpleClientset(
		&batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName,
				Namespace: namespace,
				UID:       types.UID(jobName + "-uid"),
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              podName,
				Namespace:         namespace,
				UID:               types.UID(podName + "-uid"),
				Labels:            map[string]string{"job-name": jobName},
				CreationTimestamp: metav1.NewTime(time.Now().Add(-1 * time.Minute)),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: jobName, UID: types.UID(jobName + "-uid"), Controller: func() *bool { value := true; return &value }(),
				}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name: "restic",
						State: corev1.ContainerState{
							Waiting: &corev1.ContainerStateWaiting{
								Reason:  "ImagePullBackOff",
								Message: "Back-off pulling image",
							},
						},
					},
				},
			},
		},
	)

	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config:     config.Config{},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	observation, err := o.waitForJobCompletion(context.Background(), namespace, jobName)
	if err != nil {
		t.Fatalf("expected no error from waitForJobCompletion on timeout, got %v", err)
	}
	if observation.State != kube.JobObservationStillActive {
		t.Fatalf("waitForJobCompletion state = %q, want %q", observation.State, kube.JobObservationStillActive)
	}

	if _, err := o.observeRunnerCompletion(context.Background(), namespace, jobName); err == nil {
		t.Fatal("observeRunnerCompletion returned nil error for a still-active Job")
	} else {
		var incomplete *runnerObservationIncompleteError
		if !errors.As(err, &incomplete) {
			t.Fatalf("observeRunnerCompletion error = %T %v, want runnerObservationIncompleteError", err, err)
		}
	}
	for _, action := range client.Actions() {
		if action.GetVerb() == "delete" {
			t.Fatalf("still-active Job was mutated after Pending timeout: %#v", action)
		}
	}

	failureDetail := o.describeJobFailure(context.Background(), namespace, jobName)
	if !strings.Contains(failureDetail, "phase=Pending") {
		t.Errorf("expected describeJobFailure to contain 'phase=Pending', got %q", failureDetail)
	}
	if !strings.Contains(failureDetail, "ImagePullBackOff") {
		t.Errorf("expected describeJobFailure to contain containerReason 'ImagePullBackOff', got %q", failureDetail)
	}
}
