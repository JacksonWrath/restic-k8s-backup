package orchestrator

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPipelineSchedulerDoesNotAddWorkWhileDiscoveredRunnersMeetLimit(t *testing.T) {
	activeA := schedulerWork(t, "active-a", activeBackupState(t, "active-a"))
	activeB := schedulerWork(t, "active-b", activeBackupState(t, "active-b"))
	queued := schedulerWork(t, "queued", pipeline.Reconstruct("queued", false, nil))

	started := make(chan string, 3)
	finished := make(chan string, 3)
	releases := map[string]chan struct{}{
		"active-a": make(chan struct{}),
		"active-b": make(chan struct{}),
		"queued":   make(chan struct{}),
	}
	scheduler := pipelineScheduler{
		maxActive: 1,
		reconcile: func(_ context.Context, pvc *corev1.PersistentVolumeClaim, _ pipeline.State) error {
			started <- pvc.Name
			<-releases[pvc.Name]
			finished <- pvc.Name
			return nil
		},
	}

	done := make(chan []pipelineWorkResult, 1)
	go func() { done <- scheduler.Run(context.Background(), []pipelineWork{activeA, activeB, queued}) }()

	assertStartedSet(t, started, "active-a", "active-b")
	assertNotStarted(t, started, "queued")

	close(releases["active-a"])
	assertNextName(t, finished, "active-a")
	assertNotStarted(t, started, "queued")

	close(releases["active-b"])
	assertNextName(t, finished, "active-b")
	assertNextName(t, started, "queued")
	close(releases["queued"])

	for index, result := range <-done {
		if result.err != nil {
			t.Fatalf("result %d error = %v", index, result.err)
		}
	}
}

func TestPipelineSchedulerLimitsNewRunnerCapacity(t *testing.T) {
	work := []pipelineWork{
		schedulerWork(t, "queued-a", pipeline.Reconstruct("queued-a", false, nil)),
		schedulerWork(t, "queued-b", pipeline.Reconstruct("queued-b", false, nil)),
		schedulerWork(t, "queued-c", pipeline.Reconstruct("queued-c", false, nil)),
	}
	started := make(chan string, len(work))
	releases := map[string]chan struct{}{
		"queued-a": make(chan struct{}),
		"queued-b": make(chan struct{}),
		"queued-c": make(chan struct{}),
	}
	scheduler := pipelineScheduler{
		maxActive: 2,
		reconcile: func(_ context.Context, pvc *corev1.PersistentVolumeClaim, _ pipeline.State) error {
			started <- pvc.Name
			<-releases[pvc.Name]
			return nil
		},
	}

	done := make(chan []pipelineWorkResult, 1)
	go func() { done <- scheduler.Run(context.Background(), work) }()

	first := assertStartedSet(t, started, "queued-a", "queued-b")
	assertNotStarted(t, started, "queued-c")
	close(releases[first[0]])
	assertNextName(t, started, "queued-c")
	for _, name := range first[1:] {
		close(releases[name])
	}
	close(releases["queued-c"])

	for index, result := range <-done {
		if result.err != nil {
			t.Fatalf("result %d error = %v", index, result.err)
		}
	}
}

func TestPipelineSchedulerCountsActiveBootstrapProbe(t *testing.T) {
	active := schedulerWork(t, "probe", activeBootstrapProbeState(t, "probe"))
	queued := schedulerWork(t, "queued", pipeline.Reconstruct("queued", false, nil))
	started := make(chan string, 2)
	releaseProbe := make(chan struct{})
	scheduler := pipelineScheduler{
		maxActive: 1,
		reconcile: func(_ context.Context, pvc *corev1.PersistentVolumeClaim, _ pipeline.State) error {
			started <- pvc.Name
			if pvc.Name == "probe" {
				<-releaseProbe
			}
			return nil
		},
	}

	done := make(chan []pipelineWorkResult, 1)
	go func() { done <- scheduler.Run(context.Background(), []pipelineWork{active, queued}) }()
	assertNextName(t, started, "probe")
	assertNotStarted(t, started, "queued")
	close(releaseProbe)
	assertNextName(t, started, "queued")

	for index, result := range <-done {
		if result.err != nil {
			t.Fatalf("result %d error = %v", index, result.err)
		}
	}
}

func TestPipelineSchedulerPreservesCapacityAfterNonTerminalObservation(t *testing.T) {
	tests := []struct {
		name        string
		observation kube.JobObservation
		cause       error
	}{
		{
			name: "Pending timeout",
			observation: kube.JobObservation{
				State:          kube.JobObservationStillActive,
				PendingPodName: "active-pod",
				PendingFor:     6 * time.Minute,
			},
		},
		{
			name:        "inspection error",
			observation: kube.JobObservation{State: kube.JobObservationFailed},
			cause:       errors.New("transient API error"),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			active := schedulerWork(t, "active", activeBackupState(t, "active"))
			queued := schedulerWork(t, "queued", pipeline.Reconstruct("queued", false, nil))
			started := make(chan string, 2)
			scheduler := pipelineScheduler{
				maxActive: 1,
				reconcile: func(_ context.Context, pvc *corev1.PersistentVolumeClaim, _ pipeline.State) error {
					started <- pvc.Name
					if pvc.Name == "active" {
						return &runnerObservationIncompleteError{
							namespace: pvc.Namespace, jobName: "active-job", observation: test.observation, cause: test.cause,
						}
					}
					return nil
				},
			}

			results := scheduler.Run(context.Background(), []pipelineWork{active, queued})
			assertNextName(t, started, "active")
			assertNotStarted(t, started, "queued")
			if len(results) != 2 {
				t.Fatalf("results = %d, want 2", len(results))
			}
			var incomplete *runnerObservationIncompleteError
			if !errors.As(results[0].err, &incomplete) {
				t.Fatalf("active result error = %T %v, want runnerObservationIncompleteError", results[0].err, results[0].err)
			}
			if results[1].err == nil || !strings.Contains(results[1].err.Error(), "capacity remains reserved") {
				t.Fatalf("queued result error = %v, want capacity-reservation cancellation", results[1].err)
			}
		})
	}
}

func TestPipelineSchedulerReleasesCapacityAfterConfirmedTerminalFailure(t *testing.T) {
	active := schedulerWork(t, "active", activeBackupState(t, "active"))
	queued := schedulerWork(t, "queued", pipeline.Reconstruct("queued", false, nil))
	started := make(chan string, 2)
	scheduler := pipelineScheduler{
		maxActive: 1,
		reconcile: func(_ context.Context, pvc *corev1.PersistentVolumeClaim, _ pipeline.State) error {
			started <- pvc.Name
			if pvc.Name == "active" {
				return errors.New("durably finalized terminal failure")
			}
			return nil
		},
	}

	results := scheduler.Run(context.Background(), []pipelineWork{active, queued})
	assertNextName(t, started, "active")
	assertNextName(t, started, "queued")
	if results[0].err == nil || results[1].err != nil {
		t.Fatalf("results = %#v, want terminal failure followed by successful queued dispatch", results)
	}
}

func TestPipelineSchedulerReportsQueuedCancellation(t *testing.T) {
	active := schedulerWork(t, "active", activeBackupState(t, "active"))
	queuedA := schedulerWork(t, "queued-a", pipeline.Reconstruct("queued-a", false, nil))
	queuedB := schedulerWork(t, "queued-b", pipeline.Reconstruct("queued-b", false, nil))
	started := make(chan string, 1)
	scheduler := pipelineScheduler{
		maxActive: 1,
		reconcile: func(ctx context.Context, pvc *corev1.PersistentVolumeClaim, _ pipeline.State) error {
			started <- pvc.Name
			<-ctx.Done()
			return ctx.Err()
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan []pipelineWorkResult, 1)
	go func() { done <- scheduler.Run(ctx, []pipelineWork{active, queuedA, queuedB}) }()
	assertNextName(t, started, "active")
	cancel()

	results := <-done
	if len(results) != 3 {
		t.Fatalf("results = %d, want 3", len(results))
	}
	if !errors.Is(results[0].err, context.Canceled) {
		t.Fatalf("active result error = %v, want context.Canceled", results[0].err)
	}
	for _, result := range results[1:] {
		if !errors.Is(result.err, context.Canceled) || !strings.Contains(result.err.Error(), "canceled while queued") {
			t.Fatalf("queued result error = %v, want reported queued cancellation", result.err)
		}
	}
}

func TestPipelineSchedulerKeepsOrphanReservationForRun(t *testing.T) {
	queued := schedulerWork(t, "queued", pipeline.Reconstruct("queued", false, nil))
	started := make(chan string, 1)
	scheduler := pipelineScheduler{
		maxActive:      1,
		reservedActive: 1,
		reconcile: func(_ context.Context, pvc *corev1.PersistentVolumeClaim, _ pipeline.State) error {
			started <- pvc.Name
			return nil
		},
	}

	results := scheduler.Run(context.Background(), []pipelineWork{queued})
	assertNotStarted(t, started, "queued")
	if len(results) != 1 || results[0].err == nil || !strings.Contains(results[0].err.Error(), "capacity reservation") {
		t.Fatalf("results = %#v, want queued capacity-reservation error", results)
	}
}

func schedulerWork(t *testing.T, name string, state pipeline.State) pipelineWork {
	t.Helper()
	return pipelineWork{
		pvc:   corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "apps"}},
		state: state,
	}
}

func activeBackupState(t *testing.T, sourcePVC string) pipeline.State {
	t.Helper()
	state, err := pipeline.Ready(pipeline.Identity{SourcePVC: sourcePVC, PipelineID: "pipeline-" + sourcePVC, Operation: pipeline.OperationBackup})
	if err != nil {
		t.Fatal(err)
	}
	state, err = state.WithSnapshot("snapshot-" + sourcePVC)
	if err != nil {
		t.Fatal(err)
	}
	state, err = state.WithClone("clone-" + sourcePVC)
	if err != nil {
		t.Fatal(err)
	}
	state, err = state.WithBackupJob("job-" + sourcePVC)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func activeBootstrapProbeState(t *testing.T, sourcePVC string) pipeline.State {
	t.Helper()
	state, err := pipeline.Ready(pipeline.Identity{SourcePVC: sourcePVC, PipelineID: "pipeline-" + sourcePVC, Operation: pipeline.OperationBootstrapProbe})
	if err != nil {
		t.Fatal(err)
	}
	state, err = state.WithBootstrapProbeJob("probe-" + sourcePVC)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func assertStartedSet(t *testing.T, started <-chan string, expected ...string) []string {
	t.Helper()
	got := make([]string, 0, len(expected))
	remaining := make(map[string]bool, len(expected))
	for _, name := range expected {
		remaining[name] = true
	}
	for range expected {
		select {
		case name := <-started:
			got = append(got, name)
			if !remaining[name] {
				t.Fatalf("started %q, expected one of %v", name, expected)
			}
			delete(remaining, name)
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for starts; still waiting for %v", remaining)
		}
	}
	return got
}

func assertNextName(t *testing.T, names <-chan string, expected string) {
	t.Helper()
	select {
	case name := <-names:
		if name != expected {
			t.Fatalf("next name = %q, want %q", name, expected)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %q", expected)
	}
}

func assertNotStarted(t *testing.T, started <-chan string, unexpected string) {
	t.Helper()
	select {
	case name := <-started:
		t.Fatalf("%q started while %q should remain queued", name, unexpected)
	case <-time.After(50 * time.Millisecond):
	}
}
