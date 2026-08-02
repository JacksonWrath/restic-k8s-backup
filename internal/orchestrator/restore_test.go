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
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestRestoreFinalizationDoesNotStampBackupSuccess(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	client := fake.NewSimpleClientset(pvc)
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	state, err := pipeline.Ready(pipeline.Identity{
		SourcePVC: pvc.Name, PipelineID: "restore-pipeline", Operation: pipeline.OperationBootstrapRestore,
	})
	if err != nil {
		t.Fatal(err)
	}
	result := restic.RunnerResult{SnapshotID: "restic-snapshot-id", Outcome: pipeline.OutcomeSucceeded}
	if err := o.persistRestoreAttempt(context.Background(), pvc, state, result, true); err != nil {
		t.Fatalf("persistRestoreAttempt returned error: %v", err)
	}

	updated, err := client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Annotations[lastRestoreSnapshotAnnotation] != result.SnapshotID || updated.Annotations[lastRestoreStatusAnnotation] != attemptSucceeded {
		t.Fatalf("restore result was not recorded separately: %#v", updated.Annotations)
	}
	for _, key := range []string{lastBackupAtAnnotation, lastBackupStatusAnnotation, lastBackupSnapshotAnnotation} {
		if _, found := updated.Annotations[key]; found {
			t.Fatalf("restore finalization stamped backup annotation %s: %#v", key, updated.Annotations)
		}
	}
}

func TestSuccessfulRestoreCleanupFailureReturnsErrorAndRestartsCleanupOnly(t *testing.T) {
	t.Parallel()

	o, typed, pvc, state := completedRestoreReconcileFixture(t, true)
	typed.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected Pod cleanup failure")
	})

	err := o.reconcileRestore(context.Background(), pvc, state, restoreRequest{})
	if err == nil || !strings.Contains(err.Error(), "clean up completed restore Job") || !strings.Contains(err.Error(), "injected Pod cleanup failure") {
		t.Fatalf("reconcileRestore error = %v, want surfaced cleanup failure", err)
	}
	updated, err := typed.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Annotations[lastRestoreStatusAnnotation] != attemptSucceeded || updated.Annotations[lastRestoreSnapshotAnnotation] != "abc123" {
		t.Fatalf("restore success was not durable before cleanup: %#v", updated.Annotations)
	}

	detected, err := o.detectPipelineState(context.Background(), updated)
	if err != nil {
		t.Fatalf("detectPipelineState after cleanup failure returned error: %v", err)
	}
	if detected.Phase() != pipeline.PhaseCleanupOnly {
		t.Fatalf("restart phase = %q, want cleanup-only; reasons: %v", detected.Phase(), detected.Reasons())
	}
	actionStart := len(typed.Actions())
	if err := o.reconcilePVC(context.Background(), updated, detected); err == nil || !strings.Contains(err.Error(), "resume cleanup") {
		t.Fatalf("cleanup-only reconciliation error = %v, want repeated cleanup failure", err)
	}
	for _, action := range typed.Actions()[actionStart:] {
		if action.GetVerb() == "create" {
			t.Fatalf("cleanup-only restart created %s", action.GetResource().Resource)
		}
	}
}

func TestSuccessfulRestoreDeletesControlledPodBeforeJob(t *testing.T) {
	t.Parallel()

	o, typed, pvc, state := completedRestoreReconcileFixture(t, true)
	if err := o.reconcileRestore(context.Background(), pvc, state, restoreRequest{}); err != nil {
		t.Fatalf("reconcileRestore returned error: %v", err)
	}
	var deleted []string
	for _, action := range typed.Actions() {
		if action.GetVerb() == "delete" {
			deleted = append(deleted, action.GetResource().Resource)
		}
	}
	if len(deleted) != 2 || deleted[0] != "pods" || deleted[1] != "jobs" {
		t.Fatalf("restore deletion order = %v, want [pods jobs]", deleted)
	}
}

func TestFailedRestoreAndCleanupFailureReturnsBothErrors(t *testing.T) {
	t.Parallel()

	o, typed, pvc, state := completedRestoreReconcileFixture(t, false)
	typed.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected Pod cleanup failure")
	})

	err := o.reconcileRestore(context.Background(), pvc, state, restoreRequest{})
	if err == nil || !strings.Contains(err.Error(), "restore job "+state.Artifacts().RestoreJob+" failed") || !strings.Contains(err.Error(), "clean up failed restore Job") || !strings.Contains(err.Error(), "injected Pod cleanup failure") {
		t.Fatalf("reconcileRestore error = %v, want restore and cleanup failures", err)
	}
	updated, getErr := typed.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
	if getErr != nil {
		t.Fatal(getErr)
	}
	if updated.Annotations[lastRestoreStatusAnnotation] != attemptFailed {
		t.Fatalf("restore failure was not durable before cleanup: %#v", updated.Annotations)
	}
}

func completedRestoreReconcileFixture(t *testing.T, succeeded bool) (*Orchestrator, *fake.Clientset, *corev1.PersistentVolumeClaim, pipeline.State) {
	t.Helper()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{SourcePVC: pvc.Name, PipelineID: "restore-pipeline", Operation: pipeline.OperationRestore}
	job := buildDiscoveryRunner(t, identity, pipeline.StageRestore, kube.Relationships{SnapshotName: "abc123"}, "abc123")
	exitCode := int32(restic.ExitCodeFailure)
	message := ""
	if succeeded {
		job.Status.Succeeded = 1
		exitCode = int32(restic.ExitCodeSuccess)
		message = `{"version":1,"stage":"restore","outcome":"succeeded","snapshotId":"abc123"}`
	} else {
		job.Status.Failed = 1
	}
	pod := terminatedRunnerPod("restore-pod", pvc.Namespace, job.Name, "restic", exitCode, message)
	secret, err := kube.BuildRunnerCredentialSecret(pvc.Namespace, "password")
	if err != nil {
		t.Fatal(err)
	}
	typed := fake.NewSimpleClientset(pvc, job, pod, secret)
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient()),
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		identitySource: pipeline.IdentitySource{
			Now: func() time.Time { return time.Date(2026, time.August, 1, 12, 0, 0, 0, time.UTC) },
		},
	}
	state, err := pipeline.Ready(identity)
	if err != nil {
		t.Fatal(err)
	}
	state = state.RestoreJobCreated("abc123", job.Name)
	state = state.RunnerCompleted(succeeded)
	return o, typed, pvc, state
}

func TestRunRestoreJobRejectsInvalidSelector(t *testing.T) {
	t.Parallel()

	o := &Orchestrator{}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	if err := o.runRestoreJob(context.Background(), pvc, pipeline.Identity{}, `latest"; touch /tmp/injected`, "restore-data"); err == nil || !strings.Contains(err.Error(), "invalid "+restoreTriggerAnnotation) {
		t.Fatalf("runRestoreJob error = %v, want invalid restore selector", err)
	}
}

func TestRestoreOnlyStartsBootstrapProbeBeforeRestore(t *testing.T) {
	t.Parallel()

	client := newUIDAssigningClient()
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config: config.Config{
			RestoreOnly: true,
			ResticImage: "restic:test",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	state := pipeline.Reconstruct(pvc.Name, false, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := o.reconcilePVC(ctx, pvc, state); !errors.Is(err, context.Canceled) {
		t.Fatalf("reconcilePVC error = %v, want canceled after runner creation", err)
	}

	jobs, err := client.BatchV1().Jobs(pvc.Namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 1 {
		t.Fatalf("created Jobs = %d, want one restore Job", len(jobs.Items))
	}
	job := jobs.Items[0]
	if job.Labels[stageLabel] != string(pipeline.StageBootstrapProbe) || job.Labels[kube.LabelOperation] != string(pipeline.OperationBootstrapProbe) {
		t.Fatalf("restore-only created stage=%q operation=%q", job.Labels[stageLabel], job.Labels[kube.LabelOperation])
	}
	container := job.Spec.Template.Spec.Containers[0]
	if container.Name != "restic-probe" || strings.Contains(container.Args[0], "restic backup") || strings.Contains(container.Args[0], "restic -r \"$RESTIC_REPOSITORY\" init") {
		t.Fatalf("restore-only probe can mutate repository contents: %#v", container)
	}
	for _, mount := range container.VolumeMounts {
		if mount.Name == "target-data" && mount.MountPath == "/data" && mount.ReadOnly {
			return
		}
	}
	t.Fatalf("restore-only probe does not mount the source PVC read-only: %#v", container.VolumeMounts)
}

func TestExplicitRestoreTriggerBypassesBootstrapProbe(t *testing.T) {
	t.Parallel()

	client := newUIDAssigningClient()
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config: config.Config{
			RestoreOnly: true,
			ResticImage: "restic:test",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data", Namespace: "apps", Annotations: map[string]string{restoreTriggerAnnotation: "abc123"},
	}}
	state := pipeline.Reconstruct(pvc.Name, false, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := o.reconcilePVC(ctx, pvc, state); !errors.Is(err, context.Canceled) {
		t.Fatalf("reconcilePVC error = %v, want canceled after runner creation", err)
	}

	jobs, err := client.BatchV1().Jobs(pvc.Namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 1 {
		t.Fatalf("created Jobs = %d, want one restore Job", len(jobs.Items))
	}
	job := jobs.Items[0]
	if job.Labels[stageLabel] != string(pipeline.StageRestore) || job.Labels[kube.LabelOperation] != string(pipeline.OperationRestore) {
		t.Fatalf("explicit trigger created stage=%q operation=%q", job.Labels[stageLabel], job.Labels[kube.LabelOperation])
	}
}

func TestCompletedBootstrapProbeOutcomes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		exitCode       int32
		message        string
		jobSucceeded   bool
		wantStatus     string
		wantError      string
		wantRestoreJob bool
	}{
		{
			name: "repository missing is a no-op", exitCode: 0, jobSucceeded: true,
			message:    `{"version":1,"stage":"bootstrap-probe","outcome":"no-op","probeStatus":"repository-missing"}`,
			wantStatus: attemptRepositoryMissing,
		},
		{
			name: "empty PVC is eligible", exitCode: 0, jobSucceeded: true,
			message:        `{"version":1,"stage":"bootstrap-probe","outcome":"succeeded","probeStatus":"eligible"}`,
			wantStatus:     attemptBootstrapRequired,
			wantError:      context.Canceled.Error(),
			wantRestoreJob: true,
		},
		{
			name: "non-empty PVC is rejected", exitCode: int32(restic.ExitCodeRepositoryExistsNotEmpty), jobSucceeded: false,
			message:    `{"version":1,"stage":"bootstrap-probe","outcome":"needs-attention","probeStatus":"safety-lock-rejected"}`,
			wantStatus: attemptSafetyLockRejected,
			wantError:  "safety lock",
		},
		{
			name: "probe failure does not restore", exitCode: int32(restic.ExitCodeFailure), jobSucceeded: false,
			message:    `{"version":1,"stage":"bootstrap-probe","outcome":"failed","probeStatus":"failed","detail":"repository config could not be read"}`,
			wantStatus: attemptFailed,
			wantError:  "bootstrap eligibility probe",
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
			identity := pipeline.Identity{SourcePVC: pvc.Name, PipelineID: "probe-pipeline", Operation: pipeline.OperationBootstrapProbe}
			metadata := kube.MetadataBuilder{}.Build(identity, pipeline.StageBootstrapProbe, kube.Relationships{RestorePVCName: pvc.Name})
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: "probe-job", Namespace: pvc.Namespace, UID: types.UID("probe-job-uid"), Labels: metadata.Labels, Annotations: metadata.Annotations},
			}
			if test.jobSucceeded {
				job.Status.Succeeded = 1
			} else {
				job.Status.Failed = 1
			}
			pod := terminatedRunnerPod("probe-pod", pvc.Namespace, job.Name, "restic-probe", test.exitCode, test.message)
			client := newUIDAssigningClient(pvc, job, pod)
			o := &Orchestrator{
				kubeClient: kube.NewClient(client, nil),
				config:     config.Config{RestoreOnly: true, ResticImage: "restic:test"},
				logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			state, err := pipeline.Ready(identity)
			if err != nil {
				t.Fatal(err)
			}
			state = state.BootstrapProbeJobCreated(job.Name)
			state = state.RunnerCompleted(test.jobSucceeded)

			ctx := context.Background()
			if test.wantRestoreJob {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			err = o.reconcilePVC(ctx, pvc, state)
			if test.wantError == "" && err != nil {
				t.Fatalf("reconcilePVC returned error: %v", err)
			}
			if test.wantError != "" && (err == nil || !strings.Contains(err.Error(), test.wantError)) {
				t.Fatalf("reconcilePVC error = %v, want substring %q", err, test.wantError)
			}

			updated, err := client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if updated.Annotations[lastAttemptStatusAnnotation] != test.wantStatus || updated.Annotations[lastAttemptOperationAnnotation] != string(pipeline.OperationBootstrapProbe) {
				t.Fatalf("durable probe result = %#v, want status %q and operation %q", updated.Annotations, test.wantStatus, pipeline.OperationBootstrapProbe)
			}
			for _, key := range []string{lastBackupAtAnnotation, lastBackupStatusAnnotation, lastBackupSnapshotAnnotation} {
				if _, found := updated.Annotations[key]; found {
					t.Fatalf("probe stamped backup annotation %s: %#v", key, updated.Annotations)
				}
			}

			jobs, err := client.BatchV1().Jobs(pvc.Namespace).List(context.Background(), metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if test.wantRestoreJob {
				if len(jobs.Items) != 1 || jobs.Items[0].Labels[stageLabel] != string(pipeline.StageRestore) {
					t.Fatalf("jobs after eligible probe = %#v, want one restore Job", jobs.Items)
				}
			} else if len(jobs.Items) != 0 {
				t.Fatalf("jobs after terminal probe = %#v, want no restore Job", jobs.Items)
			}
		})
	}
}

func TestRunRestoreJobPassesValidatedSelectorThroughEnvironment(t *testing.T) {
	t.Parallel()

	client := fake.NewSimpleClientset()
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config: config.Config{
			ResticImage: "restic:test",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{PipelineID: "pipeline-1", SourcePVC: pvc.Name, Operation: pipeline.OperationRestore}
	if err := o.runRestoreJob(context.Background(), pvc, identity, "abc123", "restore-data"); err != nil {
		t.Fatalf("runRestoreJob returned error: %v", err)
	}

	job, err := client.BatchV1().Jobs(pvc.Namespace).Get(context.Background(), "restore-data", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get restore Job: %v", err)
	}
	container := job.Spec.Template.Spec.Containers[0]
	if strings.Contains(container.Args[0], "abc123") {
		t.Fatalf("restore selector was interpolated into shell source:\n%s", container.Args[0])
	}
	for _, env := range container.Env {
		if env.Name == "RESTIC_SNAPSHOT_ID" && env.Value == "abc123" {
			return
		}
	}
	t.Fatalf("RESTIC_SNAPSHOT_ID=abc123 not found in restore Job environment: %#v", container.Env)
}
