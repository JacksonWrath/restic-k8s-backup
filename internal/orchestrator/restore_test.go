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
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const restoreTestSnapshotID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const restoreTestRequestID = "20260803t120000.000000000z-0123456789abcdef"
const restoreTestRetryID = "20260803t130000.000000000z-fedcba9876543210"

func testRestoreRequest(t *testing.T, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotID string) repositorystate.RestoreRequest {
	t.Helper()
	request := repositorystate.RestoreRequest{
		Version: repositorystate.RestoreRequestVersion, RequestID: identity.PipelineID, Operation: identity.Operation,
		SelectorKind: repositorystate.RestoreSelectorHEAD, RequestedSelector: "latest",
		RepositoryScope: "homelab-primary", Namespace: pvc.Namespace, PVC: pvc.Name,
		RepositoryID: strings.Repeat("b", 64), HEADGeneration: 1, CommitID: restoreTestRequestID,
		CommitSHA256: strings.Repeat("c", 64), HEADSnapshotID: snapshotID, SnapshotID: snapshotID,
	}
	if identity.Operation == pipeline.OperationRestore {
		request.RequestedSelector = "latest"
	}
	if _, err := repositorystate.MarshalRestoreRequest(request); err != nil {
		t.Fatal(err)
	}
	return request
}

func testCanonicalRestoreRequest(t *testing.T, request repositorystate.RestoreRequest) string {
	t.Helper()
	canonical, err := repositorystate.MarshalRestoreRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	return string(canonical)
}

func TestRestoreFinalizationDoesNotStampBackupSuccess(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{SourcePVC: pvc.Name, PipelineID: restoreTestRequestID, Operation: pipeline.OperationBootstrapRestore}
	durable := testRestoreRequest(t, pvc, identity, restoreTestSnapshotID)
	pvc.Annotations = map[string]string{
		restoreRequestAnnotation: testCanonicalRestoreRequest(t, durable), restoreRequestIDAnnotation: identity.PipelineID,
	}
	client := fake.NewSimpleClientset(pvc)
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config:     config.Config{RepositoryScope: "homelab-primary"},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	state, err := pipeline.Ready(identity)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.persistValidatedRestoreAttempt(context.Background(), pvc, state, durable); err != nil {
		t.Fatalf("persistValidatedRestoreAttempt returned error: %v", err)
	}

	updated, err := client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Annotations[lastRestoreSnapshotAnnotation] != durable.SnapshotID || updated.Annotations[lastRestoreStatusAnnotation] != attemptSucceeded {
		t.Fatalf("restore result was not recorded separately: %#v", updated.Annotations)
	}
	for _, key := range []string{lastBackupAtAnnotation, lastBackupStatusAnnotation, lastBackupSnapshotAnnotation} {
		if _, found := updated.Annotations[key]; found {
			t.Fatalf("restore finalization stamped backup annotation %s: %#v", key, updated.Annotations)
		}
	}
}

func TestPendingRestoreRequestMustMatchTargetSourceAndRequestID(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name   string
		mutate func(*repositorystate.RestoreRequest, map[string]string)
		want   string
	}{
		{name: "source", mutate: func(request *repositorystate.RestoreRequest, _ map[string]string) { request.PVC = "other" }, want: "does not match target PVC"},
		{name: "request ID annotation", mutate: func(_ *repositorystate.RestoreRequest, annotations map[string]string) {
			annotations[restoreRequestIDAnnotation] = restoreTestRetryID
		}, want: restoreRequestIDAnnotation},
	} {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
			identity := pipeline.Identity{SourcePVC: pvc.Name, PipelineID: restoreTestRequestID, Operation: pipeline.OperationRestore}
			request := testRestoreRequest(t, pvc, identity, restoreTestSnapshotID)
			annotations := map[string]string{restoreRequestIDAnnotation: identity.PipelineID, restoreTriggerAnnotation: request.RequestedSelector}
			test.mutate(&request, annotations)
			annotations[restoreRequestAnnotation] = testCanonicalRestoreRequest(t, request)
			pvc.Annotations = annotations
			client := fake.NewSimpleClientset(pvc)
			o := &Orchestrator{kubeClient: kube.NewClient(client, nil), config: config.Config{RepositoryScope: "homelab-primary"}, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			err := o.reconcilePVC(context.Background(), pvc, pipeline.Reconstruct(pvc.Name, false, nil))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("reconcilePVC error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestFailedRestoreCannotReplayWithoutFreshRequestID(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{SourcePVC: pvc.Name, PipelineID: restoreTestRequestID, Operation: pipeline.OperationRestore}
	request := testRestoreRequest(t, pvc, identity, restoreTestSnapshotID)
	pvc.Annotations = map[string]string{
		restoreRequestAnnotation: testCanonicalRestoreRequest(t, request), restoreRequestIDAnnotation: identity.PipelineID,
		restoreTriggerAnnotation: request.RequestedSelector,
	}
	client := fake.NewSimpleClientset(pvc)
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil), config: config.Config{RepositoryScope: "homelab-primary"},
		logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		identitySource: pipeline.IdentitySource{Now: func() time.Time { return time.Date(2026, 8, 3, 12, 30, 0, 0, time.UTC) }},
	}
	state, err := pipeline.Ready(identity)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.persistRestoreFailure(context.Background(), pvc, state, restic.RunnerResult{}, "partial restore"); err != nil {
		t.Fatal(err)
	}
	updated, err := client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	err = o.reconcilePVC(context.Background(), updated, pipeline.Reconstruct(pvc.Name, false, nil))
	if err == nil || !strings.Contains(err.Error(), "cannot replay automatically") || !strings.Contains(err.Error(), restoreRequestIDAnnotation) {
		t.Fatalf("reconcilePVC error = %v, want fresh-request replay rejection", err)
	}
	jobs, err := client.BatchV1().Jobs(pvc.Namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 0 {
		t.Fatalf("automatic replay created Jobs: %#v", jobs.Items)
	}
}

func TestSuccessfulRestoreCleanupFailureReturnsErrorAndRestartsCleanupOnly(t *testing.T) {
	t.Parallel()

	o, typed, pvc, state := completedRestoreReconcileFixture(t, true)
	durable, err := repositorystate.ParseRestoreRequest([]byte(pvc.Annotations[restoreRequestAnnotation]))
	if err != nil {
		t.Fatal(err)
	}
	if err := o.persistValidatedRestoreAttempt(context.Background(), pvc, state, durable); err != nil {
		t.Fatal(err)
	}
	typed.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected Pod cleanup failure")
	})

	updated, err := typed.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	detected, err := o.detectPipelineState(context.Background(), updated)
	if err != nil {
		t.Fatal(err)
	}
	if detected.Phase() != pipeline.PhaseCleanupOnly {
		t.Fatalf("restart phase = %q, want cleanup-only; reasons=%v", detected.Phase(), detected.Reasons())
	}
	if err := o.reconcilePVC(context.Background(), updated, detected); err == nil || !strings.Contains(err.Error(), "injected Pod cleanup failure") {
		t.Fatalf("cleanup-only reconciliation error = %v, want injected cleanup failure", err)
	}
}

func TestSuccessfulRestoreDeletesControlledPodBeforeJob(t *testing.T) {
	t.Parallel()

	o, typed, pvc, state := completedRestoreReconcileFixture(t, true)
	durable, err := repositorystate.ParseRestoreRequest([]byte(pvc.Annotations[restoreRequestAnnotation]))
	if err != nil {
		t.Fatal(err)
	}
	if err := o.persistValidatedRestoreAttempt(context.Background(), pvc, state, durable); err != nil {
		t.Fatal(err)
	}
	updated, err := typed.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	detected, err := o.detectPipelineState(context.Background(), updated)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.reconcilePVC(context.Background(), updated, detected); err != nil {
		t.Fatalf("cleanup-only restore reconciliation: %v", err)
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

func TestFailedRestoreIsProjectedAndPreservedAcrossRestart(t *testing.T) {
	t.Parallel()

	o, typed, pvc, state := completedRestoreReconcileFixture(t, false)
	err := o.reconcileRestore(context.Background(), pvc, state, restoreRequest{})
	if err == nil || !strings.Contains(err.Error(), "preserving possibly partial restore evidence") {
		t.Fatalf("reconcileRestore error = %v, want preserved partial-restore evidence", err)
	}
	updated, err := typed.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Annotations[lastRestoreStatusAnnotation] != attemptFailed ||
		updated.Annotations[lastAttemptAtAnnotation] != updated.Annotations[lastRestoreTimestampAnnotation] ||
		updated.Annotations[lastRestoreErrorAnnotation] == "" {
		t.Fatalf("failed restore projection is incomplete: %#v", updated.Annotations)
	}
	detected, err := o.detectPipelineState(context.Background(), updated)
	if err != nil {
		t.Fatal(err)
	}
	if detected.Phase() != pipeline.PhaseCleanupOnly || !detected.PreserveEvidence() {
		t.Fatalf("failed restore restart = phase %q preserve=%t reasons=%v", detected.Phase(), detected.PreserveEvidence(), detected.Reasons())
	}
	actionStart := len(typed.Actions())
	if err := o.reconcilePVC(context.Background(), updated, detected); err == nil || !strings.Contains(err.Error(), "evidence is preserved") {
		t.Fatalf("failed restore restart error = %v, want preserved evidence", err)
	}
	for _, action := range typed.Actions()[actionStart:] {
		if action.GetVerb() == "delete" {
			t.Fatalf("failed restore restart deleted %s", action.GetResource().Resource)
		}
	}
}

func completedRestoreReconcileFixture(t *testing.T, succeeded bool) (*Orchestrator, *fake.Clientset, *corev1.PersistentVolumeClaim, pipeline.State) {
	t.Helper()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{SourcePVC: pvc.Name, PipelineID: restoreTestRequestID, Operation: pipeline.OperationRestore}
	durable := testRestoreRequest(t, pvc, identity, restoreTestSnapshotID)
	pvc.Annotations = map[string]string{
		restoreRequestAnnotation: testCanonicalRestoreRequest(t, durable), restoreRequestIDAnnotation: identity.PipelineID,
		restoreTriggerAnnotation: durable.RequestedSelector,
	}
	job := buildDiscoveryRunner(t, identity, pipeline.StageRestore, kube.Relationships{SnapshotName: restoreTestSnapshotID, RepositoryScope: "homelab-primary"}, restoreTestSnapshotID)
	exitCode := int32(restic.ExitCodeFailure)
	message := ""
	if succeeded {
		job.Status.Succeeded = 1
		exitCode = int32(restic.ExitCodeSuccess)
		message = `{"version":1,"stage":"restore","outcome":"succeeded","snapshotId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`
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
		config:     config.Config{RepositoryScope: "homelab-primary"},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		identitySource: pipeline.IdentitySource{
			Now: func() time.Time { return time.Date(2026, time.August, 1, 12, 0, 0, 0, time.UTC) },
		},
	}
	state, err := pipeline.Ready(identity)
	if err != nil {
		t.Fatal(err)
	}
	state = state.RestoreJobCreated(restoreTestSnapshotID, job.Name)
	state = state.RunnerCompleted(succeeded)
	return o, typed, pvc, state
}

func TestRunRestoreJobRejectsInvalidSelector(t *testing.T) {
	t.Parallel()

	o := &Orchestrator{}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	durable := repositorystate.RestoreRequest{SnapshotID: `latest"; touch /tmp/injected`}
	if err := o.runRestoreJob(context.Background(), pvc, pipeline.Identity{}, durable, "restore-data"); err == nil || !strings.Contains(err.Error(), "resolved restore snapshot ID") {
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
			ResticImage: "example.test/runner:v1.2.3", RepositoryScope: "homelab-primary",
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
			ResticImage: "example.test/runner:v1.2.3", RepositoryScope: "homelab-primary",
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
	if job.Labels[stageLabel] != string(pipeline.StageRepositoryRestoreResolve) || job.Labels[kube.LabelOperation] != string(pipeline.OperationRestore) {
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
				config:     config.Config{RestoreOnly: true, ResticImage: "example.test/runner:v1.2.3", RepositoryScope: "homelab-primary"},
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
				if len(jobs.Items) != 1 || jobs.Items[0].Labels[stageLabel] != string(pipeline.StageRepositoryRestoreResolve) {
					t.Fatalf("jobs after eligible probe = %#v, want one exact restore-resolution Job", jobs.Items)
				}
			} else if len(jobs.Items) != 0 {
				t.Fatalf("jobs after terminal probe = %#v, want no restore Job", jobs.Items)
			}
		})
	}
}

func TestRunRestoreJobPassesValidatedSelectorThroughEnvironment(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{PipelineID: restoreTestRequestID, SourcePVC: pvc.Name, Operation: pipeline.OperationRestore}
	durable := testRestoreRequest(t, pvc, identity, restoreTestSnapshotID)
	pvc.Annotations = map[string]string{
		restoreRequestAnnotation: testCanonicalRestoreRequest(t, durable), restoreRequestIDAnnotation: identity.PipelineID,
		restoreTriggerAnnotation: durable.RequestedSelector,
	}
	client := fake.NewSimpleClientset(pvc)
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config: config.Config{
			ResticImage: "restic:test", RepositoryScope: "homelab-primary",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if err := o.runRestoreJob(context.Background(), pvc, identity, durable, "restore-data"); err != nil {
		t.Fatalf("runRestoreJob returned error: %v", err)
	}

	job, err := client.BatchV1().Jobs(pvc.Namespace).Get(context.Background(), "restore-data", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get restore Job: %v", err)
	}
	container := job.Spec.Template.Spec.Containers[0]
	if strings.Contains(container.Args[0], restoreTestSnapshotID) {
		t.Fatalf("restore selector was interpolated into shell source:\n%s", container.Args[0])
	}
	for _, env := range container.Env {
		if env.Name == "RESTIC_SNAPSHOT_ID" && env.Value == restoreTestSnapshotID {
			return
		}
	}
	t.Fatalf("RESTIC_SNAPSHOT_ID=%s not found in restore Job environment: %#v", restoreTestSnapshotID, container.Env)
}
