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
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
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

func TestPreparePipelineWorkReattachesRepositoryHelperAndConsumesCapacity(t *testing.T) {
	t.Parallel()

	source, job, secret := newRepositoryHelperFixture(t)
	typed := fake.NewSimpleClientset(source, job, secret)
	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient()),
		config:     config.Config{RestoreOnly: true},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	inventory, err := orchestrator.inventoryActiveRunners(context.Background(), []string{source.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	work, reserved, problems, err := orchestrator.preparePipelineWork(context.Background(), nil, inventory)
	if err != nil {
		t.Fatal(err)
	}
	if reserved != 0 || len(problems) != 0 || len(work) != 1 {
		t.Fatalf("work=%d reserved=%d problems=%v, want one attached helper", len(work), reserved, problems)
	}
	if !work[0].state.ActiveRunner() || work[0].state.RepositoryStage() != pipeline.StageRepositoryInspect || activeRunnerJobName(work[0].state) != job.Name {
		t.Fatalf("attached helper state = phase %q stage %q job %q", work[0].state.Phase(), work[0].state.RepositoryStage(), activeRunnerJobName(work[0].state))
	}

	queued, err := pipeline.Ready(pipeline.Identity{SourcePVC: "queued", PipelineID: "queued-pipeline", Operation: pipeline.OperationBackup})
	if err != nil {
		t.Fatal(err)
	}
	queuedRan := false
	results := pipelineScheduler{maxActive: 1, reconcile: func(_ context.Context, _ *corev1.PersistentVolumeClaim, state pipeline.State) error {
		if state.RepositoryStage() != "" {
			return &runnerObservationIncompleteError{namespace: source.Namespace, jobName: job.Name, observation: kube.JobObservation{State: kube.JobObservationStillActive}}
		}
		queuedRan = true
		return nil
	}}.Run(context.Background(), []pipelineWork{
		work[0],
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "queued", Namespace: source.Namespace}}, state: queued},
	})
	if queuedRan || results[1].err == nil || !strings.Contains(results[1].err.Error(), "capacity remains reserved") {
		t.Fatalf("queuedRan=%t queuedErr=%v, helper should retain the only capacity slot", queuedRan, results[1].err)
	}
}

func TestActiveRunnerJobNameIncludesRestoreRepositoryStages(t *testing.T) {
	t.Parallel()

	for _, stage := range []pipeline.Stage{pipeline.StageRepositoryRestoreResolve, pipeline.StageRepositoryRestoreValidate} {
		stage := stage
		t.Run(string(stage), func(t *testing.T) {
			jobName := "active-" + string(stage)
			state := pipeline.Reconstruct("data", false, []pipeline.ObservedResource{{
				Kind: pipeline.ResourceJob, Name: jobName, SourcePVC: "data", PipelineID: repositoryHelperPipelineID,
				Operation: pipeline.OperationRestore, Stage: stage,
			}})
			if !state.ActiveRunner() || activeRunnerJobName(state) != jobName {
				t.Fatalf("active restore helper stage %q resolved job %q, want %q; phase=%q reasons=%v", stage, activeRunnerJobName(state), jobName, state.Phase(), state.Reasons())
			}
		})
	}
}

func TestRepositoryHelperObservationRejectsPodFromDifferentJobUID(t *testing.T) {
	t.Parallel()

	source, job, secret := newRepositoryHelperFixture(t)
	controller := true
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "repository-state-pod", Namespace: source.Namespace, UID: types.UID("pod-uid"),
		Labels:          map[string]string{"job-name": job.Name},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: types.UID("ffffffff-ffff-ffff-ffff-ffffffffffff"), Controller: &controller}},
	}}
	typed := fake.NewSimpleClientset(source, job, pod, secret)
	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient()),
		config:     config.Config{TestHooks: config.TestHooks{RunnerPendingTimeout: 10 * time.Millisecond}},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	state := pipeline.Reconstruct(source.Name, false, []pipeline.ObservedResource{{
		Kind: pipeline.ResourceJob, Name: job.Name, SourcePVC: source.Name,
		PipelineID: repositoryHelperPipelineID, Operation: pipeline.OperationBackup,
		Stage: pipeline.StageRepositoryInspect,
	}})
	err := orchestrator.reconcileRepositoryHelper(context.Background(), source, state)
	if err == nil || !strings.Contains(err.Error(), "expected Job") {
		t.Fatalf("reconcileRepositoryHelper error = %v, want exact Job UID ownership rejection", err)
	}
	for _, action := range typed.Actions() {
		if action.GetVerb() == "delete" {
			t.Fatalf("helper evidence was deleted after UID mismatch: %#v", action)
		}
	}
}

const repositoryHelperPipelineID = "20260802t120000.000000000z-0123456789abcdef"

func newRepositoryHelperFixture(t *testing.T) (*corev1.PersistentVolumeClaim, *batchv1.Job, *corev1.Secret) {
	t.Helper()
	source := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	request := repositorystate.Request{
		Version: repositorystate.RequestVersion, Operation: repositorystate.OperationInspect,
		RepositoryScope: repository.Scope("homelab-primary"), Namespace: source.Namespace, PVC: source.Name,
		Layout: repository.LayoutV2, PipelineID: repositoryHelperPipelineID,
	}
	identity := pipeline.Identity{SourcePVC: source.Name, PipelineID: repositoryHelperPipelineID, Operation: pipeline.OperationBackup}
	job, err := restic.BuildRepositoryStateJob(restic.RepositoryStateJob{RunnerJob: restic.RunnerJob{
		Name: "repository-state-job", Namespace: source.Namespace, Image: "example.test/runner:v1.2.3",
		Metadata: kube.MetadataBuilder{}.Build(identity, pipeline.StageRepositoryInspect, kube.Relationships{}), TargetPVC: source.Name,
	}, Request: request})
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID("01234567-89ab-cdef-0123-456789abcdef")
	secret, err := kube.BuildRunnerCredentialSecret(source.Namespace, "password")
	if err != nil {
		t.Fatal(err)
	}
	return source, job, secret
}

func TestPreparePipelineWorkReattachesActiveRunnerForDisabledPVC(t *testing.T) {
	t.Parallel()

	fixture := newBackupDiscoveryFixture(t)
	typed := fake.NewSimpleClientset(fixture.source, fixture.clone, fixture.backupJob, fixture.secret)
	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient(fixture.snapshot)),
		config:     config.Config{RestoreOnly: true},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	inventory, err := orchestrator.inventoryActiveRunners(context.Background(), []string{fixture.source.Namespace})
	if err != nil {
		t.Fatalf("inventoryActiveRunners returned error: %v", err)
	}
	work, reserved, problems, err := orchestrator.preparePipelineWork(context.Background(), nil, inventory)
	if err != nil {
		t.Fatalf("preparePipelineWork returned error: %v", err)
	}
	if len(problems) != 0 || reserved != 0 {
		t.Fatalf("preparePipelineWork problems=%v reserved=%d, want no problems or reservations", problems, reserved)
	}
	if len(work) != 1 || work[0].pvc.Name != fixture.source.Name || work[0].state.Phase() != pipeline.PhaseBackupJobActive {
		t.Fatalf("prepared work = %#v, want the disabled PVC's active backup", work)
	}
}

func TestPreparePipelineWorkReattachesTerminalRetentionForDisabledPVC(t *testing.T) {
	t.Parallel()

	source := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	request := repositorystate.Request{
		Version: repositorystate.RequestVersion, Operation: repositorystate.OperationRetention,
		RepositoryScope: repository.Scope("homelab-primary"), Namespace: source.Namespace, PVC: source.Name,
		Layout: repository.LayoutV2, PipelineID: repositoryHelperPipelineID,
		Retention: &repositorystate.RetentionInput{
			MaintenanceID: repository.MaintenanceID(repositoryHelperPipelineID), Attempt: 1,
			StartedAt: repository.Timestamp("2026-08-02T12:10:00Z"), RepositoryID: strings.Repeat("a", 64),
			HEADGeneration: 3, CommitID: repositoryHelperPipelineID, CommitSHA256: strings.Repeat("c", 64),
			SnapshotID: strings.Repeat("b", 64), Policy: repository.RetentionPolicy{KeepDaily: 7, KeepWeekly: 4},
		},
	}
	identity := pipeline.Identity{SourcePVC: source.Name, PipelineID: repositoryHelperPipelineID, Operation: pipeline.OperationBackup}
	job, err := restic.BuildRepositoryStateJob(restic.RepositoryStateJob{RunnerJob: restic.RunnerJob{
		Name: "retention-job", Namespace: source.Namespace, Image: "example.test/runner:v1.2.3",
		Metadata: kube.MetadataBuilder{}.Build(identity, pipeline.StageRetention, kube.Relationships{}), TargetPVC: source.Name,
	}, Request: request})
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID("01234567-89ab-cdef-0123-456789abcdef")
	job.Status.Succeeded = 1
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	secret, err := kube.BuildRunnerCredentialSecret(source.Namespace, "password")
	if err != nil {
		t.Fatal(err)
	}
	typed := fake.NewSimpleClientset(source, job, secret)
	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient()),
		config:     config.Config{RestoreOnly: true},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	inventory, err := orchestrator.inventoryActiveRunners(context.Background(), []string{source.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	work, reserved, problems, err := orchestrator.preparePipelineWork(context.Background(), nil, inventory)
	if err != nil {
		t.Fatal(err)
	}
	if reserved != 0 || len(problems) != 0 || len(work) != 1 {
		t.Fatalf("work=%d reserved=%d problems=%v, want one terminal retention reconciliation", len(work), reserved, problems)
	}
	if work[0].state.Phase() != pipeline.PhaseRetentionCompleted || work[0].state.Artifacts().RepositoryJob != job.Name {
		t.Fatalf("terminal retention state = phase %q job %q", work[0].state.Phase(), work[0].state.Artifacts().RepositoryJob)
	}
}

func TestPreparePipelineWorkCountsRestoreOnlyFilteredActiveBackupOnce(t *testing.T) {
	t.Parallel()

	fixture := newBackupDiscoveryFixture(t)
	fixture.source.Labels = map[string]string{backupEnabledLabel: "true"}
	fixture.source.Annotations = map[string]string{lastBackupAtAnnotation: "2026-07-26T12:00:00Z"}
	typed := fake.NewSimpleClientset(fixture.source, fixture.clone, fixture.backupJob, fixture.secret)
	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient(fixture.snapshot)),
		config:     config.Config{RestoreOnly: true},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	inventory, err := orchestrator.inventoryActiveRunners(context.Background(), []string{fixture.source.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	work, reserved, problems, err := orchestrator.preparePipelineWork(context.Background(), []corev1.PersistentVolumeClaim{*fixture.source}, inventory)
	if err != nil {
		t.Fatalf("preparePipelineWork returned error: %v", err)
	}
	if len(problems) != 0 || reserved != 0 || len(work) != 1 {
		t.Fatalf("work=%d reserved=%d problems=%v, want one attached runner counted once", len(work), reserved, problems)
	}
	if !work[0].state.ActiveRunner() || work[0].state.Artifacts().BackupJob != fixture.backupJob.Name {
		t.Fatalf("attached state phase=%q job=%q", work[0].state.Phase(), work[0].state.Artifacts().BackupJob)
	}
}

func TestRunWithNoEnabledPVCsReportsOrphanedActiveRunner(t *testing.T) {
	t.Parallel()

	fixture := newRestoreDiscoveryFixture(t)
	typed := fake.NewSimpleClientset(fixture.restoreJob, fixture.secret)
	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient()),
		config: config.Config{
			Namespace: "apps", DryRun: true, MaxConcurrentJobs: 1,
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	err := orchestrator.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "orphaned") || !strings.Contains(err.Error(), fixture.restoreJob.Name) {
		t.Fatalf("Run error = %v, want actionable orphaned active runner error", err)
	}
}

func TestRunStopsBeforePVCSelectionWhenActiveRunnerListFails(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data", Namespace: "apps", Labels: map[string]string{backupEnabledLabel: "true"},
	}}
	typed := fake.NewSimpleClientset(pvc)
	typed.PrependReactor("list", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected active Job list failure")
	})
	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient()),
		config:     config.Config{Namespace: "apps", DryRun: true},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	err := orchestrator.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "injected active Job list failure") {
		t.Fatalf("Run error = %v, want active runner discovery failure", err)
	}
	for _, action := range typed.Actions() {
		if action.GetVerb() == "list" && action.GetResource().Resource == "persistentvolumeclaims" {
			t.Fatalf("PVC selection ran after active runner inventory failed")
		}
	}
}

func TestRunDoesNotDispatchWhenActiveRunnerReconstructionListFails(t *testing.T) {
	t.Parallel()

	fixture := newBackupDiscoveryFixture(t)
	fixture.source.Labels = map[string]string{backupEnabledLabel: "true"}
	typed := fake.NewSimpleClientset(fixture.source, fixture.clone, fixture.backupJob, fixture.secret)
	dynamic := newSnapshotDynamicClient(fixture.snapshot)
	dynamic.PrependReactor("list", "volumesnapshots", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected reconstruction list failure")
	})
	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamic),
		config:     config.Config{Namespace: fixture.source.Namespace, DryRun: true, MaxConcurrentJobs: 1},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	err := orchestrator.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "injected reconstruction list failure") {
		t.Fatalf("Run error = %v, want reconstruction discovery failure", err)
	}
	for _, action := range typed.Actions() {
		if action.GetVerb() == "create" {
			t.Fatalf("created %s after active runner reconstruction failed", action.GetResource().Resource)
		}
	}
}

func TestRunnerPrerequisiteNamespacesIncludesOnlyWorkThatMayCreateRunner(t *testing.T) {
	t.Parallel()

	backupIdentity := pipeline.Identity{SourcePVC: "backup", PipelineID: "backup-pipeline", Operation: pipeline.OperationBackup}
	backupReady, err := pipeline.Ready(backupIdentity)
	if err != nil {
		t.Fatal(err)
	}
	backupCompleted := backupReady.SnapshotCreated("snapshot")
	backupCompleted = backupCompleted.CloneCreated("clone")
	backupCompleted = backupCompleted.BackupJobCreated("backup-job")
	backupActive := backupCompleted
	backupCompleted = backupCompleted.RunnerCompleted(true)

	verificationCompleted := backupCompleted.VerificationPVCCreated("verify-pvc", "snapshot-id")
	verificationCompleted = verificationCompleted.VerificationJobCreated("verify-job")
	verificationActive := verificationCompleted
	verificationCompleted = verificationCompleted.RunnerCompleted(true)

	restoreReady, _ := pipeline.Ready(pipeline.Identity{SourcePVC: "restore", PipelineID: "restore-pipeline", Operation: pipeline.OperationRestore})
	restoreCompleted := restoreReady.RestoreJobCreated("abc123", "restore-job")
	restoreCompleted = restoreCompleted.RunnerCompleted(true)

	probeReady, _ := pipeline.Ready(pipeline.Identity{SourcePVC: "probe", PipelineID: "probe-pipeline", Operation: pipeline.OperationBootstrapProbe})
	probeCompleted := probeReady.BootstrapProbeJobCreated("probe-job")
	probeCompleted = probeCompleted.RunnerCompleted(true)

	cleanupOnly := pipeline.ReconstructWithFinalization("cleanup", false, []pipeline.ObservedResource{{
		Kind: pipeline.ResourceSnapshot, Name: "snapshot", SourcePVC: "cleanup", PipelineID: "cleanup-pipeline",
		Operation: pipeline.OperationBackup, Stage: pipeline.StageSnapshot,
	}}, &pipeline.FinalizationRecord{
		PipelineID: "cleanup-pipeline", Operation: pipeline.OperationBackup, Status: pipeline.FinalizationSucceeded, ResticSnapshotID: "abc123",
	})

	work := []pipelineWork{
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "backup", Namespace: "needs-backup"}}, state: backupReady},
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "completed-backup", Namespace: "needs-completed-backup"}}, state: backupCompleted},
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "restore", Namespace: "needs-restore"}}, state: restoreReady},
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "probe", Namespace: "needs-probe-result"}}, state: probeCompleted},
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "active-backup", Namespace: "excluded-active"}}, state: backupActive},
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "active-verification", Namespace: "excluded-active"}}, state: verificationActive},
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "verification-completed", Namespace: "excluded-terminal"}}, state: verificationCompleted},
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "restore-completed", Namespace: "excluded-terminal"}}, state: restoreCompleted},
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "cleanup", Namespace: "excluded-cleanup"}}, state: cleanupOnly},
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "attention", Namespace: "excluded-attention"}}, state: pipeline.NeedsAttention("attention", "conflict")},
		{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "skipped", Namespace: "excluded-skipped"}}, state: pipeline.Skipped("skipped")},
	}

	got := runnerPrerequisiteNamespaces(work)
	want := []string{"needs-backup", "needs-completed-backup", "needs-probe-result", "needs-restore"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("runnerPrerequisiteNamespaces = %v, want %v", got, want)
	}
}
