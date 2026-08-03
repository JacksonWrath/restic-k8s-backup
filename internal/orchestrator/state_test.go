package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestDetectPipelineStateValidatesSnapshotCloneAndBackupJobSpecs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		mutate     func(*backupDiscoveryFixture)
		wantPhase  pipeline.Phase
		wantReason string
	}{
		{
			name: "compatible active pipeline is resumable", wantPhase: pipeline.PhaseBackupJobActive,
		},
		{
			name: "compatible completed pipeline is resumable", wantPhase: pipeline.PhaseBackupJobCompleted,
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.backupJob.Status.Succeeded = 1
			},
		},
		{
			name: "snapshot source PVC disagrees with metadata", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "VolumeSnapshot source PVC",
			mutate: func(fixture *backupDiscoveryFixture) {
				_ = unstructured.SetNestedField(fixture.snapshot.Object, "other-data", "spec", "source", "persistentVolumeClaimName")
			},
		},
		{
			name: "clone dataSource names another snapshot", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "dataSource name",
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.clone.Spec.DataSource.Name = "other-snapshot"
			},
		},
		{
			name: "backup Job mounts live source", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "uses claim \"data\"",
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.backupJob.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ClaimName = fixture.source.Name
			},
		},
		{
			name: "backup Job script changes", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "script does not match",
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.backupJob.Spec.Template.Spec.Containers[0].Args[0] += "\ntrue"
			},
		},
		{
			name: "backup Job container changes", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "runner container",
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.backupJob.Spec.Template.Spec.Containers[0].Name = "other"
			},
		},
		{
			name: "backup Job target PVC environment changes", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "TARGET_PVC",
			mutate: func(fixture *backupDiscoveryFixture) {
				setLiteralEnvironment(fixture.backupJob, "TARGET_PVC", "other-data")
			},
		},
		{
			name: "backup Job repository changes", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "RESTIC_REPOSITORY",
			mutate: func(fixture *backupDiscoveryFixture) {
				setLiteralEnvironment(fixture.backupJob, "RESTIC_REPOSITORY", "/mnt/restic-nfs/apps-other-data")
			},
		},
		{
			name: "backup Job embeds password instead of SecretKeyRef", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "RESTIC_PASSWORD must use SecretKeyRef",
			mutate: func(fixture *backupDiscoveryFixture) {
				setLiteralEnvironment(fixture.backupJob, "RESTIC_PASSWORD", "embedded-password")
			},
		},
		{
			name: "backup Job mount path changes", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "uses path",
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.backupJob.Spec.Template.Spec.Containers[0].VolumeMounts[0].MountPath = "/other"
			},
		},
		{
			name: "backup Job volume becomes writable", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "PVC volume \"clone-data\" readOnly=false",
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.backupJob.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ReadOnly = false
			},
		},
		{
			name: "backup Job mount becomes writable", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "volume mount \"clone-data\" readOnly=false",
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.backupJob.Spec.Template.Spec.Containers[0].VolumeMounts[0].ReadOnly = false
			},
		},
		{
			name: "image and retention defaults may change", wantPhase: pipeline.PhaseBackupJobActive,
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.backupJob.Spec.Template.Spec.Containers[0].Image = "restic:new-default"
				setLiteralEnvironment(fixture.backupJob, "KEEP_DAILY", "30")
				setLiteralEnvironment(fixture.backupJob, "KEEP_WEEKLY", "12")
			},
		},
		{
			name: "runner credential Secret is not owned", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "credential Secret",
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.secret.Labels = nil
			},
		},
		{
			name: "Pod template stage disagrees with Job metadata", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "Pod template label",
			mutate: func(fixture *backupDiscoveryFixture) {
				fixture.backupJob.Spec.Template.Labels = copyStringMap(fixture.backupJob.Spec.Template.Labels)
				fixture.backupJob.Spec.Template.Labels[kube.LabelStage] = string(pipeline.StageRestore)
			},
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			fixture := newBackupDiscoveryFixture(t)
			if test.mutate != nil {
				test.mutate(fixture)
			}
			state := detectFixtureState(t, fixture.source, []runtime.Object{fixture.source, fixture.clone, fixture.backupJob, fixture.secret}, fixture.snapshot)
			assertDetectedState(t, state, test.wantPhase, test.wantReason)
		})
	}
}

func TestDetectPipelineStateValidatesVerificationContract(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		mutate     func(*verificationDiscoveryFixture)
		wantPhase  pipeline.Phase
		wantReason string
	}{
		{
			name: "compatible active verification is resumable", wantPhase: pipeline.PhaseVerificationJobActive,
		},
		{
			name: "verification receives another Restic snapshot", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "RESTIC_SNAPSHOT_ID",
			mutate: func(fixture *verificationDiscoveryFixture) {
				setLiteralEnvironment(fixture.verificationJob, "RESTIC_SNAPSHOT_ID", "other-restic-snapshot")
			},
		},
		{
			name: "verification mounts another target PVC", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "uses claim \"other-verify-pvc\"",
			mutate: func(fixture *verificationDiscoveryFixture) {
				fixture.verificationJob.Spec.Template.Spec.Volumes[1].PersistentVolumeClaim.ClaimName = "other-verify-pvc"
			},
		},
		{
			name: "verification target has unexpected snapshot source", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "unexpected dataSource",
			mutate: func(fixture *verificationDiscoveryFixture) {
				group := "snapshot.storage.k8s.io"
				fixture.verificationPVC.Spec.DataSource = &corev1.TypedLocalObjectReference{APIGroup: &group, Kind: "VolumeSnapshot", Name: fixture.snapshot.GetName()}
			},
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			fixture := newVerificationDiscoveryFixture(t)
			if test.mutate != nil {
				test.mutate(fixture)
			}
			state := detectFixtureState(t, fixture.source, []runtime.Object{
				fixture.source, fixture.clone, fixture.backupJob, fixture.verificationPVC, fixture.verificationJob, fixture.secret,
			}, fixture.snapshot)
			assertDetectedState(t, state, test.wantPhase, test.wantReason)
		})
	}
}

func TestDetectPipelineStateValidatesRestoreTargetAndSelector(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		mutate     func(*restoreDiscoveryFixture)
		wantPhase  pipeline.Phase
		wantReason string
	}{
		{name: "compatible active restore is resumable", wantPhase: pipeline.PhaseRestoreJobActive},
		{
			name: "restore mounts another PVC", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "uses claim \"other-data\"",
			mutate: func(fixture *restoreDiscoveryFixture) {
				fixture.restoreJob.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ClaimName = "other-data"
			},
		},
		{
			name: "restore environment disagrees with selector metadata", wantPhase: pipeline.PhaseNeedsAttention, wantReason: "RESTIC_SNAPSHOT_ID",
			mutate: func(fixture *restoreDiscoveryFixture) {
				setLiteralEnvironment(fixture.restoreJob, "RESTIC_SNAPSHOT_ID", "other-snapshot")
			},
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			fixture := newRestoreDiscoveryFixture(t)
			if test.mutate != nil {
				test.mutate(fixture)
			}
			state := detectFixtureState(t, fixture.source, []runtime.Object{fixture.source, fixture.restoreJob, fixture.secret})
			assertDetectedState(t, state, test.wantPhase, test.wantReason)
		})
	}
}

func TestDetectPipelineStateAcceptsTypedBootstrapProbeJob(t *testing.T) {
	t.Parallel()

	source := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{SourcePVC: source.Name, PipelineID: "probe-pipeline", Operation: pipeline.OperationBootstrapProbe}
	job := buildDiscoveryRunner(t, identity, pipeline.StageBootstrapProbe, kube.Relationships{RestorePVCName: source.Name}, "")
	secret, err := kube.BuildRunnerCredentialSecret(source.Namespace, "password")
	if err != nil {
		t.Fatal(err)
	}
	state := detectFixtureState(t, source, []runtime.Object{source, job, secret})
	assertDetectedState(t, state, pipeline.PhaseBootstrapProbeActive, "")
}

func TestDurablyFinalizedBackupResumesCleanupAfterEachDeletionFailure(t *testing.T) {
	targets := []struct {
		name     string
		resource string
	}{
		{name: "job-verify", resource: "jobs"},
		{name: "job-backup", resource: "jobs"},
		{name: "verify-pvc", resource: "persistentvolumeclaims"},
		{name: "clone", resource: "persistentvolumeclaims"},
		{name: "snapshot", resource: "volumesnapshots"},
	}

	for _, target := range targets {
		target := target
		t.Run("failure deleting "+target.name, func(t *testing.T) {
			fixture := newVerificationDiscoveryFixture(t)
			fixture.verificationJob.Status.Succeeded = 1
			fixture.source.Annotations = successfulBackupFinalization(fixture.identity.PipelineID, strings.Repeat("a", 64))

			typed := fake.NewSimpleClientset(
				fixture.source, fixture.clone, fixture.backupJob,
				fixture.verificationPVC, fixture.verificationJob, fixture.secret,
			)
			dynamic := newSnapshotDynamicClient(fixture.snapshot)
			failed := false
			reactor := func(action k8stesting.Action) (bool, runtime.Object, error) {
				deleteAction, ok := action.(k8stesting.DeleteAction)
				if !ok || deleteAction.GetName() != target.name || failed {
					return false, nil, nil
				}
				failed = true
				return true, nil, fmt.Errorf("injected deletion failure for %s", target.name)
			}
			if target.resource == "volumesnapshots" {
				dynamic.PrependReactor("delete", target.resource, reactor)
			} else {
				typed.PrependReactor("delete", target.resource, reactor)
			}

			orchestrator := &Orchestrator{
				kubeClient: kube.NewClient(typed, dynamic), config: config.Config{},
				logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			state, err := orchestrator.detectPipelineState(context.Background(), fixture.source)
			if err != nil {
				t.Fatal(err)
			}
			if state.Phase() != pipeline.PhaseCleanupOnly {
				t.Fatalf("initial phase = %q, want cleanup-only; reasons: %v", state.Phase(), state.Reasons())
			}
			if err := orchestrator.reconcilePVC(context.Background(), fixture.source, state); err == nil || !strings.Contains(err.Error(), "injected deletion failure") {
				t.Fatalf("first cleanup error = %v, want injected deletion failure", err)
			}

			state, err = orchestrator.detectPipelineState(context.Background(), fixture.source)
			if err != nil {
				t.Fatal(err)
			}
			if state.Phase() != pipeline.PhaseCleanupOnly {
				t.Fatalf("restart after partial cleanup phase = %q, want cleanup-only; reasons: %v", state.Phase(), state.Reasons())
			}
			typedActionStart, dynamicActionStart := len(typed.Actions()), len(dynamic.Actions())
			if err := orchestrator.reconcilePVC(context.Background(), fixture.source, state); err != nil {
				t.Fatalf("resumed cleanup returned error: %v", err)
			}
			assertNoCreates(t, typed.Actions()[typedActionStart:])
			assertNoCreates(t, dynamic.Actions()[dynamicActionStart:])

			state, err = orchestrator.detectPipelineState(context.Background(), fixture.source)
			if err != nil {
				t.Fatal(err)
			}
			if state.Phase() != pipeline.PhaseReady {
				t.Fatalf("fully cleaned pipeline phase = %q, want ready; reasons: %v", state.Phase(), state.Reasons())
			}
		})
	}
}

func TestDurableFinalizationRecordRejectsPartialAnnotations(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
		lastAttemptPipelineAnnotation:  "pipeline-1",
		lastAttemptOperationAnnotation: string(pipeline.OperationBackup),
	}}}
	record := durableFinalizationRecord(pvc)
	if record == nil {
		t.Fatal("partial attempt annotations did not produce a typed record")
	}
	issues := strings.Join(record.ValidationIssues, " ")
	if !strings.Contains(issues, lastAttemptStatusAnnotation) || !strings.Contains(issues, lastAttemptAtAnnotation) {
		t.Fatalf("partial record issues = %q, want missing status and timestamp", issues)
	}
}

func TestDurablyFinalizedVerificationFailurePreservesEvidence(t *testing.T) {
	t.Parallel()

	fixture := newVerificationDiscoveryFixture(t)
	fixture.verificationJob.Status.Failed = 1
	fixture.source.Annotations = map[string]string{
		lastAttemptAtAnnotation:        "2026-07-26T12:00:00Z",
		lastAttemptStatusAnnotation:    attemptVerificationFailed,
		lastAttemptOperationAnnotation: string(pipeline.OperationBackup),
		lastAttemptPipelineAnnotation:  fixture.identity.PipelineID,
	}
	typed := fake.NewSimpleClientset(
		fixture.source, fixture.clone, fixture.backupJob,
		fixture.verificationPVC, fixture.verificationJob, fixture.secret,
	)
	dynamic := newSnapshotDynamicClient(fixture.snapshot)
	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamic), config: config.Config{},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	state, err := orchestrator.detectPipelineState(context.Background(), fixture.source)
	if err != nil {
		t.Fatal(err)
	}
	if state.Phase() != pipeline.PhaseCleanupOnly || !state.PreserveEvidence() {
		t.Fatalf("phase = %q preserve=%t, want preserved cleanup-only evidence; reasons: %v", state.Phase(), state.PreserveEvidence(), state.Reasons())
	}
	typedActionStart, dynamicActionStart := len(typed.Actions()), len(dynamic.Actions())
	if err := orchestrator.reconcilePVC(context.Background(), fixture.source, state); err == nil || !strings.Contains(err.Error(), "evidence is preserved") {
		t.Fatalf("reconcile failed verification error = %v, want preservation error", err)
	}
	assertNoMutations(t, typed.Actions()[typedActionStart:])
	assertNoMutations(t, dynamic.Actions()[dynamicActionStart:])
}

type backupDiscoveryFixture struct {
	source    *corev1.PersistentVolumeClaim
	snapshot  *unstructured.Unstructured
	clone     *corev1.PersistentVolumeClaim
	backupJob *batchv1.Job
	secret    *corev1.Secret
	identity  pipeline.Identity
}

const backupTestPipelineID = "20260802t120000.000000000z-0123456789abcdef"

func newBackupDiscoveryFixture(t *testing.T) *backupDiscoveryFixture {
	t.Helper()
	source := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{SourcePVC: source.Name, PipelineID: backupTestPipelineID, Operation: pipeline.OperationBackup}
	builder := kube.MetadataBuilder{}
	snapshotName := "snapshot"
	cloneName := "clone"
	snapshot := kube.BuildVolumeSnapshot(kube.VolumeSnapshotSpec{
		Name: snapshotName, Namespace: source.Namespace, SourcePVCName: source.Name, SnapshotClass: "snapshots",
		Metadata: builder.Build(identity, pipeline.StageSnapshot, kube.Relationships{SnapshotName: snapshotName}),
	})
	// Normalize typed metadata maps to the JSON-compatible representation used
	// by the dynamic client and API server.
	encodedSnapshot, err := json.Marshal(snapshot.Object)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encodedSnapshot, &snapshot.Object); err != nil {
		t.Fatal(err)
	}
	clone, err := kube.BuildDerivedPVC(kube.DerivedPVCSpec{
		Name: cloneName, SourcePVC: source, Purpose: kube.DerivedPVCClone, SnapshotName: snapshotName,
		Metadata: builder.Build(identity, pipeline.StageClone, kube.Relationships{SnapshotName: snapshotName, ClonePVCName: cloneName}),
	})
	if err != nil {
		t.Fatal(err)
	}
	backupJob := buildDiscoveryRunner(t, identity, pipeline.StageBackup, kube.Relationships{SnapshotName: snapshotName, ClonePVCName: cloneName, RepositoryScope: "homelab-primary"}, "")
	secret, err := kube.BuildRunnerCredentialSecret(source.Namespace, "password")
	if err != nil {
		t.Fatal(err)
	}
	return &backupDiscoveryFixture{source: source, snapshot: snapshot, clone: clone, backupJob: backupJob, secret: secret, identity: identity}
}

type verificationDiscoveryFixture struct {
	*backupDiscoveryFixture
	verificationPVC *corev1.PersistentVolumeClaim
	verificationJob *batchv1.Job
}

func newVerificationDiscoveryFixture(t *testing.T) *verificationDiscoveryFixture {
	t.Helper()
	backup := newBackupDiscoveryFixture(t)
	backup.backupJob.Status.Succeeded = 1
	resticSnapshotID := strings.Repeat("a", 64)
	verificationPVCName := "verify-pvc"
	relationships := kube.Relationships{
		SnapshotName: backup.snapshot.GetName(), ClonePVCName: backup.clone.Name,
		RestorePVCName: verificationPVCName, ResticSnapshotID: resticSnapshotID,
		RepositoryScope: "homelab-primary",
	}
	verificationPVC, err := kube.BuildDerivedPVC(kube.DerivedPVCSpec{
		Name: verificationPVCName, SourcePVC: backup.source, Purpose: kube.DerivedPVCVerificationTarget,
		Metadata: kube.MetadataBuilder{}.Build(backup.identity, pipeline.StageVerificationVolume, relationships),
	})
	if err != nil {
		t.Fatal(err)
	}
	verificationJob := buildDiscoveryRunner(t, backup.identity, pipeline.StageVerification, relationships, resticSnapshotID)
	return &verificationDiscoveryFixture{backupDiscoveryFixture: backup, verificationPVC: verificationPVC, verificationJob: verificationJob}
}

type restoreDiscoveryFixture struct {
	source     *corev1.PersistentVolumeClaim
	restoreJob *batchv1.Job
	secret     *corev1.Secret
}

func newRestoreDiscoveryFixture(t *testing.T) *restoreDiscoveryFixture {
	t.Helper()
	source := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{SourcePVC: source.Name, PipelineID: restoreTestRequestID, Operation: pipeline.OperationRestore}
	selector := strings.Repeat("a", 64)
	restoreJob := buildDiscoveryRunner(t, identity, pipeline.StageRestore, kube.Relationships{SnapshotName: selector, RepositoryScope: "homelab-primary"}, selector)
	secret, err := kube.BuildRunnerCredentialSecret(source.Namespace, "password")
	if err != nil {
		t.Fatal(err)
	}
	return &restoreDiscoveryFixture{source: source, restoreJob: restoreJob, secret: secret}
}

func buildDiscoveryRunner(t *testing.T, identity pipeline.Identity, stage pipeline.Stage, relationships kube.Relationships, selector string) *batchv1.Job {
	t.Helper()
	common := restic.RunnerJob{
		Name: "job-" + string(stage), Namespace: "apps", Image: "restic:old-but-compatible",
		Metadata: kube.MetadataBuilder{}.Build(identity, stage, relationships), TargetPVC: identity.SourcePVC,
	}
	if stage == pipeline.StageBackup || stage == pipeline.StageVerification || stage == pipeline.StageRestore || stage == pipeline.StageBootstrapProbe {
		common.RepositoryScope, common.RepositoryLayout = "homelab-primary", repository.LayoutV2
		if common.Metadata.Annotations == nil {
			common.Metadata.Annotations = map[string]string{}
		}
		common.Metadata.Annotations[kube.AnnotationRepositoryScope] = "homelab-primary"
	}
	var job *batchv1.Job
	var err error
	switch stage {
	case pipeline.StageBackup:
		job, err = restic.BuildBackupJob(restic.BackupJob{RunnerJob: common, ClonePVCName: relationships.ClonePVCName, ResticHost: "cluster"})
	case pipeline.StageVerification:
		job, err = restic.BuildVerificationJob(restic.VerificationJob{RunnerJob: common, ClonePVCName: relationships.ClonePVCName, VerificationPVCName: relationships.RestorePVCName, ResticSnapshotID: selector})
	case pipeline.StageRestore:
		pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: identity.SourcePVC, Namespace: common.Namespace}}
		durable := testRestoreRequest(t, pvc, identity, selector)
		job, err = restic.BuildRestoreJob(restic.RestoreJob{RunnerJob: common, ResticSnapshotID: selector, CanonicalRequest: testCanonicalRestoreRequest(t, durable)})
	case pipeline.StageBootstrapProbe:
		job, err = restic.BuildBootstrapProbeJob(restic.BootstrapProbeJob{RunnerJob: common})
	default:
		t.Fatalf("unsupported test runner stage %q", stage)
	}
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID(job.Name + "-uid")
	return job
}

func detectFixtureState(t *testing.T, source *corev1.PersistentVolumeClaim, typedObjects []runtime.Object, snapshots ...*unstructured.Unstructured) pipeline.State {
	t.Helper()
	typed := fake.NewSimpleClientset(typedObjects...)
	dynamicObjects := make([]runtime.Object, 0, len(snapshots))
	for _, snapshot := range snapshots {
		dynamicObjects = append(dynamicObjects, snapshot)
	}
	dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}: "VolumeSnapshotList",
	}, dynamicObjects...)
	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamic), config: config.Config{},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	state, err := orchestrator.detectPipelineState(context.Background(), source)
	if err != nil {
		t.Fatalf("detectPipelineState returned error: %v", err)
	}
	for _, action := range typed.Actions() {
		switch action.GetVerb() {
		case "create", "update", "patch", "delete":
			t.Fatalf("discovery mutated suspect resources: %s %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
	for _, action := range dynamic.Actions() {
		switch action.GetVerb() {
		case "create", "update", "patch", "delete":
			t.Fatalf("discovery mutated suspect snapshot resources: %s %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
	return state
}

func newSnapshotDynamicClient(snapshots ...*unstructured.Unstructured) *dynamicfake.FakeDynamicClient {
	dynamicObjects := make([]runtime.Object, 0, len(snapshots))
	for _, snapshot := range snapshots {
		dynamicObjects = append(dynamicObjects, snapshot)
	}
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}: "VolumeSnapshotList",
	}, dynamicObjects...)
}

func successfulBackupFinalization(pipelineID, snapshotID string) map[string]string {
	return map[string]string{
		lastAttemptAtAnnotation:                     "2026-07-26T12:00:00Z",
		lastAttemptStatusAnnotation:                 attemptSucceeded,
		lastAttemptOperationAnnotation:              string(pipeline.OperationBackup),
		lastAttemptPipelineAnnotation:               pipelineID,
		lastBackupRunAnnotation:                     "orchestrator-run",
		lastBackupAtAnnotation:                      "2026-07-26T12:00:00Z",
		lastBackupStatusAnnotation:                  attemptSucceeded,
		lastBackupSnapshotAnnotation:                snapshotID,
		lastBackupRepositoryScopeAnnotation:         "homelab-primary",
		lastBackupCommitAnnotation:                  pipelineID,
		lastBackupAcceptanceModeAnnotation:          "pipeline-policy",
		lastBackupSnapshotIdentityVersionAnnotation: "typed-v1",
		lastBackupVerificationStatusAnnotation:      "not-required",
	}
}

func assertNoCreates(t *testing.T, actions []k8stesting.Action) {
	t.Helper()
	for _, action := range actions {
		if action.GetVerb() == "create" {
			t.Fatalf("cleanup-only reconciliation created %s", action.GetResource().Resource)
		}
	}
}

func assertNoMutations(t *testing.T, actions []k8stesting.Action) {
	t.Helper()
	for _, action := range actions {
		switch action.GetVerb() {
		case "create", "update", "patch", "delete":
			t.Fatalf("preserved evidence reconciliation mutated %s with %s", action.GetResource().Resource, action.GetVerb())
		}
	}
}

func assertDetectedState(t *testing.T, state pipeline.State, wantPhase pipeline.Phase, wantReason string) {
	t.Helper()
	if state.Phase() != wantPhase {
		t.Fatalf("detected phase = %q, want %q; reasons: %v", state.Phase(), wantPhase, state.Reasons())
	}
	if wantReason != "" && !strings.Contains(strings.Join(state.Reasons(), " "), wantReason) {
		t.Fatalf("reasons %q do not contain %q", state.Reasons(), wantReason)
	}
}

func setLiteralEnvironment(job *batchv1.Job, name, value string) {
	for index := range job.Spec.Template.Spec.Containers[0].Env {
		if job.Spec.Template.Spec.Containers[0].Env[index].Name == name {
			job.Spec.Template.Spec.Containers[0].Env[index].Value = value
			job.Spec.Template.Spec.Containers[0].Env[index].ValueFrom = nil
			return
		}
	}
}

func copyStringMap(source map[string]string) map[string]string {
	copy := make(map[string]string, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}
