package orchestrator

import (
	"context"
	"errors"
	"fmt"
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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestCommittedBackupPreservesEvidenceWhenFinalizationFails(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	client := fake.NewSimpleClientset(pvc)
	client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected patch failure")
	})
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config:     config.Config{CurrentJobName: "orchestrator-run-1", RepositoryScope: "homelab-primary"},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	pipelineID := "20260802t120000.000000000z-0123456789abcdef"
	snapshotID := strings.Repeat("a", 64)
	state, err := pipeline.Ready(pipeline.Identity{SourcePVC: pvc.Name, PipelineID: pipelineID, Operation: pipeline.OperationBackup})
	if err != nil {
		t.Fatal(err)
	}
	commit := repository.Commit{
		Version: repository.RecordVersion, RepositoryScope: "homelab-primary", Namespace: pvc.Namespace, PVC: pvc.Name,
		CommitID: pipelineID, BackupPipelineID: &pipelineID, AcceptanceMode: repository.AcceptancePipelinePolicy,
		SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1, SnapshotID: snapshotID,
		BackupCompletedAt: "2026-08-02T12:00:00Z", AcceptedAt: "2026-08-02T12:01:00Z",
		Verification: repository.CommitVerification{Status: repository.VerificationNotRequired},
	}
	commitHash, err := repository.HashCommit(commit)
	if err != nil {
		t.Fatal(err)
	}
	proof := committedRunnerProof(commit, strings.Repeat("b", 64), commitHash, 1)
	err = o.persistCommittedBackup(context.Background(), pvc, state, proof, commit)
	if err == nil || !strings.Contains(err.Error(), "injected patch failure") {
		t.Fatalf("persistCommittedBackup() error = %v, want durable finalization failure", err)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() == "delete" {
			t.Fatalf("completed evidence was deleted after failed finalization: %s %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
}

func TestNewCommitRequestRecordsVerificationPolicyAndExpectedHEAD(t *testing.T) {
	t.Parallel()
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	pipelineID := "20260802t120000.000000000z-0123456789abcdef"
	state, err := pipeline.Ready(pipeline.Identity{SourcePVC: pvc.Name, PipelineID: pipelineID, Operation: pipeline.OperationBackup})
	if err != nil {
		t.Fatal(err)
	}
	o := &Orchestrator{
		config: config.Config{RepositoryScope: "homelab-primary"},
		identitySource: pipeline.IdentitySource{Now: func() time.Time {
			return time.Date(2026, 8, 2, 12, 5, 0, 0, time.UTC)
		}},
	}
	snapshotID := strings.Repeat("a", 64)
	candidate := restic.RunnerResult{SnapshotID: snapshotID, CompletedAt: "2026-08-02T12:04:00Z"}
	previousCommit, previousHash := "20260801t120000.000000000z-fedcba9876543210", strings.Repeat("b", 64)
	inspection := restic.RunnerResult{
		RepositoryStatus: repositorystate.StatusCommitted, HEADGeneration: 7,
		CommitID: previousCommit, CommitSHA256: previousHash,
	}

	withoutVerification, err := o.newCommitRequest(pvc, state, inspection, candidate, "")
	if err != nil {
		t.Fatal(err)
	}
	if withoutVerification.Commit.Verification.Status != repository.VerificationNotRequired || withoutVerification.Commit.Verification.CompletedAt != nil {
		t.Fatalf("not-required commit verification = %#v", withoutVerification.Commit.Verification)
	}
	if withoutVerification.ExpectedHEAD.Generation != 7 || *withoutVerification.ExpectedHEAD.CommitID != previousCommit || *withoutVerification.ExpectedHEAD.CommitSHA256 != previousHash {
		t.Fatalf("expected HEAD = %#v", withoutVerification.ExpectedHEAD)
	}

	verified, err := o.newCommitRequest(pvc, state, inspection, candidate, "2026-08-02T12:04:30Z")
	if err != nil {
		t.Fatal(err)
	}
	if verified.Commit.Verification.Status != repository.VerificationSucceeded || verified.Commit.Verification.CompletedAt == nil {
		t.Fatalf("verified commit verification = %#v", verified.Commit.Verification)
	}
}

func TestPersistCommittedBackupProjectsExactRepositoryProof(t *testing.T) {
	t.Parallel()
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	client := fake.NewSimpleClientset(pvc)
	pipelineID := "20260802t120000.000000000z-0123456789abcdef"
	snapshotID := strings.Repeat("a", 64)
	state, err := pipeline.Ready(pipeline.Identity{SourcePVC: pvc.Name, PipelineID: pipelineID, Operation: pipeline.OperationBackup})
	if err != nil {
		t.Fatal(err)
	}
	o := &Orchestrator{kubeClient: kube.NewClient(client, nil), config: config.Config{RepositoryScope: "homelab-primary"}}
	commit := repository.Commit{
		Version: repository.RecordVersion, RepositoryScope: "homelab-primary", Namespace: pvc.Namespace, PVC: pvc.Name,
		CommitID: pipelineID, BackupPipelineID: &pipelineID, AcceptanceMode: repository.AcceptancePipelinePolicy,
		SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1, SnapshotID: snapshotID,
		BackupCompletedAt: "2026-08-02T12:00:00Z", AcceptedAt: "2026-08-02T12:01:00Z",
		Verification: repository.CommitVerification{Status: repository.VerificationNotRequired},
	}
	commitHash, err := repository.HashCommit(commit)
	if err != nil {
		t.Fatal(err)
	}
	proof := committedRunnerProof(commit, strings.Repeat("b", 64), commitHash, 1)
	if err := o.persistCommittedBackup(context.Background(), pvc, state, proof, commit); err != nil {
		t.Fatal(err)
	}
	updated, err := client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{
		lastAttemptPipelineAnnotation: pipelineID, lastBackupCommitAnnotation: pipelineID,
		lastBackupSnapshotAnnotation: snapshotID, lastBackupRepositoryScopeAnnotation: "homelab-primary",
		lastBackupAcceptanceModeAnnotation: "pipeline-policy", lastBackupSnapshotIdentityVersionAnnotation: "typed-v1",
		lastBackupVerificationStatusAnnotation: "not-required",
	} {
		if got := updated.Annotations[key]; got != want {
			t.Errorf("annotation %s = %q, want %q", key, got, want)
		}
	}
}

func TestPersistCommittedBackupRejectsMismatchedRepositoryResultSource(t *testing.T) {
	t.Parallel()
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	pipelineID := backupTestPipelineID
	state, err := pipeline.Ready(pipeline.Identity{SourcePVC: pvc.Name, PipelineID: pipelineID, Operation: pipeline.OperationBackup})
	if err != nil {
		t.Fatal(err)
	}
	commit := repository.Commit{
		Version: repository.RecordVersion, RepositoryScope: "homelab-primary", Namespace: pvc.Namespace, PVC: pvc.Name,
		CommitID: pipelineID, BackupPipelineID: &pipelineID, AcceptanceMode: repository.AcceptancePipelinePolicy,
		SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1, SnapshotID: strings.Repeat("a", 64),
		BackupCompletedAt: "2026-08-02T12:00:00Z", AcceptedAt: "2026-08-02T12:01:00Z",
		Verification: repository.CommitVerification{Status: repository.VerificationNotRequired},
	}
	commitHash, err := repository.HashCommit(commit)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*restic.RunnerResult)
	}{
		{name: "scope", mutate: func(result *restic.RunnerResult) { result.RepositoryScope = "other-scope" }},
		{name: "namespace", mutate: func(result *restic.RunnerResult) { result.Namespace = "other-apps" }},
		{name: "PVC", mutate: func(result *restic.RunnerResult) { result.PVC = "other-data" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := fake.NewSimpleClientset(pvc.DeepCopy())
			o := &Orchestrator{kubeClient: kube.NewClient(client, nil), config: config.Config{RepositoryScope: "homelab-primary"}}
			proof := committedRunnerProof(commit, strings.Repeat("b", 64), commitHash, 1)
			test.mutate(&proof)
			if err := o.persistCommittedBackup(context.Background(), pvc, state, proof, commit); err == nil || !strings.Contains(err.Error(), "does not match") {
				t.Fatalf("mismatched repository result source error = %v", err)
			}
			for _, action := range client.Actions() {
				if action.GetVerb() == "patch" {
					t.Fatal("mismatched repository result source patched the source PVC")
				}
			}
		})
	}
}

func TestPersistNotRequiredCommitCarriesForwardHEADVerificationTime(t *testing.T) {
	t.Parallel()
	const priorVerificationAt = "2026-08-01T12:07:00Z"
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data", Namespace: "apps", Annotations: map[string]string{lastRestoreValidationAt: priorVerificationAt},
	}}
	client := fake.NewSimpleClientset(pvc)
	pipelineID := backupTestPipelineID
	state, err := pipeline.Ready(pipeline.Identity{SourcePVC: pvc.Name, PipelineID: pipelineID, Operation: pipeline.OperationBackup})
	if err != nil {
		t.Fatal(err)
	}
	commit := repository.Commit{
		Version: repository.RecordVersion, RepositoryScope: "homelab-primary", Namespace: pvc.Namespace, PVC: pvc.Name,
		CommitID: pipelineID, BackupPipelineID: &pipelineID, AcceptanceMode: repository.AcceptancePipelinePolicy,
		SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1, SnapshotID: strings.Repeat("a", 64),
		BackupCompletedAt: "2026-08-02T12:00:00Z", AcceptedAt: "2026-08-02T12:01:00Z",
		Verification: repository.CommitVerification{Status: repository.VerificationNotRequired},
	}
	commitHash, err := repository.HashCommit(commit)
	if err != nil {
		t.Fatal(err)
	}
	proof := committedRunnerProof(commit, strings.Repeat("b", 64), commitHash, 2)
	proof.LatestSuccessfulVerificationCommitID = "20260801t120000.000000000z-fedcba9876543210"
	proof.LatestSuccessfulVerificationCompletedAt = priorVerificationAt
	o := &Orchestrator{kubeClient: kube.NewClient(client, nil), config: config.Config{RepositoryScope: "homelab-primary"}}
	if err := o.persistCommittedBackup(context.Background(), pvc, state, proof, commit); err != nil {
		t.Fatal(err)
	}
	updated, err := client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := updated.Annotations[lastRestoreValidationAt]; got != priorVerificationAt {
		t.Fatalf("carried-forward verification timestamp = %q, want %q", got, priorVerificationAt)
	}
}

func TestCommitSuccessPatchFailureResumesAtCommitWithoutDuplicateCandidate(t *testing.T) {
	t.Parallel()
	fixture := newBackupDiscoveryFixture(t)
	fixture.backupJob.Status.Succeeded = 1
	scope := repository.Scope("homelab-primary")
	pipelineID := fixture.identity.PipelineID
	snapshotID := strings.Repeat("a", 64)
	repositoryID := strings.Repeat("b", 64)
	completedAt := repository.Timestamp("2026-08-02T12:04:00Z")
	acceptedAt := repository.Timestamp("2026-08-02T12:05:00Z")
	commit := repository.Commit{
		Version: repository.RecordVersion, RepositoryScope: scope, Namespace: fixture.source.Namespace, PVC: fixture.source.Name,
		CommitID: pipelineID, BackupPipelineID: &pipelineID, AcceptanceMode: repository.AcceptancePipelinePolicy,
		SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1, SnapshotID: snapshotID,
		BackupCompletedAt: completedAt, AcceptedAt: acceptedAt,
		Verification: repository.CommitVerification{Status: repository.VerificationNotRequired},
	}
	commitHash, err := repository.HashCommit(commit)
	if err != nil {
		t.Fatal(err)
	}
	baseRequest := repositorystate.Request{
		Version: repositorystate.RequestVersion, RepositoryScope: scope, Namespace: fixture.source.Namespace,
		PVC: fixture.source.Name, Layout: repository.LayoutV2, PipelineID: pipelineID,
	}
	inspectRequest := baseRequest
	inspectRequest.Operation = repositorystate.OperationInspect
	inspectJob, err := restic.BuildRepositoryStateJob(restic.RepositoryStateJob{
		RunnerJob: restic.RunnerJob{
			Name: "repository-inspect", Namespace: fixture.source.Namespace, Image: "example.test/runner:v1.0.0",
			TargetPVC: fixture.source.Name,
			Metadata:  kube.MetadataBuilder{}.Build(fixture.identity, pipeline.StageRepositoryInspect, kube.Relationships{RepositoryScope: string(scope)}),
		}, Request: inspectRequest,
	})
	if err != nil {
		t.Fatal(err)
	}
	inspectJob.UID, inspectJob.Status.Succeeded = "repository-inspect-uid", 1
	commitRequest := baseRequest
	commitRequest.Operation, commitRequest.Commit, commitRequest.ExpectedHEAD = repositorystate.OperationCommit, &commit, &repositorystate.ExpectedHEAD{}
	commitJob, err := restic.BuildRepositoryStateJob(restic.RepositoryStateJob{
		RunnerJob: restic.RunnerJob{
			Name: "repository-commit", Namespace: fixture.source.Namespace, Image: "example.test/runner:v1.0.0",
			TargetPVC: fixture.source.Name,
			Metadata:  kube.MetadataBuilder{}.Build(fixture.identity, pipeline.StageRepositoryCommit, kube.Relationships{ResticSnapshotID: snapshotID, RepositoryScope: string(scope)}),
		}, Request: commitRequest,
	})
	if err != nil {
		t.Fatal(err)
	}
	commitJob.UID, commitJob.Status.Succeeded = "repository-commit-uid", 1
	fixture.backupJob.UID = "job-backup-uid"

	backupResult := fmt.Sprintf(`{"version":1,"stage":"backup","outcome":"succeeded","snapshotId":"%s","repositoryScope":"%s","namespace":"%s","pvc":"%s","pipelineId":"%s","completedAt":"%s"}`,
		snapshotID, scope, fixture.source.Namespace, fixture.source.Name, pipelineID, completedAt)
	inspectResult := fmt.Sprintf(`{"version":1,"stage":"repository-inspect","outcome":"succeeded","repositoryStatus":"initialized","repositoryId":"%s"}`, repositoryID)
	commitResult := fmt.Sprintf(`{"version":1,"stage":"repository-commit","outcome":"succeeded","snapshotId":"%s","repositoryStatus":"committed","repositoryId":"%s","repositoryScope":"%s","namespace":"%s","pvc":"%s","commitId":"%s","headGeneration":1,"commitSha256":"%s","backupPipelineId":"%s","acceptanceMode":"pipeline-policy","snapshotIdentityVersion":"typed-v1","verificationStatus":"not-required"}`,
		snapshotID, repositoryID, scope, fixture.source.Namespace, fixture.source.Name, pipelineID, commitHash, pipelineID)
	typed := fake.NewSimpleClientset(
		fixture.source, fixture.clone, fixture.backupJob, inspectJob, commitJob, fixture.secret,
		terminatedRunnerPod("backup-pod", fixture.source.Namespace, fixture.backupJob.Name, "restic", 0, backupResult),
		terminatedRunnerPod("inspect-pod", fixture.source.Namespace, inspectJob.Name, "repository-state", 0, inspectResult),
		terminatedRunnerPod("commit-pod", fixture.source.Namespace, commitJob.Name, "repository-state", 0, commitResult),
	)
	typed.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected patch failure")
	})
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient(fixture.snapshot)),
		config:     config.Config{RepositoryScope: string(scope), ResticImage: "example.test/runner:v1.0.0", DefaultKeepDaily: 7, DefaultKeepWeekly: 4},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	state, err := o.detectPipelineState(context.Background(), fixture.source)
	if err != nil {
		t.Fatal(err)
	}
	if state.Phase() != pipeline.PhaseRepositoryCommitCompleted {
		t.Fatalf("reconstructed phase = %q, want commit completed; reasons: %v", state.Phase(), state.Reasons())
	}
	if err := o.reconcileBackup(context.Background(), fixture.source, state); err == nil || !strings.Contains(err.Error(), "injected patch failure") {
		t.Fatalf("reconcile commit patch failure = %v", err)
	}
	for _, action := range typed.Actions() {
		if action.GetVerb() == "delete" {
			t.Fatalf("commit/PVC patch failure deleted evidence: %s", action.GetResource().Resource)
		}
		if action.GetVerb() == "create" && action.GetResource().Resource == "jobs" {
			t.Fatalf("commit/PVC patch resumption created duplicate runner Job")
		}
	}
}

func TestReconcileBackupRequiresCompleteCommittedHistoryAgreement(t *testing.T) {
	t.Parallel()
	const (
		currentPipeline   = "20260802t130000.000000000z-fedcba9876543210"
		committedPipeline = "20260801t120000.000000000z-0123456789abcdef"
		verificationAt    = "2026-08-01T12:05:00Z"
	)
	snapshotID := strings.Repeat("a", 64)
	repositoryID := strings.Repeat("b", 64)
	commitHash := strings.Repeat("c", 64)
	baseAnnotations := successfulBackupFinalization(committedPipeline, snapshotID)
	baseAnnotations[lastBackupVerificationStatusAnnotation] = string(repository.VerificationSucceeded)
	baseAnnotations[lastRestoreValidationAt] = verificationAt

	tests := []struct {
		name, key, value, want string
	}{
		{name: "attempt operation", key: lastAttemptOperationAnnotation, value: "restore", want: lastAttemptOperationAnnotation},
		{name: "attempt status", key: lastAttemptStatusAnnotation, value: attemptFailed, want: lastAttemptStatusAnnotation},
		{name: "attempt pipeline", key: lastAttemptPipelineAnnotation, value: currentPipeline, want: lastAttemptPipelineAnnotation},
		{name: "backup status", key: lastBackupStatusAnnotation, value: attemptFailed, want: lastBackupStatusAnnotation},
		{name: "repository scope", key: lastBackupRepositoryScopeAnnotation, value: "other-scope", want: lastBackupRepositoryScopeAnnotation},
		{name: "commit ID", key: lastBackupCommitAnnotation, value: currentPipeline, want: lastBackupCommitAnnotation},
		{name: "snapshot ID", key: lastBackupSnapshotAnnotation, value: strings.Repeat("d", 64), want: lastBackupSnapshotAnnotation},
		{name: "acceptance mode", key: lastBackupAcceptanceModeAnnotation, value: "legacy-pvc-finalization", want: lastBackupAcceptanceModeAnnotation},
		{name: "snapshot identity version", key: lastBackupSnapshotIdentityVersionAnnotation, value: "legacy-v1", want: lastBackupSnapshotIdentityVersionAnnotation},
		{name: "verification status", key: lastBackupVerificationStatusAnnotation, value: string(repository.VerificationNotRequired), want: lastBackupVerificationStatusAnnotation},
		{name: "verification timestamp", key: lastRestoreValidationAt, value: "2026-07-31T12:05:00Z", want: lastRestoreValidationAt},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			annotations := cloneStringMap(baseAnnotations)
			annotations[test.key] = test.value
			o, source, state, typed, dynamic := committedHistoryFixture(t, currentPipeline, committedPipeline, snapshotID, repositoryID, commitHash, verificationAt, annotations)
			beforeBackup := backupProjection(source.Annotations)

			err := o.reconcileBackup(context.Background(), source, state)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("reconcileBackup error = %v, want mismatch containing %q", err, test.want)
			}
			if !strings.Contains(err.Error(), attemptNeedsAttention) {
				t.Fatalf("reconcileBackup error = %v, want NeedsAttention marker", err)
			}
			updated, getErr := typed.CoreV1().PersistentVolumeClaims(source.Namespace).Get(context.Background(), source.Name, metav1.GetOptions{})
			if getErr != nil {
				t.Fatal(getErr)
			}
			if updated.Annotations[lastAttemptStatusAnnotation] != attemptNeedsAttention {
				t.Fatalf("attempt status = %q, want NeedsAttention", updated.Annotations[lastAttemptStatusAnnotation])
			}
			if got := backupProjection(updated.Annotations); fmt.Sprint(got) != fmt.Sprint(beforeBackup) {
				t.Fatalf("accepted backup projection changed: before=%v after=%v", beforeBackup, got)
			}
			for _, action := range typed.Actions() {
				if action.GetVerb() == "create" || action.GetVerb() == "delete" {
					t.Fatalf("contradiction mutated data-path evidence: %s %s", action.GetVerb(), action.GetResource().Resource)
				}
			}
			for _, action := range dynamic.Actions() {
				if action.GetVerb() == "create" || action.GetVerb() == "delete" {
					t.Fatalf("contradiction mutated snapshot evidence: %s", action.GetVerb())
				}
			}
			if _, getErr := typed.BatchV1().Jobs(source.Namespace).Get(context.Background(), "repository-inspect", metav1.GetOptions{}); getErr != nil {
				t.Fatalf("repository inspection evidence was not preserved: %v", getErr)
			}
		})
	}

	t.Run("matching history proceeds", func(t *testing.T) {
		source := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Annotations: cloneStringMap(baseAnnotations)}}
		result := restic.RunnerResult{
			RepositoryScope: "homelab-primary", Namespace: source.Namespace, PVC: source.Name,
			SnapshotID: snapshotID, CommitID: committedPipeline, BackupPipelineID: committedPipeline,
			AcceptanceMode: repository.AcceptancePipelinePolicy, SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1,
			VerificationStatus: repository.VerificationSucceeded, VerificationCompletedAt: verificationAt,
			LatestSuccessfulVerificationCommitID: committedPipeline, LatestSuccessfulVerificationCompletedAt: verificationAt,
		}
		if mismatches := validateCommittedHistoryAgreement(source, result, "homelab-primary"); len(mismatches) != 0 {
			t.Fatalf("matching committed history was rejected: %v", mismatches)
		}
		for _, test := range []struct {
			name, want string
			mutate     func(*restic.RunnerResult)
		}{
			{name: "repository namespace", want: "repository HEAD namespace", mutate: func(result *restic.RunnerResult) { result.Namespace = "other-apps" }},
			{name: "repository PVC", want: "repository HEAD PVC", mutate: func(result *restic.RunnerResult) { result.PVC = "other-data" }},
		} {
			t.Run(test.name, func(t *testing.T) {
				mismatched := result
				test.mutate(&mismatched)
				if mismatches := validateCommittedHistoryAgreement(source, mismatched, "homelab-primary"); len(mismatches) == 0 || !strings.Contains(strings.Join(mismatches, "; "), test.want) {
					t.Fatalf("repository source mismatch was not detected: %v", mismatches)
				}
			})
		}
	})

	t.Run("pre-commit resumption remains gated", func(t *testing.T) {
		annotations := cloneStringMap(baseAnnotations)
		annotations[lastAttemptPipelineAnnotation] = currentPipeline
		o, source, state, typed, _ := committedHistoryFixture(t, currentPipeline, committedPipeline, snapshotID, repositoryID, commitHash, verificationAt, annotations)
		state = state.RepositoryReadyForData().RepositoryJobCreated(pipeline.StageRepositoryCommit, "unreachable-commit", "unreachable-request")
		err := o.reconcileBackup(context.Background(), source, state)
		if err == nil || !strings.Contains(err.Error(), lastAttemptPipelineAnnotation) {
			t.Fatalf("pre-commit contradiction error = %v, want committed-history mismatch", err)
		}
		updated, getErr := typed.CoreV1().PersistentVolumeClaims(source.Namespace).Get(context.Background(), source.Name, metav1.GetOptions{})
		if getErr != nil {
			t.Fatal(getErr)
		}
		if updated.Annotations[lastAttemptStatusAnnotation] != attemptNeedsAttention {
			t.Fatalf("pre-commit contradiction status = %q, want NeedsAttention", updated.Annotations[lastAttemptStatusAnnotation])
		}
		for _, action := range typed.Actions() {
			if action.GetVerb() == "create" || action.GetVerb() == "delete" {
				t.Fatalf("pre-commit contradiction mutated evidence: %s %s", action.GetVerb(), action.GetResource().Resource)
			}
		}
	})

	t.Run("not-required history validates carried-forward verification", func(t *testing.T) {
		const carriedVerificationAt = "2026-07-31T11:05:00Z"
		annotations := successfulBackupFinalization(committedPipeline, snapshotID)
		annotations[lastRestoreValidationAt] = carriedVerificationAt
		source := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Annotations: annotations}}
		result := restic.RunnerResult{
			RepositoryScope: "homelab-primary", Namespace: source.Namespace, PVC: source.Name,
			SnapshotID: snapshotID, CommitID: committedPipeline, BackupPipelineID: committedPipeline,
			AcceptanceMode: repository.AcceptancePipelinePolicy, SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1,
			VerificationStatus:                      repository.VerificationNotRequired,
			LatestSuccessfulVerificationCommitID:    "20260731t110000.000000000z-1111111111111111",
			LatestSuccessfulVerificationCompletedAt: carriedVerificationAt,
		}
		if mismatches := validateCommittedHistoryAgreement(source, result, "homelab-primary"); len(mismatches) != 0 {
			t.Fatalf("matching carried-forward verification was rejected: %v", mismatches)
		}
		result.LatestSuccessfulVerificationCompletedAt = "2026-07-31T11:06:00Z"
		if mismatches := validateCommittedHistoryAgreement(source, result, "homelab-primary"); len(mismatches) == 0 || !strings.Contains(strings.Join(mismatches, "; "), lastRestoreValidationAt) {
			t.Fatalf("carried-forward verification mismatch was not detected: %v", mismatches)
		}
	})
}

func TestSuccessfulRestoreBaselineFailsClosedForUnrevalidatedNonHEADSelection(t *testing.T) {
	t.Parallel()

	requestID := "20260803t120000.000000000z-0123456789abcdef"
	headSnapshot := strings.Repeat("a", 64)
	selectedSnapshot := strings.Repeat("b", 64)
	timestamp := "2026-08-03T12:30:00Z"
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Annotations: map[string]string{
		lastAttemptAtAnnotation: timestamp, lastAttemptStatusAnnotation: attemptSucceeded,
		lastAttemptOperationAnnotation: string(pipeline.OperationRestore), lastAttemptPipelineAnnotation: requestID,
		lastRestoreTimestampAnnotation: timestamp, lastRestoreStatusAnnotation: attemptSucceeded,
		lastRestoreOperationAnnotation: string(pipeline.OperationRestore), lastRestoreRequestIDAnnotation: requestID,
		lastRestoreSelectionKindAnnotation:   string(repositorystate.RestoreSelectorExplicitSnapshot),
		lastRestoreRepositoryScopeAnnotation: "homelab-primary", lastRestoreRepositoryIDAnnotation: strings.Repeat("c", 64),
		lastRestoreHEADGenerationAnnotation: "1", lastRestoreCommitAnnotation: requestID,
		lastRestoreCommitSHA256Annotation: strings.Repeat("d", 64), lastRestoreHEADSnapshotAnnotation: headSnapshot,
		lastRestoreSnapshotAnnotation: selectedSnapshot,
	}}}
	inspection := restic.RunnerResult{
		RepositoryScope: "homelab-primary", Namespace: pvc.Namespace, PVC: pvc.Name,
		RepositoryID: strings.Repeat("c", 64), HEADGeneration: 1, CommitID: requestID,
		CommitSHA256: strings.Repeat("d", 64), SnapshotID: headSnapshot,
	}
	mismatches := validateSuccessfulRestoreBaseline(pvc, inspection, "homelab-primary")
	if !strings.Contains(strings.Join(mismatches, "; "), "has not been revalidated") {
		t.Fatalf("non-HEAD restore baseline mismatches = %v, want fail-closed selected-snapshot validation", mismatches)
	}

	pvc.Annotations[lastRestoreSelectionKindAnnotation] = string(repositorystate.RestoreSelectorHEAD)
	pvc.Annotations[lastRestoreSnapshotAnnotation] = headSnapshot
	if mismatches := validateSuccessfulRestoreBaseline(pvc, inspection, "homelab-primary"); len(mismatches) != 0 {
		t.Fatalf("matching HEAD restore baseline rejected: %v", mismatches)
	}
}

func committedHistoryFixture(t *testing.T, currentPipeline, committedPipeline, snapshotID, repositoryID, commitHash, verificationAt string, annotations map[string]string) (*Orchestrator, *corev1.PersistentVolumeClaim, pipeline.State, *fake.Clientset, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	source := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Annotations: annotations}}
	identity := pipeline.Identity{SourcePVC: source.Name, PipelineID: currentPipeline, Operation: pipeline.OperationBackup}
	request := repositorystate.Request{
		Version: repositorystate.RequestVersion, Operation: repositorystate.OperationInspect, RepositoryScope: "homelab-primary",
		Namespace: source.Namespace, PVC: source.Name, Layout: repository.LayoutV2, PipelineID: currentPipeline,
	}
	requestData, err := repositorystate.MarshalRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	job, err := restic.BuildRepositoryStateJob(restic.RepositoryStateJob{
		RunnerJob: restic.RunnerJob{
			Name: "repository-inspect", Namespace: source.Namespace, Image: "example.test/runner:v1.0.0", TargetPVC: source.Name,
			Metadata: kube.MetadataBuilder{}.Build(identity, pipeline.StageRepositoryInspect, kube.Relationships{RepositoryScope: "homelab-primary"}),
		}, Request: request,
	})
	if err != nil {
		t.Fatal(err)
	}
	job.UID, job.Status.Succeeded = "repository-inspect-uid", 1
	result := fmt.Sprintf(`{"version":1,"stage":"repository-inspect","outcome":"succeeded","snapshotId":"%s","repositoryScope":"homelab-primary","namespace":"%s","pvc":"%s","repositoryStatus":"committed","repositoryId":"%s","commitId":"%s","headGeneration":7,"commitSha256":"%s","backupPipelineId":"%s","acceptanceMode":"pipeline-policy","snapshotIdentityVersion":"typed-v1","verificationStatus":"succeeded","verificationCompletedAt":"%s","latestSuccessfulVerificationCommitId":"%s","latestSuccessfulVerificationCompletedAt":"%s"}`,
		snapshotID, source.Namespace, source.Name, repositoryID, committedPipeline, commitHash, committedPipeline, verificationAt, committedPipeline, verificationAt)
	secret, err := kube.BuildRunnerCredentialSecret(source.Namespace, "password")
	if err != nil {
		t.Fatal(err)
	}
	typed := fake.NewSimpleClientset(source, secret, job, terminatedRunnerPod("inspect-pod", source.Namespace, job.Name, "repository-state", 0, result))
	dynamic := newSnapshotDynamicClient()
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamic),
		config:     config.Config{DefaultSnapshotClass: "snapshots", DefaultKeepDaily: 7, DefaultKeepWeekly: 4, RepositoryScope: "homelab-primary", ResticImage: "example.test/runner:v1.0.0"},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	state, err := pipeline.Ready(identity)
	if err != nil {
		t.Fatal(err)
	}
	state = state.RepositoryJobCreated(pipeline.StageRepositoryInspect, job.Name, string(requestData)).RunnerCompleted(true)
	return o, source, state, typed, dynamic
}

func cloneStringMap(values map[string]string) map[string]string {
	result := make(map[string]string, len(values))
	for key, value := range values {
		result[key] = value
	}
	return result
}

func backupProjection(annotations map[string]string) map[string]string {
	result := make(map[string]string)
	for key, value := range annotations {
		if strings.HasPrefix(key, "backup.restic.io/last-backup-") || key == lastRestoreValidationAt {
			result[key] = value
		}
	}
	return result
}

func committedRunnerProof(commit repository.Commit, repositoryID, commitHash string, generation uint64) restic.RunnerResult {
	result := restic.RunnerResult{
		SnapshotID: commit.SnapshotID, RepositoryScope: string(commit.RepositoryScope), Namespace: commit.Namespace, PVC: commit.PVC,
		CommitID: commit.CommitID, RepositoryID: repositoryID, CommitSHA256: commitHash, HEADGeneration: generation,
		BackupPipelineID: *commit.BackupPipelineID, AcceptanceMode: commit.AcceptanceMode,
		SnapshotIdentityVersion: commit.SnapshotIdentityVersion, VerificationStatus: commit.Verification.Status,
	}
	if commit.Verification.CompletedAt != nil {
		result.VerificationCompletedAt = string(*commit.Verification.CompletedAt)
		result.LatestSuccessfulVerificationCommitID = commit.CommitID
		result.LatestSuccessfulVerificationCompletedAt = result.VerificationCompletedAt
	}
	return result
}

func TestSettingsFromPVCValidatesRetentionOverrides(t *testing.T) {
	t.Parallel()

	o := &Orchestrator{config: config.Config{DefaultKeepDaily: 7, DefaultKeepWeekly: 4}}
	tests := []struct {
		name        string
		annotations map[string]string
		wantDaily   int
		wantWeekly  int
		wantErr     []string
	}{
		{
			name:        "negative daily",
			annotations: map[string]string{keepDailyAnnotation: "-1"},
			wantErr:     []string{"apps/data", keepDailyAnnotation, "non-negative"},
		},
		{
			name:        "negative weekly",
			annotations: map[string]string{keepWeeklyAnnotation: "-2"},
			wantErr:     []string{"apps/data", keepWeeklyAnnotation, "non-negative"},
		},
		{
			name:        "non-integer daily",
			annotations: map[string]string{keepDailyAnnotation: "seven"},
			wantErr:     []string{"apps/data", keepDailyAnnotation, "integer"},
		},
		{
			name:        "non-integer weekly",
			annotations: map[string]string{keepWeeklyAnnotation: "four"},
			wantErr:     []string{"apps/data", keepWeeklyAnnotation, "integer"},
		},
		{
			name: "all zero",
			annotations: map[string]string{
				keepDailyAnnotation:  "0",
				keepWeeklyAnnotation: "0",
			},
			wantErr: []string{"apps/data", keepDailyAnnotation, keepWeeklyAnnotation, "cannot both resolve to zero"},
		},
		{
			name: "valid overrides take precedence",
			annotations: map[string]string{
				keepDailyAnnotation:  "0",
				keepWeeklyAnnotation: "2",
			},
			wantDaily:  0,
			wantWeekly: 2,
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Name: "data", Namespace: "apps", Annotations: test.annotations,
			}}
			settings, err := o.settingsFromPVC(pvc)
			if len(test.wantErr) != 0 {
				if err == nil {
					t.Fatal("settingsFromPVC returned nil error")
				}
				for _, part := range test.wantErr {
					if !strings.Contains(err.Error(), part) {
						t.Errorf("settingsFromPVC error = %q, want it to contain %q", err, part)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("settingsFromPVC returned error: %v", err)
			}
			if settings.KeepDaily != test.wantDaily || settings.KeepWeekly != test.wantWeekly {
				t.Fatalf("settingsFromPVC retention = (%d, %d), want (%d, %d)", settings.KeepDaily, settings.KeepWeekly, test.wantDaily, test.wantWeekly)
			}
		})
	}
}

func TestReconcileBackupRejectsInvalidRetentionBeforeResourceCreation(t *testing.T) {
	t.Parallel()

	typed := fake.NewSimpleClientset()
	dynamic := newSnapshotDynamicClient()
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamic),
		config: config.Config{
			DefaultSnapshotClass: "snapshots",
			DefaultKeepDaily:     7,
			DefaultKeepWeekly:    4,
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data", Namespace: "apps", Annotations: map[string]string{keepDailyAnnotation: "-1"},
	}}
	state, err := pipeline.Ready(pipeline.Identity{
		SourcePVC: pvc.Name, PipelineID: "pipeline-1", Operation: pipeline.OperationBackup,
	})
	if err != nil {
		t.Fatal(err)
	}

	err = o.reconcileBackup(context.Background(), pvc, state)
	if err == nil || !strings.Contains(err.Error(), keepDailyAnnotation) {
		t.Fatalf("reconcileBackup error = %v, want invalid daily retention", err)
	}
	for _, action := range typed.Actions() {
		if action.GetVerb() == "create" {
			t.Fatalf("invalid retention created typed resource %s", action.GetResource().Resource)
		}
	}
	for _, action := range dynamic.Actions() {
		if action.GetVerb() == "create" {
			t.Fatalf("invalid retention created dynamic resource %s", action.GetResource().Resource)
		}
	}
}

func TestReconcileBackupCreationFailureLeavesRestartAtDurablePhase(t *testing.T) {
	t.Parallel()

	fixture := newBackupDiscoveryFixture(t)
	if err := unstructured.SetNestedField(fixture.snapshot.Object, true, "status", "readyToUse"); err != nil {
		t.Fatal(err)
	}
	inspectRequest := repositorystate.Request{
		Version: repositorystate.RequestVersion, Operation: repositorystate.OperationInspect,
		RepositoryScope: "homelab-primary", Namespace: fixture.source.Namespace, PVC: fixture.source.Name,
		Layout: repository.LayoutV2, PipelineID: fixture.identity.PipelineID,
	}
	inspectJob, err := restic.BuildRepositoryStateJob(restic.RepositoryStateJob{
		RunnerJob: restic.RunnerJob{
			Name: "repository-inspect", Namespace: fixture.source.Namespace, Image: "example.test/runner:v1.0.0",
			TargetPVC: fixture.source.Name,
			Metadata:  kube.MetadataBuilder{}.Build(fixture.identity, pipeline.StageRepositoryInspect, kube.Relationships{RepositoryScope: "homelab-primary"}),
		},
		Request: inspectRequest,
	})
	if err != nil {
		t.Fatal(err)
	}
	inspectJob.UID, inspectJob.Status.Succeeded = "repository-inspect-uid", 1
	inspectResult := fmt.Sprintf(`{"version":1,"stage":"repository-inspect","outcome":"succeeded","repositoryStatus":"initialized","repositoryId":"%s"}`, strings.Repeat("b", 64))
	typed := fake.NewSimpleClientset(
		fixture.source, fixture.secret, inspectJob,
		terminatedRunnerPod("inspect-pod", fixture.source.Namespace, inspectJob.Name, "repository-state", 0, inspectResult),
	)
	typed.PrependReactor("create", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected clone creation failure")
	})
	dynamic := newSnapshotDynamicClient(fixture.snapshot)
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamic),
		config: config.Config{
			DefaultSnapshotClass: "snapshots",
			DefaultKeepDaily:     7,
			DefaultKeepWeekly:    4,
			RepositoryScope:      "homelab-primary",
			ResticImage:          "example.test/runner:v1.0.0",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	state, err := o.detectPipelineState(context.Background(), fixture.source)
	if err != nil {
		t.Fatalf("detect initial snapshot state: %v", err)
	}
	if state.Phase() != pipeline.PhaseSnapshotReady {
		t.Fatalf("initial phase = %q, want snapshot-ready; reasons: %v", state.Phase(), state.Reasons())
	}

	err = o.reconcileBackup(context.Background(), fixture.source, state)
	if err == nil || !strings.Contains(err.Error(), "injected clone creation failure") {
		t.Fatalf("reconcileBackup error = %v, want clone creation failure", err)
	}

	reconstructed, err := o.detectPipelineState(context.Background(), fixture.source)
	if err != nil {
		t.Fatalf("detectPipelineState after creation failure: %v", err)
	}
	if reconstructed.Phase() != pipeline.PhaseSnapshotReady || reconstructed.Artifacts().Snapshot != fixture.snapshot.GetName() || reconstructed.Artifacts().ClonePVC != "" {
		t.Fatalf("restart after creation failure = phase %q artifacts %+v, want original snapshot-only state", reconstructed.Phase(), reconstructed.Artifacts())
	}
	if reconstructed.Artifacts().RepositoryInspectJob != inspectJob.Name {
		t.Fatalf("repository inspection evidence was not preserved: %+v", reconstructed.Artifacts())
	}
	for _, action := range typed.Actions() {
		if action.GetVerb() == "create" && action.GetResource().Resource == "jobs" {
			t.Fatalf("clone creation failure created unexpected runner Job")
		}
		if action.GetVerb() == "delete" {
			t.Fatalf("clone creation failure deleted evidence: %s", action.GetResource().Resource)
		}
	}
}

func TestFailedCandidateNeverTransitionsToLegacyRestore(t *testing.T) {
	t.Parallel()
	for _, exitCode := range []int32{int32(restic.ExitCodeRepositoryExistsEmpty), int32(restic.ExitCodeRepositoryExistsNotEmpty)} {
		exitCode := exitCode
		t.Run(fmt.Sprintf("exit-%d", exitCode), func(t *testing.T) {
			fixture := newBackupDiscoveryFixture(t)
			fixture.backupJob.Status.Failed = 1
			request := repositorystate.Request{
				Version: repositorystate.RequestVersion, Operation: repositorystate.OperationInspect, RepositoryScope: "homelab-primary",
				Namespace: fixture.source.Namespace, PVC: fixture.source.Name, Layout: repository.LayoutV2, PipelineID: fixture.identity.PipelineID,
			}
			inspectJob, err := restic.BuildRepositoryStateJob(restic.RepositoryStateJob{
				RunnerJob: restic.RunnerJob{
					Name: "repository-inspect", Namespace: fixture.source.Namespace, Image: "example.test/runner:v1.0.0", TargetPVC: fixture.source.Name,
					Metadata: kube.MetadataBuilder{}.Build(fixture.identity, pipeline.StageRepositoryInspect, kube.Relationships{RepositoryScope: "homelab-primary"}),
				}, Request: request,
			})
			if err != nil {
				t.Fatal(err)
			}
			inspectJob.UID, inspectJob.Status.Succeeded = "repository-inspect-uid", 1
			inspectResult := fmt.Sprintf(`{"version":1,"stage":"repository-inspect","outcome":"succeeded","repositoryStatus":"initialized","repositoryId":"%s"}`, strings.Repeat("b", 64))
			typed := fake.NewSimpleClientset(
				fixture.source, fixture.clone, fixture.backupJob, fixture.secret, inspectJob,
				terminatedRunnerPod("backup-pod", fixture.source.Namespace, fixture.backupJob.Name, "restic", exitCode, ""),
				terminatedRunnerPod("inspect-pod", fixture.source.Namespace, inspectJob.Name, "repository-state", 0, inspectResult),
			)
			o := &Orchestrator{
				kubeClient: kube.NewClient(typed, newSnapshotDynamicClient(fixture.snapshot)),
				config:     config.Config{DefaultKeepDaily: 7, DefaultKeepWeekly: 4, RepositoryScope: "homelab-primary", ResticImage: "example.test/runner:v1.0.0"},
				logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			state, err := o.detectPipelineState(context.Background(), fixture.source)
			if err != nil {
				t.Fatal(err)
			}
			if state.Phase() != pipeline.PhaseBackupJobCompleted {
				t.Fatalf("phase = %q, want backup-job-completed; reasons: %v", state.Phase(), state.Reasons())
			}
			if err := o.reconcileBackup(context.Background(), fixture.source, state); err == nil || !strings.Contains(err.Error(), "backup job") {
				t.Fatalf("failed candidate result = %v, want failed backup", err)
			}
			updated, err := typed.CoreV1().PersistentVolumeClaims(fixture.source.Namespace).Get(context.Background(), fixture.source.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if updated.Annotations[lastAttemptStatusAnnotation] != attemptFailed {
				t.Fatalf("failed candidate status = %q, want Failed", updated.Annotations[lastAttemptStatusAnnotation])
			}
			for _, action := range typed.Actions() {
				if action.GetVerb() == "create" && action.GetResource().Resource == "jobs" {
					t.Fatal("failed candidate created a restore or other runner Job")
				}
			}
		})
	}
}

func TestRunVerificationJobUsesExactBackupSnapshotID(t *testing.T) {
	t.Parallel()

	client := fake.NewSimpleClientset()
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config:     config.Config{ResticImage: "restic:test", RepositoryScope: "homelab-primary"},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{PipelineID: "20260802t120000.000000000z-0123456789abcdef", SourcePVC: pvc.Name, Operation: pipeline.OperationBackup}
	snapshotID := strings.Repeat("a", 64)
	if err := o.runRestoreVerificationJob(context.Background(), pvc, identity, "kube-snapshot", "clone", snapshotID, "verify-pvc", "verify-job"); err != nil {
		t.Fatalf("runRestoreVerificationJob returned error: %v", err)
	}

	job, err := client.BatchV1().Jobs(pvc.Namespace).Get(context.Background(), "verify-job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := job.Annotations[kube.AnnotationResticSnapshotID]; got != snapshotID {
		t.Fatalf("verification Job snapshot annotation = %q", got)
	}
	for _, env := range job.Spec.Template.Spec.Containers[0].Env {
		if env.Name == "RESTIC_SNAPSHOT_ID" && env.Value == snapshotID {
			return
		}
	}
	t.Fatalf("verification Job does not receive exact Restic snapshot ID")
}

func TestDataAndRepositoryStagesUseSameConfiguredCombinedImage(t *testing.T) {
	t.Parallel()
	const image = "example.test/backup-orchestrator:v1.2.3"
	client := fake.NewSimpleClientset()
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config:     config.Config{ResticImage: image, RepositoryScope: "homelab-primary", ClusterName: "cluster"},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{SourcePVC: pvc.Name, PipelineID: backupTestPipelineID, Operation: pipeline.OperationBackup}
	if err := o.runResticJob(context.Background(), pvc, identity, "snapshot", "clone", "candidate"); err != nil {
		t.Fatal(err)
	}
	request := o.repositoryRequest(identity, pvc.Namespace, repositorystate.OperationInspect)
	if err := o.runRepositoryStateJob(context.Background(), pvc, identity, request, "", "repository-inspect"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"candidate", "repository-inspect"} {
		job, err := client.BatchV1().Jobs(pvc.Namespace).Get(context.Background(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := job.Spec.Template.Spec.Containers[0].Image; got != image {
			t.Errorf("Job %s image = %q, want exact configured combined image %q", name, got, image)
		}
	}
}
