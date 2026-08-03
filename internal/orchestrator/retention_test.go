package orchestrator

import (
	"context"
	"encoding/json"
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
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

const retentionTestCommit = "20260802t120000.000000000z-0123456789abcdef"

func retentionInspection() restic.RunnerResult {
	return restic.RunnerResult{
		RepositoryStatus: repositorystate.StatusCommitted, RepositoryID: strings.Repeat("a", 64),
		CommitID: retentionTestCommit, SnapshotID: strings.Repeat("b", 64), HEADGeneration: 3,
		CommitSHA256: strings.Repeat("c", 64),
	}
}

func retentionTestOrchestrator() *Orchestrator {
	return &Orchestrator{
		config: config.Config{RepositoryScope: "homelab-primary"},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		identitySource: pipeline.IdentitySource{Now: func() time.Time {
			return time.Date(2026, 8, 2, 13, 0, 0, 0, time.UTC)
		}, NewID: func() (string, error) { return "fedcba9876543210", nil }},
	}
}

func TestAutomaticRetentionUsesAcceptedCommitAsDeterministicAction(t *testing.T) {
	o := retentionTestOrchestrator()
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	request, identity, needed, err := o.automaticRetentionRequest(pvc, retentionInspection(), PVCSettings{KeepDaily: 7, KeepWeekly: 4})
	if err != nil || !needed {
		t.Fatalf("automaticRetentionRequest() needed=%t err=%v", needed, err)
	}
	if identity.PipelineID != retentionTestCommit || identity.Operation != pipeline.OperationBackup {
		t.Fatalf("retention identity = %#v", identity)
	}
	if request.Retention == nil || request.Retention.MaintenanceID != repository.MaintenanceID(retentionTestCommit) || request.Retention.Attempt != 1 || request.Retention.PriorAttemptResultSHA256 != nil {
		t.Fatalf("retention request = %#v", request.Retention)
	}
}

func TestAutomaticRetentionRetriesOnlyProjectedFailedAttemptOne(t *testing.T) {
	o := retentionTestOrchestrator()
	hash := strings.Repeat("d", 64)
	inspection := retentionInspection()
	policy := repository.RetentionPolicy{KeepDaily: 5, KeepWeekly: 2}
	inspection.MaintenanceState = repositorystate.MaintenanceTerminalFailed
	inspection.MaintenanceID = repository.MaintenanceID(retentionTestCommit)
	inspection.MaintenanceAttempt = 1
	inspection.RetentionStartedAt = "2026-08-02T12:10:00Z"
	inspection.RetentionCompletedAt = "2026-08-02T12:11:00Z"
	inspection.RetentionPolicy = &policy
	inspection.IntentSHA256 = strings.Repeat("e", 64)
	inspection.RetentionResultSHA256 = hash
	inspection.RetentionStatus = repository.RetentionFailed
	inspection.RetentionError = "prune failed"
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Annotations: map[string]string{
		lastRetentionMaintenanceIDAnnotation: retentionTestCommit,
		lastRetentionCommitAnnotation:        retentionTestCommit,
		lastRetentionAttemptAnnotation:       "1",
		lastRetentionStartedAtAnnotation:     inspection.RetentionStartedAt,
		lastRetentionCompletedAtAnnotation:   inspection.RetentionCompletedAt,
		lastRetentionStatusAnnotation:        string(repository.RetentionFailed),
		lastRetentionIntentSHA256Annotation:  inspection.IntentSHA256,
		lastRetentionErrorAnnotation:         inspection.RetentionError,
	}}}
	request, _, needed, err := o.automaticRetentionRequest(pvc, inspection, PVCSettings{KeepDaily: 99, KeepWeekly: 99})
	if err != nil || !needed {
		t.Fatalf("automaticRetentionRequest() needed=%t err=%v", needed, err)
	}
	if request.Retention.Attempt != 2 || request.Retention.PriorAttemptResultSHA256 == nil || *request.Retention.PriorAttemptResultSHA256 != hash || request.Retention.Policy != policy {
		t.Fatalf("attempt 2 request = %#v", request.Retention)
	}
}

func TestAutomaticRetentionSkipsExactlyProjectedSuccess(t *testing.T) {
	o := retentionTestOrchestrator()
	inspection := retentionInspection()
	policy := repository.RetentionPolicy{KeepDaily: 7, KeepWeekly: 4}
	inspection.MaintenanceState = repositorystate.MaintenanceTerminalSucceeded
	inspection.MaintenanceID = repository.MaintenanceID(retentionTestCommit)
	inspection.MaintenanceAttempt = 1
	inspection.RetentionStartedAt = "2026-08-02T12:10:00Z"
	inspection.RetentionCompletedAt = "2026-08-02T12:11:00Z"
	inspection.RetentionPolicy = &policy
	inspection.IntentSHA256 = strings.Repeat("e", 64)
	inspection.RetentionResultSHA256 = strings.Repeat("f", 64)
	inspection.RetentionStatus = repository.RetentionSucceeded
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Annotations: map[string]string{
		lastRetentionMaintenanceIDAnnotation: retentionTestCommit,
		lastRetentionCommitAnnotation:        retentionTestCommit,
		lastRetentionAttemptAnnotation:       "1",
		lastRetentionStartedAtAnnotation:     inspection.RetentionStartedAt,
		lastRetentionCompletedAtAnnotation:   inspection.RetentionCompletedAt,
		lastRetentionStatusAnnotation:        string(repository.RetentionSucceeded),
		lastRetentionIntentSHA256Annotation:  inspection.IntentSHA256,
	}}}
	_, _, needed, err := o.automaticRetentionRequest(pvc, inspection, PVCSettings{KeepDaily: 7, KeepWeekly: 4})
	if err != nil || needed {
		t.Fatalf("automaticRetentionRequest() needed=%t err=%v", needed, err)
	}
}

func TestAutomaticRetentionDoesNotOverwriteLaterExplicitProjection(t *testing.T) {
	o := retentionTestOrchestrator()
	inspection := retentionInspection()
	policy := repository.RetentionPolicy{KeepDaily: 7, KeepWeekly: 4}
	inspection.MaintenanceState = repositorystate.MaintenanceTerminalSucceeded
	inspection.MaintenanceID = repository.MaintenanceID(retentionTestCommit)
	inspection.MaintenanceAttempt = 1
	inspection.RetentionStartedAt = "2026-08-02T12:10:00Z"
	inspection.RetentionCompletedAt = "2026-08-02T12:11:00Z"
	inspection.RetentionPolicy = &policy
	inspection.IntentSHA256 = strings.Repeat("e", 64)
	inspection.RetentionResultSHA256 = strings.Repeat("f", 64)
	inspection.RetentionStatus = repository.RetentionSucceeded
	explicitID := "20260802t130000.000000000z-fedcba9876543210"
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Annotations: map[string]string{
		lastRetentionMaintenanceIDAnnotation: explicitID,
		lastRetentionCommitAnnotation:        retentionTestCommit,
		lastRetentionAttemptAnnotation:       "1",
		lastRetentionStartedAtAnnotation:     "2026-08-02T13:00:00Z",
		lastRetentionCompletedAtAnnotation:   "2026-08-02T13:01:00Z",
		lastRetentionStatusAnnotation:        string(repository.RetentionSucceeded),
		lastRetentionIntentSHA256Annotation:  strings.Repeat("a", 64),
	}}}
	_, _, needed, err := o.automaticRetentionRequest(pvc, inspection, PVCSettings{KeepDaily: 7, KeepWeekly: 4})
	if err != nil || needed {
		t.Fatalf("automaticRetentionRequest() needed=%t err=%v", needed, err)
	}
}

func TestPersistRetentionResultPreservesBackupAndAttemptAnnotations(t *testing.T) {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", ResourceVersion: "1", Annotations: map[string]string{
		lastBackupCommitAnnotation:  retentionTestCommit,
		lastAttemptStatusAnnotation: attemptSucceeded,
	}}}
	typed := fake.NewSimpleClientset(pvc)
	o := retentionTestOrchestrator()
	o.kubeClient = kube.NewClient(typed, nil)
	policy := repository.RetentionPolicy{KeepDaily: 7, KeepWeekly: 4}
	rediscovered := true
	result := restic.RunnerResult{
		RepositoryStatus: repositorystate.StatusRetentionSucceeded, MaintenanceID: repository.MaintenanceID(retentionTestCommit),
		MaintenanceAttempt: 1, CommitID: retentionTestCommit, RetentionStartedAt: "2026-08-02T12:10:00Z",
		RetentionCompletedAt: "2026-08-02T12:11:00Z", RetentionStatus: repository.RetentionSucceeded,
		IntentSHA256: strings.Repeat("d", 64), RetentionPolicy: &policy, HEADSnapshotRediscovered: &rediscovered,
	}
	updated, err := o.persistRetentionResult(context.Background(), pvc, result)
	if err != nil {
		t.Fatal(err)
	}
	if updated.Annotations[lastBackupCommitAnnotation] != retentionTestCommit || updated.Annotations[lastAttemptStatusAnnotation] != attemptSucceeded {
		t.Fatalf("retention projection changed accepted backup/attempt fields: %#v", updated.Annotations)
	}
	if updated.Annotations[lastRetentionStatusAnnotation] != string(repository.RetentionSucceeded) {
		t.Fatalf("retention projection = %#v", updated.Annotations)
	}
}

func TestFinalizeRetentionJobPreservesTerminalEvidenceWhenProjectionConflicts(t *testing.T) {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Annotations: map[string]string{
		lastRetentionMaintenanceIDAnnotation: retentionTestCommit,
	}}}
	policy := repository.RetentionPolicy{KeepDaily: 7, KeepWeekly: 4}
	request := repositorystate.Request{
		Version: repositorystate.RequestVersion, Operation: repositorystate.OperationRetention,
		RepositoryScope: repository.Scope("homelab-primary"), Namespace: pvc.Namespace, PVC: pvc.Name,
		Layout: repository.LayoutV2, PipelineID: retentionTestCommit,
		Retention: &repositorystate.RetentionInput{
			MaintenanceID: repository.MaintenanceID(retentionTestCommit), Attempt: 1,
			StartedAt: repository.Timestamp("2026-08-02T12:10:00Z"), RepositoryID: strings.Repeat("a", 64),
			HEADGeneration: 3, CommitID: retentionTestCommit, CommitSHA256: strings.Repeat("c", 64),
			SnapshotID: strings.Repeat("b", 64), Policy: policy,
		},
	}
	identity := pipeline.Identity{SourcePVC: pvc.Name, PipelineID: retentionTestCommit, Operation: pipeline.OperationBackup}
	job, err := restic.BuildRepositoryStateJob(restic.RepositoryStateJob{RunnerJob: restic.RunnerJob{
		Name: "retention-job", Namespace: pvc.Namespace, Image: "example.test/runner:v1.2.3", TargetPVC: pvc.Name,
		Metadata: kube.MetadataBuilder{}.Build(identity, pipeline.StageRetention, kube.Relationships{}),
	}, Request: request})
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID(job.Name + "-uid")
	job.Status.Succeeded = 1
	rediscovered := true
	terminal := restic.RunnerResult{
		Version: restic.ProtocolVersion, Stage: pipeline.StageRetention, Outcome: pipeline.OutcomeSucceeded,
		RepositoryScope: "homelab-primary", Namespace: pvc.Namespace, PVC: pvc.Name,
		RepositoryStatus: repositorystate.StatusRetentionSucceeded, RepositoryID: strings.Repeat("a", 64),
		CommitID: retentionTestCommit, SnapshotID: strings.Repeat("b", 64), HEADGeneration: 3, CommitSHA256: strings.Repeat("c", 64),
		BackupPipelineID: retentionTestCommit, AcceptanceMode: repository.AcceptancePipelinePolicy,
		SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1, VerificationStatus: repository.VerificationNotRequired,
		MaintenanceID: repository.MaintenanceID(retentionTestCommit), MaintenanceAttempt: 1,
		RetentionStartedAt: "2026-08-02T12:10:00Z", RetentionPolicy: &policy, IntentSHA256: strings.Repeat("d", 64),
		RetentionStatus: repository.RetentionSucceeded, RetentionCompletedAt: "2026-08-02T12:11:00Z",
		PostHEADGeneration: 3, PostCommitSHA256: strings.Repeat("c", 64), PostSnapshotID: strings.Repeat("b", 64),
		HEADSnapshotRediscovered: &rediscovered,
	}
	message, err := json.Marshal(terminal)
	if err != nil {
		t.Fatal(err)
	}
	pod := terminatedRunnerPod("retention-pod", pvc.Namespace, job.Name, "repository-state", 0, string(message))
	typed := fake.NewSimpleClientset(pvc, job, pod)
	o := retentionTestOrchestrator()
	o.kubeClient = kube.NewClient(typed, nil)
	requestData, err := repositorystate.MarshalRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	state, err := pipeline.Ready(identity)
	if err != nil {
		t.Fatal(err)
	}
	state = state.RepositoryJobCreated(pipeline.StageRetention, job.Name, string(requestData)).RunnerCompleted(true)
	if err := o.finalizeRetentionJob(context.Background(), pvc, state); err == nil || !strings.Contains(err.Error(), "projection needs attention") {
		t.Fatalf("finalizeRetentionJob error = %v, want projection conflict", err)
	}
	if _, err := typed.BatchV1().Jobs(pvc.Namespace).Get(context.Background(), job.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("terminal retention Job was deleted before exact projection: %v", err)
	}
}
