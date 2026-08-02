package orchestrator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestReconcileCompletedBackupPreservesEvidenceWhenFinalizationFails(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "backup", Namespace: pvc.Namespace, UID: types.UID("backup-uid")}}
	client := fake.NewSimpleClientset(pvc, job, terminatedRunnerPod(
		"backup-pod", pvc.Namespace, "backup", "restic", 0,
		`{"version":1,"stage":"backup","outcome":"succeeded","snapshotId":"abc123"}`,
	))
	client.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected patch failure")
	})
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config:     config.Config{CurrentJobName: "orchestrator-run-1"},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	state, err := pipeline.Ready(pipeline.Identity{SourcePVC: pvc.Name, PipelineID: "pipeline-1", Operation: pipeline.OperationBackup})
	if err != nil {
		t.Fatal(err)
	}
	state = state.SnapshotCreated("snapshot")
	state = state.CloneCreated("clone")
	state = state.BackupJobCreated("backup")
	state = state.RunnerCompleted(true)

	err = o.reconcilePVC(context.Background(), pvc, state)
	if err == nil || !strings.Contains(err.Error(), "persist backup success before cleanup") {
		t.Fatalf("reconcilePVC() error = %v, want durable finalization failure", err)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() == "delete" {
			t.Fatalf("completed evidence was deleted after failed finalization: %s %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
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
	typed := fake.NewSimpleClientset(fixture.source)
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
}

func TestRunVerificationJobUsesExactBackupSnapshotID(t *testing.T) {
	t.Parallel()

	client := fake.NewSimpleClientset()
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config:     config.Config{ResticImage: "restic:test"},
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	identity := pipeline.Identity{PipelineID: "pipeline-1", SourcePVC: pvc.Name, Operation: pipeline.OperationBackup}
	if err := o.runRestoreVerificationJob(context.Background(), pvc, identity, "kube-snapshot", "clone", "restic-snapshot-id", "verify-pvc", "verify-job"); err != nil {
		t.Fatalf("runRestoreVerificationJob returned error: %v", err)
	}

	job, err := client.BatchV1().Jobs(pvc.Namespace).Get(context.Background(), "verify-job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := job.Annotations[kube.AnnotationResticSnapshotID]; got != "restic-snapshot-id" {
		t.Fatalf("verification Job snapshot annotation = %q", got)
	}
	for _, env := range job.Spec.Template.Spec.Containers[0].Env {
		if env.Name == "RESTIC_SNAPSHOT_ID" && env.Value == "restic-snapshot-id" {
			return
		}
	}
	t.Fatalf("verification Job does not receive exact Restic snapshot ID")
}
