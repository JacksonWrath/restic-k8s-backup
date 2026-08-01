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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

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
	if !work[0].state.ActiveRunner() || work[0].state.BackupJobName() != fixture.backupJob.Name {
		t.Fatalf("attached state phase=%q job=%q", work[0].state.Phase(), work[0].state.BackupJobName())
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
