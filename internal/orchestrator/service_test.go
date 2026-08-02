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
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestRunWithNoWorkDoesNotReadSourcePassword(t *testing.T) {
	t.Parallel()

	typed := fake.NewSimpleClientset()
	typed.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("source password must not be read")
	})
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient()),
		config: config.Config{
			Namespace: "apps", ResticSecretNamespace: "controller", ResticSecretName: "source", ResticSecretKey: "password",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := o.Run(context.Background()); err != nil {
		t.Fatalf("Run returned error for idle scope: %v", err)
	}
	assertNoRunnerPrerequisiteActions(t, typed.Actions())
}

func TestRunCleanupOnlyDoesNotReconcileRunnerPrerequisites(t *testing.T) {
	t.Parallel()

	fixture := newBackupDiscoveryFixture(t)
	fixture.source.Labels = map[string]string{backupEnabledLabel: "true"}
	fixture.source.Annotations = successfulBackupFinalization(fixture.identity.PipelineID, "abc123")
	typed := fake.NewSimpleClientset(fixture.source)
	dynamic := newSnapshotDynamicClient(fixture.snapshot)
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamic),
		config: config.Config{
			Namespace: fixture.source.Namespace, ResticSecretNamespace: "controller", ResticSecretName: "missing", ResticSecretKey: "password",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := o.Run(context.Background()); err != nil {
		t.Fatalf("cleanup-only Run returned error: %v", err)
	}
	assertNoRunnerPrerequisiteActions(t, typed.Actions())
	deletedSnapshot := false
	for _, action := range dynamic.Actions() {
		if action.GetVerb() == "delete" && action.GetResource().Resource == "volumesnapshots" {
			deletedSnapshot = true
		}
	}
	if !deletedSnapshot {
		t.Fatal("cleanup-only Run did not delete the remaining VolumeSnapshot")
	}
}

func TestRunNeedsAttentionDoesNotReconcileRunnerPrerequisites(t *testing.T) {
	t.Parallel()

	fixture := newBackupDiscoveryFixture(t)
	fixture.source.Labels = map[string]string{backupEnabledLabel: "true"}
	if err := unstructured.SetNestedField(fixture.snapshot.Object, "other-pvc", "spec", "source", "persistentVolumeClaimName"); err != nil {
		t.Fatal(err)
	}
	typed := fake.NewSimpleClientset(fixture.source)
	dynamic := newSnapshotDynamicClient(fixture.snapshot)
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamic),
		config: config.Config{
			Namespace: fixture.source.Namespace, ResticSecretNamespace: "controller", ResticSecretName: "missing", ResticSecretKey: "password",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	err := o.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "needs attention") {
		t.Fatalf("Run error = %v, want needs-attention result", err)
	}
	assertNoRunnerPrerequisiteActions(t, typed.Actions())
	assertNoMutations(t, dynamic.Actions())
}

func TestRunRestoreOnlyFilteredWorkDoesNotReconcileRunnerPrerequisites(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "data", Namespace: "apps", Labels: map[string]string{backupEnabledLabel: "true"},
		Annotations: map[string]string{lastBackupAtAnnotation: "2026-08-01T12:00:00Z"},
	}}
	typed := fake.NewSimpleClientset(pvc)
	o := &Orchestrator{
		kubeClient: kube.NewClient(typed, newSnapshotDynamicClient()),
		config: config.Config{
			Namespace: "apps", RestoreOnly: true, ResticSecretNamespace: "controller", ResticSecretName: "missing", ResticSecretKey: "password",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := o.Run(context.Background()); err != nil {
		t.Fatalf("restore-only filtered Run returned error: %v", err)
	}
	assertNoRunnerPrerequisiteActions(t, typed.Actions())
}

func TestEnsureRunnerPrerequisitesForReadyBackupAndRestore(t *testing.T) {
	t.Parallel()

	for _, operation := range []pipeline.Operation{pipeline.OperationBackup, pipeline.OperationRestore} {
		operation := operation
		t.Run(string(operation), func(t *testing.T) {
			t.Parallel()
			sourceSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "source", Namespace: "controller"}, Data: map[string][]byte{"password": []byte("secret")}}
			typed := fake.NewSimpleClientset(sourceSecret)
			o := &Orchestrator{
				kubeClient: kube.NewClient(typed, nil),
				config: config.Config{
					ResticSecretNamespace: "controller", ResticSecretName: "source", ResticSecretKey: "password",
					NFSServer: "nfs.internal", NFSPath: "/exports/restic", NFSCSIDriver: "nfs.csi.k8s.io",
				},
				logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			state, err := pipeline.Ready(pipeline.Identity{SourcePVC: "data", PipelineID: "pipeline", Operation: operation})
			if err != nil {
				t.Fatal(err)
			}
			work := []pipelineWork{{pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}, state: state}}
			if err := o.ensureRunnerPrerequisites(context.Background(), work); err != nil {
				t.Fatalf("ensureRunnerPrerequisites returned error: %v", err)
			}
			if _, err := typed.CoreV1().Secrets("apps").Get(context.Background(), kube.RunnerCredentialSecretName, metav1.GetOptions{}); err != nil {
				t.Fatalf("runner credential was not reconciled: %v", err)
			}
			if _, err := typed.CoreV1().PersistentVolumeClaims("apps").Get(context.Background(), kube.NFSClaimName, metav1.GetOptions{}); err != nil {
				t.Fatalf("NFS PVC was not reconciled: %v", err)
			}
			if _, err := typed.CoreV1().PersistentVolumes().Get(context.Background(), kube.NFSPVName("apps"), metav1.GetOptions{}); err != nil {
				t.Fatalf("NFS PV was not reconciled: %v", err)
			}
		})
	}
}

func assertNoRunnerPrerequisiteActions(t *testing.T, actions []k8stesting.Action) {
	t.Helper()
	for _, action := range actions {
		resource := action.GetResource().Resource
		if resource == "secrets" && (action.GetVerb() == "get" || action.GetVerb() == "create" || action.GetVerb() == "update") {
			t.Fatalf("runner credential prerequisite action occurred: %s %s", action.GetVerb(), resource)
		}
		if (resource == "persistentvolumes" || resource == "persistentvolumeclaims") && (action.GetVerb() == "create" || action.GetVerb() == "update") {
			t.Fatalf("NFS prerequisite action occurred: %s %s", action.GetVerb(), resource)
		}
	}
}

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
	job := buildDiscoveryRunner(t, identity, pipeline.StageRestore, kube.Relationships{SnapshotName: "abc123"}, []corev1.VolumeMount{
		{Name: "target-data", MountPath: "/target"}, restic.NFSVolumeMount(),
	}, []corev1.Volume{
		restic.PVCVolume("target-data", pvc.Name, false), restic.NFSVolume(kube.NFSClaimName),
	}, "restic", "abc123")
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

func terminatedRunnerPod(name, namespace, jobName, containerName string, exitCode int32, message string) *corev1.Pod {
	controller := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: namespace, UID: types.UID(name + "-uid"), Labels: map[string]string{"job-name": jobName},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: jobName, UID: types.UID(jobName + "-uid"), Controller: &controller}},
		},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name: containerName,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: exitCode,
				Message:  message,
			}},
		}}},
	}
}

func TestListBackupPVCsAcrossNamespacesSkipsForbidden(t *testing.T) {
	t.Parallel()

	client := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "allowed-a"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "blocked"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "allowed-b"}},
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-a",
				Namespace: "allowed-a",
				Labels:    map[string]string{backupEnabledLabel: "true"},
			},
		},
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-b",
				Namespace: "allowed-b",
				Labels:    map[string]string{backupEnabledLabel: "true"},
			},
		},
	)

	client.PrependReactor("list", "persistentvolumeclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetNamespace() != "blocked" {
			return false, nil, nil
		}
		return true, nil, apierrors.NewForbidden(
			schema.GroupResource{Group: "", Resource: "persistentvolumeclaims"},
			"",
			nil,
		)
	})

	orchestrator := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config: config.Config{
			Namespace: "",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	pvcs, err := orchestrator.listBackupPVCsInNamespaces(context.Background(), []string{"allowed-a", "blocked", "allowed-b"})
	if err != nil {
		t.Fatalf("listBackupPVCsInNamespaces returned error: %v", err)
	}

	if len(pvcs.Items) != 2 {
		t.Fatalf("expected 2 PVCs, got %d", len(pvcs.Items))
	}

	got := map[string]bool{}
	for _, pvc := range pvcs.Items {
		got[pvc.Namespace+"/"+pvc.Name] = true
	}

	for _, key := range []string{"allowed-a/pvc-a", "allowed-b/pvc-b"} {
		if !got[key] {
			t.Fatalf("expected PVC %s to be returned", key)
		}
	}
}

func TestListTargetNamespacesSingleNamespace(t *testing.T) {
	t.Parallel()

	orchestrator := &Orchestrator{
		config: config.Config{
			Namespace: "app-space",
		},
	}

	namespaces, err := orchestrator.listTargetNamespaces(context.Background())
	if err != nil {
		t.Fatalf("listTargetNamespaces returned error: %v", err)
	}

	if len(namespaces) != 1 || namespaces[0] != "app-space" {
		t.Fatalf("expected only app-space, got %v", namespaces)
	}
}

func TestRunDryRunDoesNotLoadResticPassword(t *testing.T) {
	t.Parallel()

	client := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps"}},
	)
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config: config.Config{
			Namespace: "apps",
			DryRun:    true,
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := o.Run(context.Background()); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	for _, action := range client.Actions() {
		if action.GetResource().Resource == "secrets" {
			t.Fatalf("dry-run unexpectedly accessed Secrets: %s %s", action.GetVerb(), action.GetResource().Resource)
		}
	}
}

func TestRunRestoreJobRejectsInvalidSelector(t *testing.T) {
	t.Parallel()

	o := &Orchestrator{}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps"}}
	if err := o.runRestoreJob(context.Background(), pvc, pipeline.Identity{}, `latest"; touch /tmp/injected`, "restore-data"); err == nil || !strings.Contains(err.Error(), "invalid "+restoreTriggerAnnotation) {
		t.Fatalf("runRestoreJob error = %v, want invalid restore selector", err)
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

func TestResticRepositoryPathUsesNFSShareRoot(t *testing.T) {
	t.Parallel()

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "app"},
	}

	if got, want := resticRepositoryPath(pvc), "/mnt/restic-nfs/app-data"; got != want {
		t.Errorf("resticRepositoryPath() = %q, want %q", got, want)
	}
}

func TestEnsureReuseAndExplicitCleanupNFSVolumes(t *testing.T) {
	t.Parallel()

	client := fake.NewSimpleClientset()
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, nil),
		config: config.Config{
			NFSServer:    "nfs-server.internal",
			NFSPath:      "/exports/restic",
			NFSSubpath:   "app-subpath",
			NFSCSIDriver: "nfs.csi.k8s.io",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	targetNS := []string{"target-ns-1", "target-ns-2"}
	if err := o.ensureNFSVolumesForNamespaces(context.Background(), targetNS); err != nil {
		t.Fatalf("ensureNFSVolumesForNamespaces returned error: %v", err)
	}
	if err := o.ensureNFSVolumesForNamespaces(context.Background(), targetNS); err != nil {
		t.Fatalf("ensureNFSVolumesForNamespaces retry returned error: %v", err)
	}

	pvList, err := client.CoreV1().PersistentVolumes().List(context.Background(), metav1.ListOptions{})
	if err != nil || len(pvList.Items) != 2 {
		t.Fatalf("expected 2 PVs created, got %d (err: %v)", len(pvList.Items), err)
	}

	for _, pv := range pvList.Items {
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != "nfs.csi.k8s.io" {
			t.Errorf("expected CSI driver nfs.csi.k8s.io on PV %s", pv.Name)
		}
		if pv.Spec.CSI.VolumeAttributes["server"] != "nfs-server.internal" || pv.Spec.CSI.VolumeAttributes["share"] != "/exports/restic/app-subpath" {
			t.Errorf("unexpected volume attributes on PV %s: %v", pv.Name, pv.Spec.CSI.VolumeAttributes)
		}
	}

	for _, namespace := range targetNS {
		pv, pvc, err := kube.BuildNFSResources(o.nfsInfrastructureSpec(namespace))
		if err != nil {
			t.Fatalf("BuildNFSResources returned error: %v", err)
		}
		activePod, err := o.kubeClient.CleanupNFSResources(context.Background(), pv, pvc)
		if err != nil {
			t.Fatalf("CleanupNFSResources returned error: %v", err)
		}
		if activePod != "" {
			t.Fatalf("CleanupNFSResources found unexpected active pod %q", activePod)
		}
	}

	pvListAfter, err := client.CoreV1().PersistentVolumes().List(context.Background(), metav1.ListOptions{})
	if err != nil || len(pvListAfter.Items) != 0 {
		t.Fatalf("expected 0 PVs remaining after cleanup, got %d", len(pvListAfter.Items))
	}
}

func TestCleanupAllManagedResources(t *testing.T) {
	t.Parallel()

	nfsPV, nfsPVC, err := kube.BuildNFSResources(kube.NFSInfrastructureSpec{
		Namespace: "ns-1",
		Server:    "nfs.internal",
		Share:     "/exports/restic",
		CSIDriver: "nfs.csi.k8s.io",
	})
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-1"}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name:      kube.RunnerCredentialSecretName,
			Namespace: "ns-1",
			Labels: map[string]string{
				managedByLabel: managedByValue,
				stageLabel:     string(pipeline.StageCredentials),
			},
		}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "source-password", Namespace: "ns-1"}},
		nfsPV,
		&corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "unmanaged-pv",
				Labels: map[string]string{"other-label": "value"},
			},
		},
		nfsPVC,
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "unmanaged-pvc",
				Namespace: "ns-1",
				Labels:    map[string]string{"other-label": "value"},
			},
		},
	)

	dynamicClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}: "VolumeSnapshotList",
	})
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, dynamicClient),
		config: config.Config{
			Namespace:               "ns-1",
			CleanupManagedResources: true,
			NFSServer:               "nfs.internal",
			NFSPath:                 "/exports/restic",
			NFSCSIDriver:            "nfs.csi.k8s.io",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := o.cleanupAllManagedResources(context.Background()); err != nil {
		t.Fatalf("cleanupAllManagedResources returned error: %v", err)
	}

	pvs, err := client.CoreV1().PersistentVolumes().List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list PVs returned error: %v", err)
	}
	if len(pvs.Items) != 1 || pvs.Items[0].Name != "unmanaged-pv" {
		t.Fatalf("expected only unmanaged-pv remaining, got %v", pvs.Items)
	}

	pvcs, err := client.CoreV1().PersistentVolumeClaims("ns-1").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list PVCs returned error: %v", err)
	}
	if len(pvcs.Items) != 1 || pvcs.Items[0].Name != "unmanaged-pvc" {
		t.Fatalf("expected only unmanaged-pvc remaining, got %v", pvcs.Items)
	}
	secrets, err := client.CoreV1().Secrets("ns-1").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list Secrets returned error: %v", err)
	}
	if len(secrets.Items) != 1 || secrets.Items[0].Name != "source-password" {
		t.Fatalf("expected only source-password Secret remaining, got %v", secrets.Items)
	}
}

func TestCleanupAllManagedResourcesPreservesNFSWithoutConfiguration(t *testing.T) {
	t.Parallel()

	nfsPV, nfsPVC, err := kube.BuildNFSResources(kube.NFSInfrastructureSpec{
		Namespace: "ns-1",
		Server:    "nfs.internal",
		Share:     "/exports/restic",
		CSIDriver: "nfs.csi.k8s.io",
	})
	if err != nil {
		t.Fatal(err)
	}
	pipelinePVC := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name:      "backup-clone-data",
		Namespace: "ns-1",
		Labels: map[string]string{
			managedByLabel: managedByValue,
			stageLabel:     string(pipeline.StageClone),
		},
	}}
	client := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-1"}},
		nfsPV,
		nfsPVC,
		pipelinePVC,
	)
	dynamicClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}: "VolumeSnapshotList",
	})
	o := &Orchestrator{
		kubeClient: kube.NewClient(client, dynamicClient),
		config: config.Config{
			Namespace:               "ns-1",
			CleanupManagedResources: true,
			NFSSubpath:              "subpath-without-base-path",
			NFSCSIDriver:            "nfs.csi.k8s.io",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	err = o.cleanupAllManagedResources(context.Background())
	if err == nil || !strings.Contains(err.Error(), "cleanup configuration is insufficient") || !strings.Contains(err.Error(), "--nfs-path is required") {
		t.Fatalf("cleanupAllManagedResources error = %v, want actionable missing NFS configuration", err)
	}
	if _, getErr := client.CoreV1().PersistentVolumeClaims("ns-1").Get(context.Background(), pipelinePVC.Name, metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
		t.Fatalf("independently validated pipeline PVC cleanup error = %v, want not found", getErr)
	}
	if _, getErr := client.CoreV1().PersistentVolumes().Get(context.Background(), nfsPV.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("NFS PV was not preserved: %v", getErr)
	}
	if _, getErr := client.CoreV1().PersistentVolumeClaims("ns-1").Get(context.Background(), nfsPVC.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("NFS PVC was not preserved: %v", getErr)
	}
}

func TestCleanupAllManagedResourcesTimesOutOnStuckPodAndStopsDependentDeletion(t *testing.T) {
	t.Parallel()

	job := managedCleanupJob("stuck-job")
	pod := terminatedRunnerPod("stuck-pod", job.Namespace, job.Name, "restic", 0, "")
	pvc := managedCleanupPVC("derived-pvc")
	typed := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: job.Namespace}},
		job,
		pod,
		pvc,
	)
	// Simulate an API server accepting deletion while a finalizer keeps the Pod
	// visible indefinitely.
	typed.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})
	o := managedCleanupOrchestrator(typed, 40*time.Millisecond)

	started := time.Now()
	err := o.cleanupAllManagedResources(context.Background())
	if err == nil || !strings.Contains(err.Error(), "exceeded its 40ms deadline") || !strings.Contains(err.Error(), job.Name) {
		t.Fatalf("cleanupAllManagedResources error = %v, want actionable bounded timeout for %s", err, job.Name)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("cleanup exceeded bounded test window: %s", elapsed)
	}
	if _, getErr := typed.BatchV1().Jobs(job.Namespace).Get(context.Background(), job.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("Job evidence was deleted while its Pod remained: %v", getErr)
	}
	if _, getErr := typed.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("stuck Pod is no longer inspectable: %v", getErr)
	}
	if _, getErr := typed.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("dependent PVC was deleted after runner timeout: %v", getErr)
	}
}

func TestCleanupAllManagedResourcesInventoryFailureCausesNoMutation(t *testing.T) {
	t.Parallel()

	job := managedCleanupJob("preserved-job")
	pod := terminatedRunnerPod("preserved-pod", job.Namespace, job.Name, "restic", 0, "")
	typed := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: job.Namespace}},
		job,
		pod,
	)
	typed.PrependReactor("list", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "persistentvolumeclaims"}, "", errors.New("denied"))
	})
	o := managedCleanupOrchestrator(typed, time.Second)
	actionStart := len(typed.Actions())

	err := o.cleanupAllManagedResources(context.Background())
	if err == nil || !strings.Contains(err.Error(), "preflight managed cleanup inventory") || !strings.Contains(err.Error(), "list managed PVCs") {
		t.Fatalf("cleanupAllManagedResources error = %v, want inventory failure", err)
	}
	for _, action := range typed.Actions()[actionStart:] {
		if action.GetVerb() == "delete" {
			t.Fatalf("cleanup mutated resources after failed inventory: %#v", typed.Actions()[actionStart:])
		}
	}
}

func TestCleanupAllManagedResourcesJoinsIndependentRunnerErrors(t *testing.T) {
	t.Parallel()

	jobA := managedCleanupJob("job-a")
	jobB := managedCleanupJob("job-b")
	podA := terminatedRunnerPod("pod-a", jobA.Namespace, jobA.Name, "restic", 0, "")
	podB := terminatedRunnerPod("pod-b", jobB.Namespace, jobB.Name, "restic", 0, "")
	pvc := managedCleanupPVC("derived-pvc")
	typed := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: jobA.Namespace}},
		jobA,
		jobB,
		podA,
		podB,
		pvc,
	)
	typed.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		name := action.(k8stesting.DeleteAction).GetName()
		return true, nil, fmt.Errorf("injected deletion failure for %s", name)
	})
	o := managedCleanupOrchestrator(typed, time.Second)

	err := o.cleanupAllManagedResources(context.Background())
	if err == nil || !strings.Contains(err.Error(), jobA.Name) || !strings.Contains(err.Error(), jobB.Name) || !strings.Contains(err.Error(), "later cleanup phases were preserved") {
		t.Fatalf("cleanupAllManagedResources error = %v, want joined runner errors and dependency stop", err)
	}
	if _, getErr := typed.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(context.Background(), pvc.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("dependent PVC was deleted after runner cleanup errors: %v", getErr)
	}
}

func TestCleanupAllManagedResourcesHonorsCancellationWithoutBackgroundEscape(t *testing.T) {
	t.Parallel()

	job := managedCleanupJob("cancel-job")
	pod := terminatedRunnerPod("cancel-pod", job.Namespace, job.Name, "restic", 0, "")
	typed := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: job.Namespace}},
		job,
		pod,
	)
	deleteStarted := make(chan struct{})
	typed.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		close(deleteStarted)
		return true, nil, nil
	})
	o := managedCleanupOrchestrator(typed, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-deleteStarted
		cancel()
	}()

	err := o.cleanupAllManagedResources(ctx)
	if err == nil || !strings.Contains(err.Error(), "cleanup was canceled") {
		t.Fatalf("cleanupAllManagedResources error = %v, want cancellation", err)
	}
	if _, getErr := typed.BatchV1().Jobs(job.Namespace).Get(context.Background(), job.Name, metav1.GetOptions{}); getErr != nil {
		t.Fatalf("Job evidence was deleted after cancellation: %v", getErr)
	}
}

func managedCleanupJob(name string) *batchv1.Job {
	return &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: "ns-1", UID: types.UID(name + "-uid"),
		Labels: map[string]string{managedByLabel: managedByValue, stageLabel: string(pipeline.StageBackup)},
	}}
}

func managedCleanupPVC(name string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: "ns-1",
		Labels: map[string]string{managedByLabel: managedByValue, stageLabel: string(pipeline.StageClone)},
	}}
}

func managedCleanupOrchestrator(typed *fake.Clientset, timeout time.Duration) *Orchestrator {
	dynamicClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}: "VolumeSnapshotList",
	})
	return &Orchestrator{
		kubeClient: kube.NewClient(typed, dynamicClient),
		config: config.Config{
			Namespace:               "ns-1",
			CleanupManagedResources: true,
			CleanupTimeout:          timeout,
			NFSServer:               "nfs.internal",
			NFSPath:                 "/exports/restic",
			NFSCSIDriver:            "nfs.csi.k8s.io",
		},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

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

func newUIDAssigningClient(objects ...runtime.Object) *fake.Clientset {
	client := fake.NewSimpleClientset(objects...)
	client.PrependReactor("create", "jobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(k8stesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		job, ok := create.GetObject().(*batchv1.Job)
		if ok && job.UID == "" {
			job.UID = types.UID(job.Name + "-uid")
		}
		return false, nil, nil
	})
	return client
}
