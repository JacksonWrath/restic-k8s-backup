package orchestrator

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func TestActiveWorkIsConservative(t *testing.T) {
	id, _ := run.ParseID("20260804t120000.000000000z-0123456789abcdef")
	workers := []kube.ManagedWorker{{Identity: kube.ManagedIdentity{RunID: id, SourcePVC: "data", Operation: run.OperationBackup}}}
	if !hasActiveWorker("data", workers) {
		t.Fatal("active worker did not block PVC")
	}
}

func TestRunNamespaceActiveWorkerBlocksSamePVCBeforeInspection(t *testing.T) {
	id, _ := run.ParseID("20260804t120000.000000000z-0123456789abcdef")
	identity := kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: "data", Operation: run.OperationBackup}
	job, err := kube.BuildWorkerJob(kube.WorkerSpec{Name: "backup-data-0123456789abcdef", Namespace: "apps", Identity: identity, Image: "example/repo:v1", Args: []string{"backup"}, ActiveDeadline: time.Minute, ClonePVCName: "clone"})
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID("job")
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "apps", Labels: job.Labels, OwnerReferences: []metav1.OwnerReference{{UID: job.UID, Name: job.Name, Kind: "Job", Controller: ptrBool(true)}}}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Labels: map[string]string{run.LabelEnabled: "true"}}}
	client := fake.NewSimpleClientset(job, pod, pvc)
	o := New(kube.NewClient(client, nil), config.Config{ClusterName: "home", Mode: config.ModeNormal, MaxWorkers: 2}, slog.Default())
	if err := o.runNamespace(context.Background(), "apps", ptrInt(1)); err != nil {
		t.Fatal(err)
	}
	jobs, _ := client.BatchV1().Jobs("apps").List(context.Background(), metav1.ListOptions{})
	if len(jobs.Items) != 1 {
		t.Fatalf("active worker allowed new dispatch: %d", len(jobs.Items))
	}
}
func ptrBool(v bool) *bool { return &v }
func ptrInt(v int) *int    { return &v }
func TestRunResourceNamesCarryRunSuffix(t *testing.T) {
	id, _ := run.ParseID("20260804t120000.000000000z-0123456789abcdef")
	if got := resourceName("backup", "data", id); got != "backup-data-0123456789abcdef" {
		t.Fatal(got)
	}
}

func TestBackupPreflightRejectsMalformedMilestonesBeforeDispatch(t *testing.T) {
	o := &Orchestrator{config: config.Config{DefaultKeepDaily: 7, DefaultKeepWeekly: 4, DefaultSnapshotClass: "snap", PruneInterval: time.Hour}, now: time.Now}
	for _, annotations := range []map[string]string{{run.AnnotationLastBackupRun: "20260804t120000.000000000z-0123456789abcdef"}, {run.AnnotationLastRestoreSnapshot: "bad"}, {run.AnnotationForceBackup: "yes"}, {run.AnnotationRetentionKeepDaily: "1x"}, {run.AnnotationSnapshotClass: "INVALID"}} {
		p := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "data", Annotations: annotations}}
		if _, err := o.parseBackupState(p); err == nil {
			t.Fatalf("invalid state accepted: %v", annotations)
		}
	}
}

func TestRunNamespaceReattachesActiveInspectionWithoutCapacityChange(t *testing.T) {
	job, pod, pvc := inspectionFixture(t, "inspect", false, "", "")
	client := fake.NewSimpleClientset(job, pod, pvc)
	o := testOrchestrator(client)
	remaining := 0 // Run has already counted this active inspection.

	if err := o.runNamespace(context.Background(), "apps", &remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("remaining=%d", remaining)
	}
	assertJobCount(t, client, "apps", 1)
}

func TestRunNamespaceRejectsIncompatibleOrDuplicateInspection(t *testing.T) {
	for _, tc := range []struct {
		name           string
		duplicate      bool
		secondTerminal bool
	}{
		{name: "incompatible active job"},
		{name: "duplicate active jobs", duplicate: true},
		{name: "duplicate active and terminal jobs", duplicate: true, secondTerminal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job, pod, pvc := inspectionFixture(t, "inspect", false, "", "")
			objects := []runtime.Object{job, pod, pvc}
			wantJobs := 1
			if tc.duplicate {
				other, otherPod, _ := inspectionFixture(t, "inspect-two", tc.secondTerminal, "", "")
				objects = append(objects, other, otherPod)
				wantJobs = 2
			} else {
				job.Spec.Template.Spec.Containers[0].Image = "other:v1"
			}
			client := fake.NewSimpleClientset(objects...)
			remaining := 1
			o := testOrchestrator(client)
			inspections, err := o.kube.ListManagedInspections(context.Background(), "apps", kube.WorkerSelector{Instance: "home"})
			if err != nil {
				t.Fatal(err)
			}
			if tc.duplicate && len(inspections) != 2 {
				t.Fatalf("inventoried inspections=%d, want 2", len(inspections))
			}
			if err := o.runNamespace(context.Background(), "apps", &remaining); err == nil {
				t.Fatal("unsafe inspection accepted")
			}
			if remaining != 1 {
				t.Fatalf("remaining=%d after rejected inspection", remaining)
			}
			assertJobCount(t, client, "apps", wantJobs)
		})
	}
}

func TestRunNamespaceReplacesStaleTerminalInspectionWhenCapacityExists(t *testing.T) {
	current, _ := run.ParseID("20260804t130000.000000000z-fedcba9876543210")
	job, pod, pvc := inspectionFixture(t, "inspect-stale", true, "", "")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
	client := fake.NewSimpleClientset(job, pod, pvc)
	o := testOrchestrator(client)
	o.ids = fixedIDs()
	remaining := 1

	if err := o.runNamespace(context.Background(), "apps", &remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("remaining=%d", remaining)
	}
	jobs, err := client.BatchV1().Jobs("apps").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 1 || jobs.Items[0].Name == job.Name {
		t.Fatalf("stale inspection was not replaced exactly once: %#v", jobs.Items)
	}
	request, err := inspectionRequestFromJob(&jobs.Items[0])
	if err != nil {
		t.Fatal(err)
	}
	if request.CurrentRunID != current {
		t.Fatalf("replacement request current run=%q, want %q", request.CurrentRunID, current)
	}
}

func TestRunNamespaceConsumesStaleTerminalInspectionWithoutCapacity(t *testing.T) {
	current, _ := run.ParseID("20260804t130000.000000000z-fedcba9876543210")
	job, pod, pvc := inspectionFixture(t, "inspect-stale", true, "", "")
	pvc.Annotations = map[string]string{run.AnnotationCurrentRun: string(current)}
	client := fake.NewSimpleClientset(job, pod, pvc)
	o := testOrchestrator(client)
	remaining := 0

	if err := o.runNamespace(context.Background(), "apps", &remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("remaining=%d", remaining)
	}
	assertJobCount(t, client, "apps", 0)
}

func TestRunNamespaceSharedCapacityDoesNotDispatchSecondNamespace(t *testing.T) {
	job, pod, activePVC := inspectionFixture(t, "inspect-active", false, "", "")
	otherPVC := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "other", Namespace: "other", Labels: map[string]string{run.LabelEnabled: "true"},
	}}
	client := fake.NewSimpleClientset(job, pod, activePVC, otherPVC)
	o := testOrchestrator(client)
	remaining := 0 // The active inspection in apps already owns the only slot.

	if err := o.runNamespace(context.Background(), "apps", &remaining); err != nil {
		t.Fatal(err)
	}
	if err := o.runNamespace(context.Background(), "other", &remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("remaining=%d", remaining)
	}
	assertJobCount(t, client, "other", 0)
}

func inspectionFixture(t *testing.T, name string, terminal bool, requested, current string) (*batchv1.Job, *corev1.Pod, *corev1.PersistentVolumeClaim) {
	t.Helper()
	id, err := run.ParseID("20260804t120000.000000000z-0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	identity := kube.ManagedIdentity{Instance: "home", RunID: id, SourcePVC: "data", Operation: run.OperationBackup}
	ref, err := repository.NewRepositoryRef("home", "apps", "data")
	if err != nil {
		t.Fatal(err)
	}
	request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: id, Operation: run.OperationBackup, Repository: ref, CurrentRunID: run.ID(current), RequestedSnapshotID: requested}
	encoded, err := restic.EncodeInspectionRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	job, err := kube.BuildInspectionJob(kube.InspectionJobSpec{
		Name: name, Namespace: "apps", Identity: identity, Request: request, Image: "example/repo:v1",
		Args: restic.InspectionArgs(),
		Env: []corev1.EnvVar{
			{Name: restic.InspectionRequestEnvironment, Value: encoded},
			{Name: restic.InspectionMountRootEnvironment, Value: kube.NFSMountPath},
		},
		ActiveDeadline: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	job.UID = types.UID(name + "-uid")
	if terminal {
		job.Status.Succeeded = 1
	}
	podLabels := make(map[string]string, len(job.Spec.Template.Labels)+1)
	for key, value := range job.Spec.Template.Labels {
		podLabels[key] = value
	}
	podLabels["job-name"] = name
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: name + "-pod", Namespace: "apps", UID: types.UID(name + "-pod-uid"), Labels: podLabels,
		OwnerReferences: []metav1.OwnerReference{{UID: job.UID, Name: name, Kind: "Job", Controller: ptrBool(true)}},
	}, Spec: job.Spec.Template.Spec, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if terminal {
		pod.Status.Phase = corev1.PodSucceeded
		result := repository.InspectionResult{Version: repository.InspectionVersion, RunID: id, Operation: run.OperationBackup, Repository: ref, Status: repository.InspectionRepositoryAbsent}
		message, err := repository.EncodeInspectionResult(result)
		if err != nil {
			t.Fatal(err)
		}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: kube.WorkerContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: string(message)}}}}
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Labels: map[string]string{run.LabelEnabled: "true"}}}
	return job, pod, pvc
}

func testOrchestrator(client *fake.Clientset) *Orchestrator {
	return New(kube.NewClient(client, nil), config.Config{
		ClusterName: "home", Mode: config.ModeNormal, MaxWorkers: 1,
		DefaultKeepDaily: 7, DefaultKeepWeekly: 4, DefaultSnapshotClass: "snap",
		BackupInterval: time.Hour, PruneInterval: time.Hour, WorkerActiveDeadline: time.Minute,
		ResticImage: "example/repo:v1",
	}, slog.Default())
}

func fixedIDs() run.IDSource {
	return run.IDSource{
		Now:   func() time.Time { return time.Date(2026, 8, 4, 14, 0, 0, 0, time.UTC) },
		NewID: func() (string, error) { return "1111111111111111", nil },
	}
}

func assertJobCount(t *testing.T, client *fake.Clientset, namespace string, want int) {
	t.Helper()
	jobs, err := client.BatchV1().Jobs(namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != want {
		t.Fatalf("jobs=%d, want %d", len(jobs.Items), want)
	}
}
