package orchestrator

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func capacityFailureResponse(job *batchv1.Job) (bool, bool, string, error) {
	id := run.ID(job.Labels[run.LabelRunID])
	switch job.Spec.Template.Spec.Containers[0].Args[0] {
	case restic.InspectionCommand:
		if job.Labels[run.LabelOperation] == string(run.OperationBackup) {
			return true, true, absentInspectionMessage(job), nil
		}
		result := restoreInspectionResult(repository.InspectionRepositoryReadable, restoreLookup(restoreSnapshotNewest), "", repository.InspectionLookup{})
		result.RunID = id
		msg, err := repository.EncodeInspectionResult(result)
		return true, true, string(msg), err
	case "restore":
		result := restoreResult(id, false)
		result.ErrorCode, result.Error = run.RestoreTargetENOSPC, "restore target exhausted"
		msg, err := run.Encode(result)
		return true, false, string(msg), err
	default:
		return true, false, capacityResult(id, false), nil
	}
}

func TestCapacityAbnormalExitPreservesWorker(t *testing.T) {
	for _, want := range [][]string{
		{restic.InspectionCommand, "backup"},
		{restic.InspectionCommand, "backup", restic.VerifyRetryCommand},
		{restic.InspectionCommand, "restore"},
	} {
		// Only the final worker exits abnormally. Reaching a continuation
		// requires a genuine shortfall on the first attempt.
		command := want[len(want)-1]
		t.Run(command, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			p := enabledPVC("apps", "data")
			p.Annotations = map[string]string{run.AnnotationRestoreCapacity: "8Mi"}
			if command == "restore" {
				p.Annotations[run.AnnotationRestoreAllowNonEmpty] = "true"
			}
			c := fake.NewSimpleClientset(p)
			if command == "backup" {
				addDueSibling(t, c)
			}
			dynamic := newDynamicClient()
			markSnapshotsReady(dynamic)
			markPVCsBound(c)
			var commands []string
			var failed *batchv1.Job
			var pod *corev1.Pod
			installControlledWorkSetJobsWithCreated(t, c, capacityFailureResponse, func(job *batchv1.Job) {
				cmd := job.Spec.Template.Spec.Containers[0].Args[0]
				commands = append(commands, cmd)
				if cmd != command {
					return
				}
				pods := corev1.SchemeGroupVersion.WithResource("pods")
				obj, err := c.Tracker().Get(pods, p.Namespace, job.Name+"-pod")
				if err != nil {
					t.Error(err)
					return
				}
				failed = job
				pod = obj.(*corev1.Pod)
				exit := pod.Status.ContainerStatuses[0].State.Terminated
				exit.ExitCode, exit.Reason = 137, "Error"
				if err := c.Tracker().Update(pods, pod, p.Namespace); err != nil {
					t.Error(err)
				}
			})

			var logs strings.Builder
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			wantConfirmed := 0
			if command == restic.VerifyRetryCommand {
				wantConfirmed = 1
			}
			for attempt := range 2 {
				o := testOrchestratorWithDynamic(c, dynamic)
				o.config.MaxWorkers = 1
				o.config.VerificationInterval = time.Hour
				o.config.RecordBackupProblems = true
				o.pollInterval = time.Millisecond
				if command == "restore" {
					o.config.Mode = config.ModeRestoreOnly
				}
				o.logger = logger
				err := runCapturedWorkSet(ctx, o, p.Namespace)
				if command == "backup" {
					checkBackupDispatch(t, c, "other", false)
				}
				if err == nil || ctx.Err() != nil || !strings.Contains(err.Error(), "contradictory") || failed == nil || !sameStrings(commands, want) {
					t.Fatalf("attempt %d: commands %v, expected %v and a contradictory result, got %v", attempt, commands, want, err)
				}
				if got := strings.Count(logs.String(), `"msg":"restore target exhausted"`); got != wantConfirmed {
					t.Errorf("attempt %d: logged %d confirmed shortfalls, want %d", attempt, got, wantConfirmed)
				}
				job, err := c.BatchV1().Jobs(p.Namespace).Get(ctx, failed.Name, metav1.GetOptions{})
				if err != nil || job.UID != failed.UID {
					t.Fatalf("lost failed Job: %v", err)
				}
				got, err := c.CoreV1().Pods(p.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
				if err != nil || got.UID != pod.UID || len(got.Status.ContainerStatuses) != 1 || got.Status.ContainerStatuses[0].State.Terminated == nil ||
					*got.Status.ContainerStatuses[0].State.Terminated != *pod.Status.ContainerStatuses[0].State.Terminated {
					t.Fatalf("lost termination evidence: %v", err)
				}
				source := pvcForTest(t, c)
				a := source.Annotations
				if command == "restore" {
					if _, consent := a[run.AnnotationRestoreAllowNonEmpty]; consent || a[run.AnnotationRestoreCapacityProblem] != "" ||
						a[run.AnnotationLastRestoreSnapshot] != "" || a[run.AnnotationLastRestoreCompletedAt] != "" {
						t.Fatalf("unexpected restore state after consumed consent: %v", a)
					}
					continue
				}
				id := run.ID(job.Labels[run.LabelRunID])
				assertProblems(t, source, id, run.ProblemWorkerResultFailed)
				if a[run.AnnotationLastVerificationCompletedAt] != "" || a[run.AnnotationLastPruneCompletedAt] != "" {
					t.Fatalf("advanced component milestones: %v", a)
				}
				scratch := "verify"
				if command == "backup" {
					if a[run.AnnotationCurrentRun] != string(id) || a[run.AnnotationLastBackupRun] != "" || a[run.AnnotationLastBackupCompletedAt] != "" ||
						a[run.AnnotationVerificationRetry] != "" || a[run.AnnotationVerificationCapacityWarning] != "" {
						t.Fatalf("consumed first result: %v", a)
					}
				} else {
					scratch = "verify-more"
					var r verificationRetry
					if json.Unmarshal([]byte(a[run.AnnotationVerificationRetry]), &r) != nil || r.Resolved || r.Job != job.UID ||
						a[run.AnnotationVerificationCapacityWarning] == "" || a[run.AnnotationLastBackupRun] != string(id) || a[run.AnnotationLastBackupCompletedAt] != backupCompletion {
						t.Fatalf("lost unresolved continuation: %v", a)
					}
				}
				for _, prefix := range []string{"clone", scratch} {
					if _, err := c.CoreV1().PersistentVolumeClaims(p.Namespace).Get(ctx, resourceName(prefix, p.Name, id), metav1.GetOptions{}); err != nil {
						t.Fatalf("lost %s: %v", prefix, err)
					}
				}
				if _, err := dynamic.Tracker().Get(testSnapshotGVR, p.Namespace, resourceName("snapshot", p.Name, id)); err != nil {
					t.Fatalf("lost snapshot: %v", err)
				}
			}
		})
	}
}
