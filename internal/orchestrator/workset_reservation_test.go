package orchestrator

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func restartWorkSet(t *testing.T, original *Orchestrator, limit int) error {
	t.Helper()
	o := New(original.kube, original.config, original.logger)
	o.now, o.pollInterval, o.config.MaxWorkers = original.now, time.Millisecond, limit
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err := runCapturedWorkSet(ctx, o, "apps")
	if ctx.Err() != nil {
		t.Fatalf("scheduler did not drain available work before the caller timeout: %v", err)
	}
	return err
}

func addDueSibling(t *testing.T, c *fake.Clientset) {
	t.Helper()
	if err := c.Tracker().Create(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), enabledPVC("apps", "other"), "apps"); err != nil {
		t.Fatal(err)
	}
}

func checkBackupDispatch(t *testing.T, c *fake.Clientset, name string, want bool) {
	t.Helper()
	var commands, expected []string
	for _, a := range c.Actions() {
		if a.Matches("create", "jobs") {
			job := a.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
			if job.Labels[run.LabelSourcePVC] == name {
				commands = append(commands, job.Spec.Template.Spec.Containers[0].Args[0])
			}
		}
	}
	if want {
		expected = []string{restic.InspectionCommand, "backup"}
	}
	if !slices.Equal(commands, expected) {
		t.Fatalf("dispatched %v for %s, want %v", commands, name, expected)
	}
	if want {
		obj, err := c.Tracker().Get(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), "apps", name)
		if err != nil || obj.(*corev1.PersistentVolumeClaim).Annotations[run.AnnotationLastBackupCompletedAt] != backupCompletion {
			t.Fatalf("missing completed backup for %s: %v", name, err)
		}
	}
}

func TestWorkSetFirstPassCleanupReservation(t *testing.T) {
	for _, tc := range []struct {
		phase string
		limit int
	}{
		{"initial", 1}, {"read", 1}, {"plan", 1}, {"replay", 1}, {"spare", 2},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			source := enabledPVC("apps", "data")
			w := run.CapacityWarning{RunID: testRunID(t, "1111111111111111"), Initial: "8Mi", Bound: "8Mi", Retry: "16Mi", SnapshotID: strings.Repeat("a", 64)}
			warning, err := w.Encode()
			if err != nil {
				t.Fatal(err)
			}
			source.Annotations = map[string]string{run.AnnotationVerificationCapacityWarning: warning}
			c, dynamic := fake.NewSimpleClientset(source), newDynamicClient()
			markSnapshotsReady(dynamic)
			markPVCsBound(c)
			o := testOrchestratorWithDynamic(c, dynamic)
			o.config.RecordBackupProblems = true
			o.config.VerificationInterval = 24 * time.Hour
			at, _ := run.ParseMilestoneTime(backupCompletion)
			o.now = func() time.Time { return at.Add(time.Minute) }
			var previous run.ID
			installControlledWorkSetJobs(t, c, func(j *batchv1.Job) (bool, bool, string, error) {
				if j.Spec.Template.Spec.Containers[0].Args[0] == "backup" {
					return true, true, backupMessage(j, true), nil
				}
				if previous != "" && j.Labels[run.LabelSourcePVC] == "data" {
					result := inspectionResult(repository.InspectionRepositoryReadable, restoreLookup(strings.Repeat("b", 64)), nil)
					result.RunID, result.NewestComplete.Snapshot.RunID = run.ID(j.Labels[run.LabelRunID]), previous
					raw, err := repository.EncodeInspectionResult(result)
					return true, true, string(raw), err
				}
				return true, true, absentInspectionMessage(j), nil
			})
			blocked := true
			stalled := errors.New("clone deletion interrupted")
			c.PrependReactor("delete", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if blocked && strings.HasPrefix(a.(k8stesting.DeleteAction).GetName(), "clone-data-") {
					return true, nil, stalled
				}
				return false, nil, nil
			})
			if tc.phase == "initial" {
				addDueSibling(t, c)
			}
			if err := restartWorkSet(t, o, 1); !errors.Is(err, stalled) {
				t.Fatalf("expected interrupted cleanup: %v", err)
			}
			checkBackupDispatch(t, c, "other", false)
			if tc.phase != "initial" {
				addDueSibling(t, c)
			}
			p := pvcForTest(t, c)
			previous = fullRunID(t, p.Annotations[run.AnnotationLastBackupRun])
			assertProblems(t, p, previous, run.ProblemCleanupFailed)
			if p.Annotations[run.AnnotationVerificationCleanup] == "" || p.Annotations[run.AnnotationVerificationCapacityWarning] != warning ||
				p.Annotations[run.AnnotationLastVerificationCompletedAt] != backupCompletion || jobCount(t, c, "apps") != 0 {
				t.Fatalf("unexpected initial cleanup state: %v", p.Annotations)
			}
			want := stalled.Error()
			if tc.phase == "read" || tc.phase == "plan" {
				want = "cannot read source"
				if tc.phase == "plan" {
					want = "backup milestone changed"
				}
				c.PrependReactor("get", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if !blocked || a.(k8stesting.GetAction).GetName() != "data" {
						return false, nil, nil
					}
					if tc.phase == "read" {
						return true, nil, errors.New("cannot read source")
					}
					changed := p.DeepCopy()
					delete(changed.Annotations, run.AnnotationLastBackupRun)
					return true, changed, nil
				})
			}
			c.ClearActions()
			if err := restartWorkSet(t, o, tc.limit); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("expected blocked recovery (%s), got %v", want, err)
			}
			blocked = false
			checkBackupDispatch(t, c, "data", false)
			checkBackupDispatch(t, c, "other", tc.limit == 2)
			if !maps.Equal(p.Annotations, pvcForTest(t, c).Annotations) {
				t.Fatal("blocked cleanup changed the recorded result")
			}

			// The Job, Pod and scratch claim are gone. Even a due backup must
			// wait for the remaining deletions and removal of the cleanup record.
			due := tc.phase == "replay"
			if due {
				o.now = func() time.Time { return at.Add(o.config.BackupInterval) }
			}
			var order []string
			record := func(a k8stesting.Action) (bool, runtime.Object, error) {
				if len(order) < 4 {
					if a.GetVerb() == "delete" {
						order = append(order, a.(k8stesting.DeleteAction).GetName())
					} else {
						order = append(order, a.GetVerb())
					}
				}
				return false, nil, nil
			}
			c.PrependReactor("delete", "*", record)
			dynamic.PrependReactor("delete", "volumesnapshots", record)
			c.PrependReactor("patch", "persistentvolumeclaims", record)
			c.PrependReactor("create", "jobs", record)
			c.ClearActions()
			if err := restartWorkSet(t, o, 1); err != nil {
				t.Fatal(err)
			}
			expected := []string{resourceName("clone", p.Name, previous), resourceName("snapshot", p.Name, previous), "patch"}
			if tc.limit == 1 {
				expected = append(expected, "create")
			}
			if !slices.Equal(order, expected) {
				t.Fatalf("cleanup and dispatch order %v, want %v", order, expected)
			}
			checkBackupDispatch(t, c, "data", due)
			checkBackupDispatch(t, c, "other", tc.limit == 1)
			after := pvcForTest(t, c).Annotations
			delete(p.Annotations, run.AnnotationVerificationCleanup)
			if after[run.AnnotationVerificationCleanup] != "" || (due && after[run.AnnotationLastBackupRun] == string(previous)) || (!due && !maps.Equal(after, p.Annotations)) {
				t.Fatalf("unexpected state after cleanup: %v", after)
			}
		})
	}
}

func TestWorkSetRetryInspectionConflictReservation(t *testing.T) {
	for _, tc := range []struct {
		kind  string
		limit int
	}{
		{"terminal", 1}, {"duplicate", 1}, {"transition", 1}, {"read", 1}, {"active", 2}, {"active-worker", 1}, {"reduced", 1},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			o, c, worker, pod := interruptedLiveRetry(t, t.Context())
			finishWorker := func() {
				markWorkerTerminal(t, c, worker, pod, capacityResult(run.ID(worker.Labels[run.LabelRunID]), true), true)
			}
			if tc.kind != "active-worker" && tc.kind != "reduced" {
				finishWorker()
			}
			active := tc.kind == "transition" || tc.kind == "read" || tc.kind == "active" || tc.kind == "reduced"
			addInspection := func(name string) (*batchv1.Job, *corev1.Pod) {
				job, ip := inspectionFixture(t, name, "data", run.OperationBackup, !active, "")
				if active {
					job.Status.Active = 1
				}
				if err := c.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), job, "apps"); err != nil {
					t.Fatal(err)
				}
				if err := c.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), ip, "apps"); err != nil {
					t.Fatal(err)
				}
				return job, ip
			}
			inspection, ip := addInspection("inspect-conflict")
			want := "without competing work"
			if tc.kind == "read" {
				want = "retry source unavailable"
			}
			if tc.kind == "duplicate" {
				addInspection("inspect-second")
				want = "multiple managed"
			}
			if tc.kind == "reduced" {
				// Both active Jobs exceed today's limit. The next inventory
				// sees them finish, but cannot resolve their conflicting results.
				want = "multiple active"
				lists := 0
				c.PrependReactor("list", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
					lists++
					if lists == 2 {
						markInspectionTerminal(t, c, inspection, ip, absentInspectionMessage(inspection))
						finishWorker()
					}
					return false, nil, nil
				})
			}
			addDueSibling(t, c)
			before := pvcForTest(t, c).Annotations
			transition := tc.kind == "transition" || tc.kind == "read" || tc.kind == "active-worker"
			c.PrependReactor("get", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if transition && a.(k8stesting.GetAction).GetName() == "data" {
					transition = false
					if active {
						markInspectionTerminal(t, c, inspection, ip, absentInspectionMessage(inspection))
						if tc.kind == "read" {
							return true, nil, errors.New("retry source unavailable")
						}
					} else {
						finishWorker()
					}
				}
				return false, nil, nil
			})
			installControlledWorkSetJobs(t, c, func(j *batchv1.Job) (bool, bool, string, error) {
				if j.Spec.Template.Spec.Containers[0].Args[0] == "backup" {
					return true, true, backupMessage(j, true), nil
				}
				return true, true, absentInspectionMessage(j), nil
			})
			c.ClearActions()
			if err := restartWorkSet(t, o, tc.limit); transition || err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("expected conflict (%s), got %v", want, err)
			}
			checkBackupDispatch(t, c, "data", false)
			checkBackupDispatch(t, c, "other", tc.limit == 2)
			if !maps.Equal(before, pvcForTest(t, c).Annotations) {
				t.Fatal("retry evidence changed during conflict")
			}
			for _, a := range c.Actions() {
				if a.GetVerb() == "delete" && !strings.Contains(a.(k8stesting.DeleteAction).GetName(), "-other-") {
					t.Fatalf("unexpected deletion during conflict: %v", a)
				}
			}
		})
	}
}
