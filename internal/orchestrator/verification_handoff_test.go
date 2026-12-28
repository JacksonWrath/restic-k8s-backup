package orchestrator

import (
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestVerificationHandoffRequiresFirstAttemptPins(t *testing.T) {
	for _, change := range []string{"verify", "clone", "capacity", "data-source", "terminating-source", "snapshot-read", "conflict-verify"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			p := enabledPVC("apps", "data")
			prior := inspectionSnapshot(testRunID(t, "0123456789abcdef"), true, oldCompletion)
			warning, err := (run.CapacityWarning{RunID: prior.RunID, SnapshotID: prior.ID, Initial: "8Mi", Bound: "8Mi", Retry: "16Mi"}).Encode()
			if err != nil {
				t.Fatal(err)
			}
			p.Annotations = map[string]string{
				run.AnnotationRestoreCapacity: "8Mi", run.AnnotationVerificationCapacityWarning: warning,
				run.AnnotationLastBackupRun: string(prior.RunID), run.AnnotationLastBackupCompletedAt: oldCompletion,
				run.AnnotationLastVerificationCompletedAt: oldCompletion, run.AnnotationLastPruneCompletedAt: oldCompletion,
			}
			c := fake.NewSimpleClientset(p)
			dynamic := newDynamicClient()
			markSnapshotsReady(dynamic)
			markPVCsBound(c)
			o := testOrchestratorWithDynamic(c, dynamic)
			o.pollInterval = time.Millisecond
			o.config.VerificationInterval = 24 * time.Hour
			now, _ := run.ParseMilestoneTime(backupCompletion)
			o.now = func() time.Time { return now.Add(time.Minute) }

			var id run.ID
			var inspected, backups, retries, handoffs int
			claims := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
			changeClaim := func(name string) error {
				obj, err := c.Tracker().Get(claims, p.Namespace, name)
				if err != nil {
					return err
				}
				claim := obj.(*corev1.PersistentVolumeClaim).DeepCopy()
				switch change {
				case "terminating-source":
					at := metav1.Now()
					claim.DeletionTimestamp = &at
				case "capacity":
					claim.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("9Mi")
				case "data-source":
					claim.Spec.DataSource.Name = "another-snapshot"
				default:
					claim.UID = "replacement"
					claim.Spec.VolumeName = "replacement-volume"
				}
				return c.Tracker().Update(claims, claim, p.Namespace)
			}
			installControlledWorkSetJobs(t, c, func(job *batchv1.Job) (bool, bool, string, error) {
				switch job.Spec.Template.Spec.Containers[0].Args[0] {
				case restic.InspectionCommand:
					inspected++
					r := inspectionResult(repository.InspectionRepositoryReadable, repository.InspectionLookup{Found: true, Snapshot: prior}, nil)
					r.RunID = run.ID(job.Labels[run.LabelRunID])
					msg, err := repository.EncodeInspectionResult(r)
					return true, true, string(msg), err
				case "backup":
					backups++
					id = run.ID(job.Labels[run.LabelRunID])
					// The Job template is frozen, but its Pod has yet to mount either claim.
					var err error
					switch change {
					case "clone", "verify":
						err = changeClaim(resourceName(change, p.Name, id))
					case "capacity":
						err = changeClaim(resourceName("verify", p.Name, id))
					case "data-source":
						err = changeClaim(resourceName("clone", p.Name, id))
					case "terminating-source":
						err = changeClaim(p.Name)
					}
					return true, false, capacityResult(id, false), err
				case restic.VerifyRetryCommand:
					retries++
					return true, true, capacityResult(id, true), nil
				default:
					return false, false, "", errors.New("unexpected worker")
				}
			})
			unavailable := errors.New("snapshot read interrupted")
			interrupt := change == "snapshot-read"
			dynamic.PrependReactor("get", "volumesnapshots", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if interrupt && id != "" {
					interrupt = false
					return true, nil, unavailable
				}
				return false, nil, nil
			})
			c.PrependReactor("patch", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
				var patch struct{ Metadata metav1.ObjectMeta }
				if err := json.Unmarshal(a.(k8stesting.PatchAction).GetPatch(), &patch); err != nil {
					return true, nil, err
				}
				values := patch.Metadata.Annotations
				if values[run.AnnotationLastBackupRun] == "" {
					return false, nil, nil
				}
				handoffs++
				current, cleared := values[run.AnnotationCurrentRun]
				w, err := run.ParseCapacityWarning(values[run.AnnotationVerificationCapacityWarning])
				var r verificationRetry
				if !cleared || current != "" || values[run.AnnotationLastBackupRun] != string(id) || values[run.AnnotationLastBackupCompletedAt] != backupCompletion ||
					err != nil || w.RunID != id || w.Verified != "" || json.Unmarshal([]byte(values[run.AnnotationVerificationRetry]), &r) != nil || r.RunID != id || r.SnapshotID != w.SnapshotID || r.Resolved {
					return true, nil, errors.New("incomplete handoff patch")
				}
				if change == "conflict-verify" && handoffs == 1 {
					if err := changeClaim(resourceName("verify", p.Name, id)); err != nil {
						return true, nil, err
					}
					return true, nil, apierrors.NewConflict(claims.GroupResource(), p.Name, errors.New("changed version"))
				}
				return false, nil, nil
			})

			checkBlocked := func() error {
				t.Helper()
				err := runCapturedWorkSet(ctx, o, p.Namespace)
				want := maps.Clone(p.Annotations)
				want[run.AnnotationCurrentRun] = string(id)
				got := pvcForTest(t, c).Annotations
				if err == nil || id == "" || !maps.Equal(got, want) || inspected != 1 || backups != 1 || retries != 0 {
					t.Fatalf("incorrectly consumed first attempt: inspections=%d backups=%d retries=%d annotations=%v err=%v", inspected, backups, retries, got, err)
				}
				return err
			}
			err = checkBlocked()
			if change == "snapshot-read" {
				if !errors.Is(err, unavailable) {
					t.Fatalf("lost snapshot observation failure: %v", err)
				}
			} else {
				checkBlocked()
			}
			if (change == "conflict-verify" && handoffs != 1) || (change != "conflict-verify" && handoffs != 0) {
				t.Fatalf("unexpected handoff writes: %d", handoffs)
			}
			name := resourceName("backup", p.Name, id)
			job, err := c.BatchV1().Jobs(p.Namespace).Get(ctx, name, metav1.GetOptions{})
			if err != nil || string(job.UID) != name+"-uid" {
				t.Fatalf("lost first Job: %v", err)
			}
			pod, err := c.CoreV1().Pods(p.Namespace).Get(ctx, name+"-pod", metav1.GetOptions{})
			if err != nil || string(pod.UID) != name+"-pod-uid" || pod.Status.ContainerStatuses[0].State.Terminated.Message != capacityResult(id, false) {
				t.Fatalf("lost first result: %v", err)
			}
			for _, prefix := range []string{"clone", "verify"} {
				if _, err := c.Tracker().Get(claims, p.Namespace, resourceName(prefix, p.Name, id)); err != nil {
					t.Fatalf("lost %s: %v", prefix, err)
				}
			}
			if _, err := dynamic.Tracker().Get(testSnapshotGVR, p.Namespace, resourceName("snapshot", p.Name, id)); err != nil {
				t.Fatalf("lost snapshot: %v", err)
			}
			if change == "snapshot-read" {
				err := runCapturedWorkSet(ctx, o, p.Namespace)
				if err == nil || !strings.Contains(err.Error(), run.VerificationLargerTargetUsed) || inspected != 1 || handoffs != 1 {
					t.Fatalf("expected one atomic handoff on replay: inspections=%d writes=%d err=%v", inspected, handoffs, err)
				}
				checkRetry(t, c, true)
			}
		})
	}
}
