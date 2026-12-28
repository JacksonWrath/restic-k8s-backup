package orchestrator

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

func TestRetryResultConflictRevalidatesInputs(t *testing.T) {
	for _, change := range []string{"source", "clone", "verify-more", "handoff", "prune", "unrelated"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			o, c, job, pod := interruptedLiveRetry(t, ctx)
			p := pvcForTest(t, c)
			claims := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
			p.ResourceVersion = "7"
			p.Annotations[run.AnnotationLastVerificationCompletedAt] = "2026-08-01T13:00:00Z"
			p.Annotations[run.AnnotationLastPruneCompletedAt] = "2026-08-02T13:00:00Z"
			if err := c.Tracker().Update(claims, p, p.Namespace); err != nil {
				t.Fatal(err)
			}
			var r verificationRetry
			if err := json.Unmarshal([]byte(p.Annotations[run.AnnotationVerificationRetry]), &r); err != nil {
				t.Fatal(err)
			}
			message := capacityResult(r.RunID, true)
			markWorkerTerminal(t, c, job, pod, message, true)

			// The fake tracker accepts stale versions. Require the second write
			// to use the new version and preserve the concurrent source edit.
			changed := p.DeepCopy()
			changed.ResourceVersion = "8"
			changed.Annotations["example.test/unrelated"] = "new"
			writes := 0
			c.PrependReactor("patch", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
				var patch struct{ Metadata metav1.ObjectMeta }
				if err := json.Unmarshal(a.(k8stesting.PatchAction).GetPatch(), &patch); err != nil {
					return true, nil, err
				}
				if patch.Metadata.Annotations[run.AnnotationLastVerificationCompletedAt] == "" {
					return false, nil, nil
				}
				writes++
				if writes > 1 {
					if patch.Metadata.ResourceVersion != changed.ResourceVersion {
						return true, nil, errors.New("result patch used stale source version")
					}
					return false, nil, nil
				}
				switch change {
				case "source":
					now := metav1.Now()
					changed.DeletionTimestamp = &now
				case "clone", "verify-more":
					obj, err := c.Tracker().Get(claims, p.Namespace, resourceName(change, p.Name, r.RunID))
					if err != nil {
						return true, nil, err
					}
					replacement := obj.(*corev1.PersistentVolumeClaim).DeepCopy()
					replacement.UID, replacement.Spec.VolumeName = "replacement", "replacement-volume"
					if err = c.Tracker().Update(claims, replacement, p.Namespace); err != nil {
						return true, nil, err
					}
				case "handoff":
					other := r
					other.Job = "another-job"
					raw, err := other.encode()
					if err != nil {
						return true, nil, err
					}
					changed.Annotations[run.AnnotationVerificationRetry] = raw
				case "prune":
					changed.Annotations[run.AnnotationLastPruneCompletedAt] = "2026-08-05T13:00:00Z"
				}
				if err := c.Tracker().Update(claims, changed, p.Namespace); err != nil {
					return true, nil, err
				}
				return true, nil, apierrors.NewConflict(claims.GroupResource(), p.Name, errors.New("modified"))
			})

			start := len(c.Actions())
			err := runCapturedWorkSet(ctx, o, p.Namespace)
			if change == "unrelated" {
				if writes != 2 || err == nil || !strings.Contains(err.Error(), run.VerificationLargerTargetUsed) {
					t.Fatalf("expected a larger-target warning after the conflict: writes=%d err=%v", writes, err)
				}
				if pvcForTest(t, c).Annotations["example.test/unrelated"] != "new" {
					t.Fatal("lost concurrent source edit")
				}
				checkRetry(t, c, true)
				return
			}
			if err == nil || writes != 1 {
				t.Fatalf("expected an unresolved conflict, got writes=%d err=%v", writes, err)
			}
			if err := runCapturedWorkSet(ctx, o, p.Namespace); err == nil || writes != 1 {
				t.Fatalf("replay accepted changed inputs: writes=%d err=%v", writes, err)
			}
			after := pvcForTest(t, c).Annotations
			for _, key := range []string{
				run.AnnotationLastBackupRun, run.AnnotationLastBackupCompletedAt,
				run.AnnotationVerificationCapacityWarning, run.AnnotationVerificationRetry,
				run.AnnotationLastVerificationCompletedAt, run.AnnotationLastPruneCompletedAt,
			} {
				if after[key] == "" || after[key] != changed.Annotations[key] {
					t.Fatalf("changed or lost %s", key)
				}
			}
			for _, a := range c.Actions()[start:] {
				if a.GetVerb() == "create" || a.GetVerb() == "delete" {
					t.Fatalf("unexpected %s of %s after conflict", a.GetVerb(), a.GetResource().Resource)
				}
			}
			stored, err := c.BatchV1().Jobs(p.Namespace).Get(ctx, job.Name, metav1.GetOptions{})
			if err != nil || stored.UID != job.UID || stored.Status.Succeeded != 1 {
				t.Fatalf("lost exact terminal Job: %v", err)
			}
			evidence, err := c.CoreV1().Pods(p.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
			if err != nil || evidence.UID != pod.UID || len(evidence.Status.ContainerStatuses) != 1 {
				t.Fatalf("lost exact terminal Pod: %v", err)
			}
			if result := evidence.Status.ContainerStatuses[0].State.Terminated; result == nil || result.Message != message {
				t.Fatal("lost exact worker result")
			}
			snapshot, _, _, err := r.Inputs.specs(p, r.identity(p, o.config.ClusterName))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := o.kube.ManagedSnapshotUID(ctx, snapshot, r.Inputs.Snapshot); err != nil {
				t.Fatalf("lost pinned snapshot: %v", err)
			}
		})
	}
}
