package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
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

func restartVerification(o *Orchestrator) *Orchestrator {
	fresh := New(o.kube, o.config, o.logger)
	fresh.now, fresh.pollInterval = o.now, o.pollInterval
	return fresh
}

func retryPatch(a k8stesting.Action) (verificationRetry, error) {
	var patch struct{ Metadata metav1.ObjectMeta }
	var r verificationRetry
	if err := json.Unmarshal(a.(k8stesting.PatchAction).GetPatch(), &patch); err != nil {
		return r, err
	}
	if raw := patch.Metadata.Annotations[run.AnnotationVerificationRetry]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return r, err
		}
	}
	return r, nil
}

func interruptedRetryPin(t *testing.T, job bool) (*Orchestrator, *fake.Clientset, verificationRetry) {
	t.Helper()
	o, c := retryFixture(t, true)
	interrupted := errors.New("interrupted UID write")
	stopped := false
	c.PrependReactor("patch", "persistentvolumeclaims", func(a k8stesting.Action) (bool, runtime.Object, error) {
		r, err := retryPatch(a)
		if err != nil {
			return true, nil, err
		}
		if !stopped && (job && r.Job != "" || !job && r.Target.UID != "") {
			stopped = true
			return true, nil, interrupted
		}
		return false, nil, nil
	})
	if err := runCapturedWorkSet(t.Context(), o, "apps"); !errors.Is(err, interrupted) {
		t.Fatalf("expected interrupted UID write, got %v", err)
	}
	var r verificationRetry
	p := pvcForTest(t, c)
	if err := json.Unmarshal([]byte(p.Annotations[run.AnnotationVerificationRetry]), &r); err != nil ||
		r.Job != "" || r.Resolved || (r.Target.UID != "") != job || (r.Target.Bytes > 0) != job {
		t.Fatalf("unexpected interruption state %+v, %v", r, err)
	}
	return restartVerification(o), c, r
}

func requireRetryPreserved(t *testing.T, o *Orchestrator, c *fake.Clientset, r verificationRetry) error {
	t.Helper()
	p := pvcForTest(t, c)
	start := len(c.Actions())
	err := runCapturedWorkSet(t.Context(), o, p.Namespace)
	want, e := r.encode()
	if e != nil {
		t.Fatal(e)
	}
	p.Annotations[run.AnnotationVerificationRetry] = want
	if err == nil || !maps.Equal(p.Annotations, pvcForTest(t, c).Annotations) {
		t.Fatalf("uncertain retry changed the handoff, warning or milestones, err=%v", err)
	}
	for _, a := range c.Actions()[start:] {
		if a.GetVerb() == "create" || a.GetVerb() == "delete" {
			t.Fatalf("unexpected %s %s despite uncertainty: %v", a.GetVerb(), a.GetResource().Resource, err)
		}
	}
	snapshot, clone, _, e := r.Inputs.specs(p, r.identity(p, o.config.ClusterName))
	if e != nil {
		t.Fatal(e)
	}
	if e = o.validateReference(t.Context(), snapshot, clone, r.Inputs); e != nil {
		t.Fatalf("lost original snapshot or clone: %v", e)
	}
	return err
}

func TestRetryUnpinnedJobEvidence(t *testing.T) {
	for _, scenario := range []string{"orphan", "expired owner only", "expired unmanaged", "incompatible", "pod list denied", "extra orphan"} {
		t.Run(scenario, func(t *testing.T) {
			o, c, r := interruptedRetryPin(t, true)
			if strings.HasPrefix(scenario, "expired") {
				o.now = func() time.Time { return r.PrepareUntil }
			}
			name := resourceName("verify-retry", "data", r.RunID)
			jobs := batchv1.SchemeGroupVersion.WithResource("jobs")
			pods := corev1.SchemeGroupVersion.WithResource("pods")
			denied := errors.New("cannot list retry Pods")
			switch scenario {
			case "extra orphan":
				obj, err := c.Tracker().Get(pods, "apps", name+"-pod")
				if err != nil {
					t.Fatal(err)
				}
				pod := obj.(*corev1.Pod)
				r.Job = pod.OwnerReferences[0].UID
				pod.Name, pod.UID, pod.Labels = "orphan", "other-pod", nil
				pod.OwnerReferences[0].UID = "other-job"
				if err := c.Tracker().Create(pods, pod, "apps"); err != nil {
					t.Fatal(err)
				}
			case "expired unmanaged", "incompatible":
				obj, err := c.Tracker().Get(jobs, "apps", name)
				if err != nil {
					t.Fatal(err)
				}
				job := obj.(*batchv1.Job)
				if scenario == "expired unmanaged" {
					delete(job.Labels, run.LabelManagedBy)
				} else {
					job.Spec.Template.Spec.Containers[0].Image = "wrong-image"
				}
				if err := c.Tracker().Update(jobs, job, "apps"); err != nil {
					t.Fatal(err)
				}
			default:
				if err := c.Tracker().Delete(jobs, "apps", name); err != nil {
					t.Fatal(err)
				}
				if scenario == "expired owner only" {
					obj, err := c.Tracker().Get(pods, "apps", name+"-pod")
					if err != nil {
						t.Fatal(err)
					}
					obj.(*corev1.Pod).Labels = nil
					if err := c.Tracker().Update(pods, obj, "apps"); err != nil {
						t.Fatal(err)
					}
				}
				if scenario == "pod list denied" {
					c.PrependReactor("list", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
						if a.(k8stesting.ListAction).GetListRestrictions().Labels.Empty() {
							return true, nil, denied
						}
						return false, nil, nil
					})
				}
			}
			err := requireRetryPreserved(t, o, c, r)
			if scenario == "pod list denied" && !errors.Is(err, denied) {
				t.Fatalf("expected denied Pod lookup, got %v", err)
			}
			if _, err := c.Tracker().Get(pods, "apps", name+"-pod"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRetryRecoversInterruptedUID(t *testing.T) {
	for _, kind := range []string{"jobs", "persistentvolumeclaims"} {
		for _, phase := range []string{"preparing", "expired", "expired pending"} {
			if kind == "jobs" && phase == "expired pending" {
				continue
			}
			t.Run(kind+"/"+phase, func(t *testing.T) {
				job := kind == "jobs"
				o, c, r := interruptedRetryPin(t, job)
				gvr := corev1.SchemeGroupVersion.WithResource(kind)
				name := resourceName("verify-more", "data", r.RunID)
				if job {
					gvr = batchv1.SchemeGroupVersion.WithResource(kind)
					name = resourceName("verify-retry", "data", r.RunID)
					// Simulate a Job absent from the planning inventory but visible by name.
					c.PrependReactor("list", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
						return true, &batchv1.JobList{}, nil
					})
				}
				expired := phase != "preparing"
				if expired {
					o.now = func() time.Time { return r.PrepareUntil.Add(time.Second) }
				}
				if phase == "expired pending" {
					obj, err := c.Tracker().Get(gvr, "apps", name)
					if err != nil {
						t.Fatal(err)
					}
					claim := obj.(*corev1.PersistentVolumeClaim)
					claim.Spec.VolumeName = ""
					claim.Status = corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending}
					if err := c.Tracker().Update(gvr, claim, "apps"); err != nil {
						t.Fatal(err)
					}
				}
				denied := apierrors.NewForbidden(gvr.GroupResource(), name, errors.New("read denied"))
				block := true
				c.PrependReactor("get", kind, func(a k8stesting.Action) (bool, runtime.Object, error) {
					if block && a.(k8stesting.GetAction).GetName() == name {
						return true, nil, denied
					}
					return false, nil, nil
				})
				if err := requireRetryPreserved(t, o, c, r); !errors.Is(err, denied) {
					t.Fatalf("expected denied read, got %v", err)
				}
				obj, err := c.Tracker().Get(gvr, "apps", name)
				if err != nil {
					t.Fatal(err)
				}
				uid := obj.(metav1.Object).GetUID()
				block = false
				start := len(c.Actions())
				err = runCapturedWorkSet(t.Context(), restartVerification(o), "apps")
				if !job && expired {
					a := pvcForTest(t, c).Annotations
					if !errors.Is(err, context.DeadlineExceeded) || a[run.AnnotationVerificationRetry] != "" ||
						a[run.AnnotationVerificationCapacityWarning] == "" || a[run.AnnotationLastVerificationCompletedAt] != "" || a[run.AnnotationLastPruneCompletedAt] != "" {
						t.Fatalf("expected expired preparation, got %v, %v", a, err)
					}
				} else {
					if err == nil || !strings.Contains(err.Error(), run.VerificationLargerTargetUsed) {
						t.Fatalf("expected larger verification success with parent warning, got %v", err)
					}
					checkRetry(t, c, true)
				}
				pinned := false
				for _, a := range c.Actions()[start:] {
					if a.Matches("patch", "persistentvolumeclaims") {
						saved, e := retryPatch(a)
						if e != nil {
							t.Fatal(e)
						}
						if job && saved.Job == uid && !saved.Resolved || !job && saved.Target.UID == uid {
							pinned = true
							if saved.PrepareUntil != r.PrepareUntil || saved.Inputs != r.Inputs || saved.SnapshotID != r.SnapshotID {
								t.Fatal("changed frozen inputs on recovery")
							}
						}
					}
					if a.GetVerb() == "create" && (job || expired || a.GetResource() == gvr || !pinned) {
						t.Fatalf("unexpected create %s, pinned=%t", a.GetResource(), pinned)
					}
					if a.GetVerb() == "delete" && !pinned {
						t.Fatal("cleanup before UID write")
					}
				}
				if _, err := c.Tracker().Get(gvr, "apps", name); !apierrors.IsNotFound(err) || !pinned {
					t.Fatalf("missed pin or cleanup of %s: %v", name, err)
				}
			})
		}
	}
}

func TestRetryCreateRefusalAndCollision(t *testing.T) {
	for _, kind := range []string{"jobs", "persistentvolumeclaims"} {
		for _, refusal := range []string{"forbidden", "bad request", "invalid", "collision then forbidden"} {
			t.Run(kind+"/"+refusal, func(t *testing.T) {
				o, c := retryFixture(t, true)
				o.config.RecordBackupProblems = true
				prefix, reason := "verify-more-", run.ProblemVerificationVolumeFailed
				gk := corev1.SchemeGroupVersion.WithKind("PersistentVolumeClaim").GroupKind()
				if kind == "jobs" {
					prefix, reason = "verify-retry-", run.ProblemWorkerFailed
					gk = batchv1.SchemeGroupVersion.WithKind("Job").GroupKind()
				}
				var injected error
				collision := refusal == "collision then forbidden"
				c.PrependReactor("create", kind, func(a k8stesting.Action) (bool, runtime.Object, error) {
					name := a.(k8stesting.CreateAction).GetObject().(metav1.Object).GetName()
					if !strings.HasPrefix(name, prefix) {
						return false, nil, nil
					}
					resource := a.GetResource().GroupResource()
					switch refusal {
					case "bad request":
						injected = apierrors.NewBadRequest("refused")
					case "invalid":
						injected = apierrors.NewInvalid(gk, name, nil)
					default:
						injected = apierrors.NewForbidden(resource, name, errors.New("refused"))
					}
					if collision {
						return true, nil, apierrors.NewAlreadyExists(resource, name)
					}
					return true, nil, injected
				})
				c.PrependReactor("get", kind, func(a k8stesting.Action) (bool, runtime.Object, error) {
					if collision && injected != nil && strings.HasPrefix(a.(k8stesting.GetAction).GetName(), prefix) {
						return true, nil, injected
					}
					return false, nil, nil
				})
				err := runCapturedWorkSet(t.Context(), o, "apps")
				if injected == nil || !errors.Is(err, injected) {
					t.Fatalf("expected %s, got %v", refusal, err)
				}
				p := pvcForTest(t, c)
				id := fullRunID(t, p.Annotations[run.AnnotationLastBackupRun])
				assertProblems(t, p, id, reason)
				if p.Annotations[run.AnnotationVerificationCapacityWarning] == "" || p.Annotations[run.AnnotationLastVerificationCompletedAt] != "" || p.Annotations[run.AnnotationLastPruneCompletedAt] != "" {
					t.Fatal("lost warning or inferred milestones")
				}
				raw := p.Annotations[run.AnnotationVerificationRetry]
				var r verificationRetry
				if collision && (json.Unmarshal([]byte(raw), &r) != nil || r.Resolved) || !collision && raw != "" {
					t.Fatalf("unexpected retry after %s: %q", refusal, raw)
				}
				for _, claim := range []string{"clone", "verify-more"} {
					_, err := c.Tracker().Get(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), p.Namespace, resourceName(claim, p.Name, id))
					keep := collision && (claim == "clone" || kind == "jobs")
					if keep && err != nil || !keep && !apierrors.IsNotFound(err) {
						t.Fatalf("expected %s retained=%t: %v", claim, keep, err)
					}
				}
			})
		}
	}
}

func TestRetryRejectsChangedClaim(t *testing.T) {
	for _, change := range []string{"expired incompatible", "expired reused volume", "pending clone", "lost first", "undersized", "pinned missing", "pinned replaced"} {
		t.Run(change, func(t *testing.T) {
			o, c, r := interruptedRetryPin(t, strings.HasPrefix(change, "pinned"))
			name := resourceName("verify-more", "data", r.RunID)
			claims := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
			obj, err := c.Tracker().Get(claims, "apps", name)
			if err != nil {
				t.Fatal(err)
			}
			claim := obj.(*corev1.PersistentVolumeClaim)
			switch change {
			case "pinned missing":
				err = c.Tracker().Delete(claims, "apps", name)
			case "pinned replaced":
				claim.UID = "replacement"
				err = c.Tracker().Update(claims, claim, "apps")
			default:
				o.now = func() time.Time { return r.PrepareUntil }
				switch change {
				case "expired reused volume":
					claim.Spec.VolumeName = r.Inputs.Clone.VolumeName
				case "pending clone":
					claim.Spec.VolumeName = r.Inputs.Clone.VolumeName
					claim.Status.Phase = corev1.ClaimPending
				case "lost first":
					claim.Spec.VolumeName = r.Inputs.First.VolumeName
					claim.Status.Phase = corev1.ClaimLost
				case "undersized":
					claim.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("12Mi")
				default:
					claim.Spec.DataSource = &corev1.TypedLocalObjectReference{Kind: "VolumeSnapshot", Name: "other"}
				}
				err = c.Tracker().Update(claims, claim, "apps")
			}
			if err != nil {
				t.Fatal(err)
			}
			requireRetryPreserved(t, o, c, r)
		})
	}
}

func TestRetryLosesJobAfterInventory(t *testing.T) {
	o, c, r := interruptedRetryPin(t, true)
	o.config.RecordBackupProblems = true
	name := resourceName("verify-retry", "data", r.RunID)
	lost := false
	c.PrependReactor("get", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if !lost && a.(k8stesting.GetAction).GetName() == name {
			lost = true
			if err := c.Tracker().Delete(batchv1.SchemeGroupVersion.WithResource("jobs"), "apps", name); err != nil {
				return true, nil, err
			}
			if err := c.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), "apps", name+"-pod"); err != nil {
				return true, nil, err
			}
		}
		return false, nil, nil
	})
	if err := runCapturedWorkSet(t.Context(), o, "apps"); !errors.Is(err, kube.ErrPinnedWorkerGone) {
		t.Fatalf("expected lost observed Job, got %v", err)
	}
	checkRetry(t, c, false)
	assertProblems(t, pvcForTest(t, c), r.RunID, run.ProblemWorkerResultFailed)
}
