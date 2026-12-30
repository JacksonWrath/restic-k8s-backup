package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

// While the original backup milestone is already durable, this single
// handoff takes precedence over due checks. Resolved permits cleanup only.
type verificationRetry struct {
	Inputs       verificationContext `json:"inputs"`
	RunID        run.ID              `json:"runID"`
	SnapshotID   string              `json:"snapshotID"`
	CompletedAt  string              `json:"completedAt"`
	Image        string              `json:"image"`
	Deadline     time.Duration       `json:"deadline"`
	PrepareUntil time.Time           `json:"prepareUntil"`
	FirstJob     types.UID           `json:"firstJob"`
	FirstPod     types.UID           `json:"firstPod"`
	Target       kube.PVCBinding     `json:"target"`
	Job          types.UID           `json:"job,omitempty"`
	Pod          types.UID           `json:"pod,omitempty"`
	Resolved     bool                `json:"resolved,omitempty"`
	observedJob  *batchv1.Job
}

func (r verificationRetry) encode() (string, error) {
	encoded, err := json.Marshal(r)
	if len(encoded) > 8192 {
		return "", fmt.Errorf("verification handoff exceeds size limit")
	}
	return string(encoded), err
}

func (r verificationRetry) warning() run.CapacityWarning {
	bound := resource.NewQuantity(r.Inputs.First.Bytes, resource.BinarySI)
	w := run.CapacityWarning{RunID: r.RunID, SnapshotID: r.SnapshotID, Configured: r.Inputs.Configured, Initial: r.Inputs.initial(), Bound: bound.String()}
	if q, err := run.RetryCapacity(*bound); err == nil {
		w.Retry = q.String()
	}
	return w
}

func (o *Orchestrator) beginVerificationRetry(ctx context.Context, pvc *corev1.PersistentVolumeClaim, worker kube.ManagedWorker, result run.Result) error {
	verify, prune, valid := backupDecisions(worker)
	v, err := frozenVerification(worker, pvc)
	if err != nil || !valid || !verify || prune != v.Prune || worker.Job.UID == "" || worker.PodUID == "" || result.ErrorCode != run.RestoreTargetENOSPC ||
		worker.Job.Name != resourceName("backup", pvc.Name, result.RunID) || pvc.Annotations[run.AnnotationCurrentRun] != string(result.RunID) || pvc.Annotations[run.AnnotationVerificationCapacityWarning] != v.PriorWarning {
		return o.backupFailure(ctx, pvc, result.RunID, errors.Join(err, fmt.Errorf("cannot establish verification handoff for %s", result.RunID)), run.ProblemWorkerResultFailed)
	}
	r := verificationRetry{
		Inputs: v, RunID: result.RunID, SnapshotID: result.BackupSnapshotID, CompletedAt: result.BackupCompletedAt,
		Image: o.config.ResticImage, Deadline: o.config.WorkerActiveDeadline, PrepareUntil: o.now().UTC().Add(o.config.WorkerActiveDeadline),
		FirstJob: worker.Job.UID, FirstPod: worker.PodUID,
	}
	raw, err := r.encode()
	if err != nil {
		return err
	}
	w := r.warning()
	warning, err := w.Encode()
	if err != nil {
		return err
	}
	expected := backupPreconditions(pvc.Annotations)
	expected[run.AnnotationVerificationRetry] = nil
	expected[run.AnnotationVerificationCleanup] = nil
	expected[run.AnnotationVerificationCapacityWarning] = observed(pvc, run.AnnotationVerificationCapacityWarning)
	set := map[string]string{run.AnnotationLastBackupRun: string(r.RunID), run.AnnotationLastBackupCompletedAt: r.CompletedAt, run.AnnotationVerificationRetry: raw, run.AnnotationVerificationCapacityWarning: warning}
	// The Pod mounts claims by name. A replacement could have appeared
	// between freezing the Job's inputs and observing its failed result.
	validate := func(current *corev1.PersistentVolumeClaim) error {
		return o.validateFirstVerificationInputs(ctx, current, worker.Identity, v)
	}
	if _, err = o.kube.ValidateAndPatchPVCAnnotations(ctx, pvc, expected, set, validate, run.AnnotationCurrentRun); err != nil {
		return o.backupFailure(ctx, pvc, r.RunID, err, run.ProblemMilestoneRecordingFailed)
	}
	o.logger.Warn("backup milestone recorded, verification needs additional capacity", "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", r.RunID, "snapshot_id", r.SnapshotID, "requested", w.Initial, "bound", w.Bound, "retry_request", w.Retry)
	return nil
}

func (o *Orchestrator) readVerificationRetry(pvc *corev1.PersistentVolumeClaim, raw string, worker kube.ManagedWorker) (verificationRetry, error) {
	var r verificationRetry
	if len(raw) > 8192 || json.Unmarshal([]byte(raw), &r) != nil {
		return r, fmt.Errorf("invalid verification handoff")
	}
	canonical, err := r.encode()
	a := pvc.Annotations
	_, current := a[run.AnnotationCurrentRun]
	if err != nil || canonical != raw || current || pvc.DeletionTimestamp != nil || r.RunID.Validate() != nil || run.ValidateSnapshotID(r.SnapshotID) != nil ||
		r.FirstJob == "" || r.FirstPod == "" || r.Image != o.config.ResticImage || r.Deadline <= 0 || r.Deadline != o.config.WorkerActiveDeadline || r.PrepareUntil.IsZero() ||
		string(r.RunID) != a[run.AnnotationLastBackupRun] || r.CompletedAt != a[run.AnnotationLastBackupCompletedAt] {
		return r, fmt.Errorf("inconsistent verification handoff or changed worker image/deadline")
	}
	if _, err = run.ParseMilestoneTime(r.CompletedAt); err != nil {
		return r, err
	}
	if err = r.Inputs.validate(pvc); err != nil {
		return r, err
	}
	w, err := run.ParseCapacityWarning(a[run.AnnotationVerificationCapacityWarning])
	if err != nil {
		return r, err
	}
	want := r.warning()
	if r.Resolved && w.Verified != "" {
		if r.Job == "" || r.Pod == "" || w.SnapshotID == r.SnapshotID {
			return r, fmt.Errorf("missing retry identity or unchanged verified snapshot")
		}
		want.SnapshotID = w.SnapshotID
		want.Verified = resource.NewQuantity(r.Target.Bytes, resource.BinarySI).String()
	}
	if w != want || (!r.Resolved && r.Pod != "") || (r.Pod != "" && r.Job == "") {
		return r, fmt.Errorf("inconsistent verification warning or worker evidence")
	}
	if r.Target.Bytes != 0 || r.Target.VolumeName != "" || r.Job != "" {
		q, err := run.ParseCapacity(w.Retry)
		if err != nil || r.Target.UID == "" || r.Target.VolumeName == "" || q.CmpInt64(r.Target.Bytes) > 0 || r.Target.VolumeName == r.Inputs.First.VolumeName || r.Target.VolumeName == r.Inputs.Clone.VolumeName {
			return r, fmt.Errorf("inconsistent retry binding")
		}
	}
	if worker.Job != nil {
		if worker.Identity != r.identity(pvc, o.config.ClusterName) {
			return r, fmt.Errorf("different worker during verification retry")
		}
		switch worker.Job.Name {
		case resourceName("backup", pvc.Name, r.RunID):
			if r.Resolved || !worker.Terminal || worker.Job.UID != r.FirstJob || r.Target.UID != "" {
				return r, fmt.Errorf("unexpected original backup Job")
			}
		case resourceName("verify-retry", pvc.Name, r.RunID):
			if r.Target.Bytes <= 0 || (r.Job != "" && worker.Job.UID != r.Job) || worker.Job.UID == "" || (r.Resolved && (r.Job == "" || !worker.Terminal)) {
				return r, fmt.Errorf("unexpected retry Job")
			}
			r.observedJob = worker.Job
		default:
			return r, fmt.Errorf("unknown Job during verification retry")
		}
	}
	return r, nil
}

func (r verificationRetry) identity(pvc *corev1.PersistentVolumeClaim, cluster string) kube.ManagedIdentity {
	return kube.ManagedIdentity{Instance: cluster, RunID: r.RunID, SourcePVC: pvc.Name, Operation: run.OperationBackup}
}

func (r verificationRetry) workerSpec(pvc *corev1.PersistentVolumeClaim, id kube.ManagedIdentity, retry bool) (kube.WorkerSpec, error) {
	ref, err := repositoryRef(id.Instance, pvc.Namespace, pvc.Name)
	if err != nil {
		return kube.WorkerSpec{}, err
	}
	v := r.Inputs
	spec := kube.WorkerSpec{
		Name: resourceName("backup", pvc.Name, r.RunID), Namespace: pvc.Namespace, Identity: id, Image: r.Image,
		Args: []string{"backup"}, ActiveDeadline: r.Deadline, JobUID: r.FirstJob,
		ClonePVCName: resourceName("clone", pvc.Name, r.RunID), VerificationPVCName: resourceName("verify", pvc.Name, r.RunID),
	}
	if !retry {
		raw, err := json.Marshal(v)
		spec.CapacityContext = string(raw)
		spec.Env = backupWorkerEnv(ref, r.RunID, v.Initialize, true, v.Policy, v.Prune)
		return spec, err
	}
	spec.JobUID = r.Job
	spec.Name = resourceName("verify-retry", pvc.Name, r.RunID)
	spec.Args = []string{restic.VerifyRetryCommand}
	spec.VerificationPVCName = resourceName("verify-more", pvc.Name, r.RunID)
	spec.Env = append(workerIdentityEnv(ref, r.RunID),
		corev1.EnvVar{Name: "RESTIC_WORKER_SNAPSHOT", Value: r.SnapshotID},
		corev1.EnvVar{Name: "RESTIC_WORKER_BACKUP_COMPLETED_AT", Value: r.CompletedAt},
		corev1.EnvVar{Name: "RESTIC_WORKER_VERIFY", Value: "true"},
		corev1.EnvVar{Name: "RESTIC_WORKER_KEEP_DAILY", Value: fmt.Sprint(v.Policy.KeepDaily)},
		corev1.EnvVar{Name: "RESTIC_WORKER_KEEP_WEEKLY", Value: fmt.Sprint(v.Policy.KeepWeekly)},
		corev1.EnvVar{Name: "RESTIC_WORKER_PRUNE", Value: fmt.Sprint(v.Prune)})
	return spec, nil
}

func retryPreconditions(p *corev1.PersistentVolumeClaim) map[string]*string {
	expected := backupPreconditions(p.Annotations)
	expected[run.AnnotationVerificationCleanup] = nil
	expected[run.AnnotationVerificationRetry] = observed(p, run.AnnotationVerificationRetry)
	expected[run.AnnotationVerificationCapacityWarning] = observed(p, run.AnnotationVerificationCapacityWarning)
	return expected
}

// Keep the Job and input volumes through all result and milestone writes.
// A failed compare-and-patch is resumed by rereading the durable pins.
func (o *Orchestrator) saveRetry(ctx context.Context, p *corev1.PersistentVolumeClaim, r verificationRetry, result run.Result, validate func(*corev1.PersistentVolumeClaim) error, problems ...run.ProblemReason) (*corev1.PersistentVolumeClaim, error) {
	raw, err := r.encode()
	if err != nil {
		return nil, err
	}
	set := map[string]string{run.AnnotationVerificationRetry: raw}
	expected := retryPreconditions(p)
	if result.Verification.Succeeded {
		w := r.warning()
		w.SnapshotID = result.BackupSnapshotID
		w.Verified = resource.NewQuantity(r.Target.Bytes, resource.BinarySI).String()
		set[run.AnnotationVerificationCapacityWarning], err = w.Encode()
		if err != nil {
			return nil, err
		}
		set[run.AnnotationLastVerificationCompletedAt] = result.VerificationCompletedAt
	}
	if result.Prune.Succeeded {
		set[run.AnnotationLastPruneCompletedAt] = result.PruneCompletedAt
	}
	for _, key := range []string{run.AnnotationLastVerificationCompletedAt, run.AnnotationLastPruneCompletedAt} {
		if at, ok := set[key]; ok {
			expected[key] = observed(p, key)
			if prev := expected[key]; prev != nil {
				old, e := run.ParseMilestoneTime(*prev)
				next, ne := run.ParseMilestoneTime(at)
				if e != nil || ne != nil || old.After(next) {
					return nil, fmt.Errorf("incompatible milestone %s", key)
				}
			}
		}
	}
	if len(problems) > 0 && o.tracksProblems(p) {
		set[run.AnnotationBackupProblems], err = mergeProblems(p.Annotations, r.RunID, problems)
		if err != nil {
			return nil, err
		}
	}
	updated, err := o.kube.ValidateAndPatchPVCAnnotations(ctx, p, expected, set, validate)
	if err != nil {
		return nil, o.backupFailure(ctx, p, r.RunID, err, run.ProblemMilestoneRecordingFailed)
	}
	return updated, nil
}

func (o *Orchestrator) continueVerification(ctx context.Context, slot *workerSlot, p *corev1.PersistentVolumeClaim, r verificationRetry) error {
	id := r.identity(p, o.config.ClusterName)
	snapshot, clone, first, err := r.Inputs.specs(p, id)
	if err != nil {
		return err
	}
	initial, err := r.workerSpec(p, id, false)
	if err != nil {
		return err
	}
	spec, err := r.workerSpec(p, id, true)
	if err != nil {
		return err
	}
	w := r.warning()
	size, capacityErr := run.ParseCapacity(w.Retry)
	extra := kube.ManagedPVCSpec{Name: spec.VerificationPVCName, SourcePVC: p, Identity: id, StorageCapacity: size, Verification: true}
	if r.Resolved {
		return o.finishVerification(ctx, p, r)
	}
	if err = o.validateReference(ctx, snapshot, clone, r.Inputs); err != nil {
		return err
	}
	stopRetry := func(cause error, reason run.ProblemReason) error {
		r.Resolved = true
		updated, e := o.saveRetry(ctx, p, r, run.Result{}, nil, reason)
		if e != nil {
			return errors.Join(cause, e)
		}
		return errors.Join(cause, o.finishVerification(ctx, updated, r))
	}
	if r.Target.Bytes == 0 {
		if err := slot.waitForSlot(ctx); err != nil {
			return err
		}
		remaining := r.PrepareUntil.Sub(o.now())
		prep, cancel := context.WithTimeout(ctx, remaining)
		defer cancel()
		reconcile := prep
		if remaining <= 0 {
			// An expired handoff may still have a first Job, Pod or
			// either scratch claim. Only reconciliation gets a fresh timeout.
			var stop context.CancelFunc
			reconcile, stop = context.WithTimeout(ctx, r.Deadline)
			defer stop()
		}
		if r.Target.UID == "" {
			if err = o.kube.DeletePinnedWorker(reconcile, initial, r.FirstJob, r.FirstPod, o.pollInterval); err != nil {
				return o.backupFailure(ctx, p, r.RunID, err, run.ProblemCleanupFailed)
			}
			if err = o.kube.DeletePinnedPVC(reconcile, first, r.Inputs.First, o.pollInterval); err != nil {
				return o.backupFailure(ctx, p, r.RunID, err, run.ProblemCleanupFailed)
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if capacityErr != nil {
			return stopRetry(capacityErr, run.ProblemVerificationVolumeFailed)
		}
		binding, err := o.kube.LookupManagedPVC(reconcile, extra)
		if err != nil {
			return o.backupFailure(ctx, p, r.RunID, err, run.ProblemVerificationVolumeFailed)
		}
		if r.Target.UID != "" && r.Target.UID != binding.UID {
			return o.backupFailure(ctx, p, r.RunID, fmt.Errorf("pinned retry PVC disappeared or was replaced"), run.ProblemVerificationVolumeFailed)
		}
		if binding.UID == "" {
			if prep.Err() != nil {
				return stopRetry(prep.Err(), run.ProblemVerificationVolumeFailed)
			}
			binding.UID, err = o.kube.EnsureManagedPVC(prep, extra)
			if err != nil {
				if kube.IsCreateRefused(err) {
					return stopRetry(err, run.ProblemVerificationVolumeFailed)
				}
				return o.backupFailure(ctx, p, r.RunID, err, run.ProblemVerificationVolumeFailed)
			}
		}
		if binding.Bytes == 0 {
			if binding.VolumeName == r.Inputs.First.VolumeName || binding.VolumeName == r.Inputs.Clone.VolumeName {
				return fmt.Errorf("retry PVC was assigned an existing input volume")
			}
			if r.Target.UID == "" {
				r.Target.UID = binding.UID
				p, err = o.saveRetry(ctx, p, r, run.Result{}, nil)
				if err != nil {
					return err
				}
			}
			if err = o.kube.WaitForManagedPVCBound(prep, p.Namespace, extra.Name, id, o.pollInterval); err != nil {
				if ctx.Err() == nil && errors.Is(prep.Err(), context.DeadlineExceeded) {
					return stopRetry(err, run.ProblemVerificationVolumeFailed)
				}
				return o.backupFailure(ctx, p, r.RunID, err, run.ProblemVerificationVolumeFailed)
			}
			binding, err = o.kube.ManagedPVCBinding(prep, extra, r.Target)
			if err != nil {
				return o.backupFailure(ctx, p, r.RunID, err, run.ProblemVerificationVolumeFailed)
			}
		}
		if binding.Bytes <= r.Inputs.First.Bytes || binding.VolumeName == r.Inputs.First.VolumeName || binding.VolumeName == r.Inputs.Clone.VolumeName {
			return fmt.Errorf("retry PVC is not a fresh larger volume")
		}
		r.Target = binding
		p, err = o.saveRetry(ctx, p, r, run.Result{}, nil)
		if err != nil {
			return err
		}
	}
	p, err = o.refreshRetryInputs(ctx, p, r, extra)
	if err != nil {
		return err
	}
	if r.Job == "" {
		r.Job, err = o.kube.LookupRetryWorker(ctx, spec, r.observedJob)
		if err != nil {
			return o.backupFailure(ctx, p, r.RunID, err, run.ProblemWorkerFailed)
		}
		if r.Job == "" {
			if err := slot.waitForSlot(ctx); err != nil {
				return err
			}
			if !o.now().Before(r.PrepareUntil) {
				return stopRetry(context.DeadlineExceeded, run.ProblemVerificationVolumeFailed)
			}
			// Lost create responses are reconciled by deterministic name. The worker
			// also exclusively claims an untouched directory on the pinned volume.
			job, err := o.kube.CreateWorker(ctx, spec)
			if err != nil {
				if kube.IsCreateRefused(err) {
					return stopRetry(err, run.ProblemWorkerFailed)
				}
				uid, lookupErr := o.kube.LookupWorker(ctx, spec)
				if lookupErr != nil || uid == "" {
					return o.backupFailure(ctx, p, r.RunID, errors.Join(err, lookupErr), run.ProblemWorkerFailed)
				}
				r.Job = uid
			} else {
				r.Job = job.UID
			}
			if r.Job == "" {
				return fmt.Errorf("retry Job has no UID")
			}
		}
		p, err = o.saveRetry(ctx, p, r, run.Result{}, nil)
		if err != nil {
			return err
		}
	}
	spec.JobUID = r.Job
	worker, pod, err := o.kube.WaitForManagedWorker(ctx, spec, o.pollInterval)
	if err != nil {
		if errors.Is(err, kube.ErrPinnedWorkerGone) {
			return stopRetry(err, run.ProblemWorkerResultFailed)
		}
		return o.backupFailure(ctx, p, r.RunID, err, run.ProblemWorkerFailed)
	}
	r.Pod = pod.UID
	return o.recordRetryResult(ctx, p, r, worker, extra)
}

func (o *Orchestrator) validateRetryInputs(ctx context.Context, p *corev1.PersistentVolumeClaim, r verificationRetry, extra kube.ManagedPVCSpec) error {
	snapshot, clone, _, err := r.Inputs.specs(p, extra.Identity)
	if err != nil {
		return err
	}
	if err = o.validateReference(ctx, snapshot, clone, r.Inputs); err != nil {
		return err
	}
	extra.SourcePVC = p
	_, err = o.kube.ManagedPVCBinding(ctx, extra, r.Target)
	return err
}

func (o *Orchestrator) refreshRetryInputs(ctx context.Context, p *corev1.PersistentVolumeClaim, r verificationRetry, extra kube.ManagedPVCSpec) (*corev1.PersistentVolumeClaim, error) {
	if err := o.validateRetryInputs(ctx, p, r, extra); err != nil {
		return nil, err
	}
	fresh, err := o.kube.RefreshPVC(ctx, p)
	if err != nil {
		return nil, err
	}
	if fresh.DeletionTimestamp != nil || observed(fresh, run.AnnotationVerificationCleanup) != nil || !sameBackupBaseline(fresh.Annotations, p.Annotations) ||
		fresh.Annotations[run.AnnotationVerificationRetry] != p.Annotations[run.AnnotationVerificationRetry] ||
		fresh.Annotations[run.AnnotationVerificationCapacityWarning] != p.Annotations[run.AnnotationVerificationCapacityWarning] {
		return nil, fmt.Errorf("verification handoff changed")
	}
	if _, current := fresh.Annotations[run.AnnotationCurrentRun]; current {
		return nil, fmt.Errorf("a backup appeared during verification handoff")
	}
	return fresh, nil
}

func (o *Orchestrator) recordRetryResult(ctx context.Context, p *corev1.PersistentVolumeClaim, r verificationRetry, worker kube.ManagedWorker, extra kube.ManagedPVCSpec) error {
	evidence, err := o.kube.RetryWorkerResult(ctx, worker)
	var problems []run.ProblemReason
	if err != nil {
		if !errors.Is(err, kube.ErrUnreadableWorkerResult) {
			return o.backupFailure(ctx, p, r.RunID, err, run.ProblemWorkerResultFailed)
		}
		// The first result already proved the exact backup. Neither the tags nor
		// a replacement invocation can prove the missing component timestamps.
		problems = []run.ProblemReason{run.ProblemWorkerResultFailed}
	} else {
		result := evidence.Result
		if evidence.ContradictoryStatus || !result.Backup.Succeeded || result.BackupCompletedAt != r.CompletedAt || !result.Verification.Attempted ||
			(result.BackupSnapshotID == r.SnapshotID) == result.Verification.Succeeded {
			return o.backupFailure(ctx, p, r.RunID, fmt.Errorf("contradictory retry result"), run.ProblemWorkerResultFailed)
		}
		problems = backupWorkerProblems(worker, result)
		if slices.Contains(problems, run.ProblemWorkerResultFailed) {
			return o.backupFailure(ctx, p, r.RunID, fmt.Errorf("retry result contradicts requested components"), run.ProblemWorkerResultFailed)
		}
		if result.ErrorCode == run.RestoreTargetENOSPC {
			// The dedicated warning already identifies the unresolved shortfall.
			problems = nil
		}
	}
	// Keep the pre-wait milestone preconditions, but recheck the actual
	// volumes on every attempt, including after a source patch conflict.
	validate := func(current *corev1.PersistentVolumeClaim) error {
		return o.validateRetryInputs(ctx, current, r, extra)
	}
	r.Resolved = true
	updated, writeErr := o.saveRetry(ctx, p, r, evidence.Result, validate, problems...)
	if writeErr != nil {
		return errors.Join(err, writeErr)
	}
	w := r.warning()
	o.logger.Warn("larger verification outcome", "namespace", p.Namespace, "pvc", p.Name, "run_id", r.RunID,
		"snapshot_id", evidence.BackupSnapshotID, "initial_bound", w.Bound, "retry_request", w.Retry, "retry_bound_bytes", r.Target.Bytes,
		"verification", evidence.Verification, "retention", evidence.Retention, "prune", evidence.Prune,
		"problems", problems, "error_code", evidence.ErrorCode, "error", evidence.Error)
	return errors.Join(err, o.finishVerification(ctx, updated, r))
}

// A retiredVerification identifies a durable cleanup even when joined with
// other errors. The initial shortfall still makes the invocation unsuccessful.
type retiredVerification struct{ error }

func (o *Orchestrator) finishVerification(ctx context.Context, p *corev1.PersistentVolumeClaim, r verificationRetry) error {
	if !r.Resolved {
		return fmt.Errorf("refusing cleanup of unresolved verification retry")
	}
	w, err := run.ParseCapacityWarning(p.Annotations[run.AnnotationVerificationCapacityWarning])
	if err != nil {
		return err
	}
	shortfall := fmt.Errorf("%s: run %s failed at %s, retry request %s, verified capacity %q", w.Reason(), r.RunID, w.Bound, w.Retry, w.Verified)
	if err = o.cleanupRetry(ctx, p, r, w); err != nil {
		return errors.Join(shortfall, o.backupFailure(ctx, p, r.RunID, err, run.ProblemCleanupFailed))
	}
	return &retiredVerification{shortfall}
}

func (o *Orchestrator) cleanupRetry(ctx context.Context, p *corev1.PersistentVolumeClaim, r verificationRetry, w run.CapacityWarning) error {
	ctx, cancel := context.WithTimeout(ctx, r.Deadline)
	defer cancel()
	id := r.identity(p, o.config.ClusterName)
	snapshot, clone, _, err := r.Inputs.specs(p, id)
	if err != nil {
		return err
	}
	spec, err := r.workerSpec(p, id, true)
	if err != nil {
		return err
	}
	if r.Job != "" {
		if err := o.kube.DeletePinnedWorker(ctx, spec, r.Job, r.Pod, o.pollInterval); err != nil {
			return err
		}
	}
	if r.Target.UID != "" {
		size, err := run.ParseCapacity(w.Retry)
		if err != nil {
			return err
		}
		extra := kube.ManagedPVCSpec{Name: spec.VerificationPVCName, SourcePVC: p, Identity: id, StorageCapacity: size, Verification: true}
		if err := o.kube.DeletePinnedPVC(ctx, extra, r.Target, o.pollInterval); err != nil {
			return err
		}
	}
	if err := o.kube.DeletePinnedPVC(ctx, clone, r.Inputs.Clone, o.pollInterval); err != nil {
		return err
	}
	if err := o.kube.DeletePinnedSnapshot(ctx, snapshot, r.Inputs.Snapshot, o.pollInterval); err != nil {
		return err
	}
	_, err = o.kube.CompareAndPatchPVCAnnotations(ctx, p, retryPreconditions(p), nil, run.AnnotationVerificationRetry)
	return err
}

// A retired retry reports the initial shortfall even if the larger attempt
// succeeded. A saved retry that may still dispatch needs a current slot.
func (o *Orchestrator) resumeVerification(ctx context.Context, p pvcWork, fresh *corev1.PersistentVolumeClaim, worker kube.ManagedWorker, raw string) (failure, returned error) {
	if o.config.Mode != config.ModeNormal {
		p.slot.preserve()
		return nil, fmt.Errorf("pending verification retry requires normal backup recovery")
	}
	retry, err := o.readVerificationRetry(fresh, raw, worker)
	if err != nil {
		p.slot.preserve()
		return nil, err
	}
	err = o.continueVerification(ctx, p.slot, fresh, retry)
	var retired *retiredVerification
	if !errors.As(err, &retired) {
		p.slot.preserve()
		return nil, err
	}
	if refreshErr := p.slot.refresh(ctx); refreshErr != nil {
		p.slot.preserve()
		return err, refreshErr
	}
	p.slot.release()
	return err, nil
}
