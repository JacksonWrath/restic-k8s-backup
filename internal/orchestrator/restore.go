package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
)

func restoreWorkerEnv(ref repository.RepositoryRef, id run.ID, snapshot string, allowNonEmpty bool) []corev1.EnvVar {
	return append(workerIdentityEnv(ref, id), corev1.EnvVar{Name: "RESTIC_WORKER_SNAPSHOT", Value: snapshot}, corev1.EnvVar{Name: "RESTIC_WORKER_ALLOW_NON_EMPTY", Value: fmt.Sprint(allowNonEmpty)})
}

// authorizeRestoreWorker checks the selected snapshot and target before
// consuming overwrite consent. Once consumed, consent stays spent even
// if the final target check or Job creation fails.
func (o *Orchestrator) authorizeRestoreWorker(ctx context.Context, pvc *corev1.PersistentVolumeClaim, ref repository.RepositoryRef, requested string, result repository.InspectionResult) (kube.WorkerSpec, error) {
	if result.Status != repository.InspectionRepositoryReadable {
		return kube.WorkerSpec{}, fmt.Errorf("restore inspection did not find readable repository")
	}
	lookup := result.NewestComplete
	if requested != "" {
		if result.RequestedSnapshot == nil {
			return kube.WorkerSpec{}, fmt.Errorf("restore inspection omitted requested snapshot")
		}
		lookup = *result.RequestedSnapshot
	}
	if !lookup.Found {
		return kube.WorkerSpec{}, fmt.Errorf("no requested complete restore snapshot")
	}
	current, err := o.kube.RefreshPVC(ctx, pvc)
	if err != nil {
		return kube.WorkerSpec{}, err
	}
	for _, key := range []string{run.AnnotationRestoreSnapshot, run.AnnotationRestoreAllowNonEmpty, run.AnnotationRestoreCapacity, run.AnnotationVerificationRetry, run.AnnotationVerificationCleanup} {
		before, had := pvc.Annotations[key]
		now, has := current.Annotations[key]
		if had != has || now != before {
			return kube.WorkerSpec{}, fmt.Errorf("%s changed during restore inspection", key)
		}
	}
	pvc = current
	capacity, err := run.ConfiguredCapacity(pvc.Annotations)
	if err != nil {
		return kube.WorkerSpec{}, err
	}
	actual, err := kube.RestoreTargetBytes(pvc)
	if err != nil {
		return kube.WorkerSpec{}, err
	}
	if capacity != "" {
		required, err := run.ParseCapacity(capacity)
		if err != nil {
			return kube.WorkerSpec{}, err
		}
		if required.CmpInt64(actual) > 0 {
			err := fmt.Errorf("%s: bound restore target has %d bytes, requires %s. Provision a larger empty target or complete an operator-managed expansion before restoring", run.RestoreTargetUndersized, actual, capacity)
			return kube.WorkerSpec{}, errors.Join(err, o.restoreProblem(ctx, pvc, run.RestoreTargetUndersized))
		}
	}
	if warning, ok := pvc.Annotations[run.AnnotationVerificationCapacityWarning]; ok {
		if w, err := run.ParseCapacityWarning(warning); err == nil {
			o.logger.Warn("outstanding verification capacity warning", "namespace", pvc.Namespace, "pvc", pvc.Name, "reason", w.Reason(), "failed_capacity", w.Bound, "verified_capacity", w.Verified, "target_bytes", actual)
		}
	}
	if err := o.kube.AssertPVCUnmounted(ctx, pvc.Namespace, pvc.Name); err != nil {
		return kube.WorkerSpec{}, err
	}
	id, err := o.ids.New()
	if err != nil {
		return kube.WorkerSpec{}, err
	}
	allow := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty] == "true"
	if value, present := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty]; present && value != "true" {
		return kube.WorkerSpec{}, fmt.Errorf("%s must be exactly true when present", run.AnnotationRestoreAllowNonEmpty)
	}
	if allow {
		v := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty]
		expected := map[string]*string{
			run.AnnotationRestoreAllowNonEmpty: &v,
			run.AnnotationRestoreSnapshot:      observed(pvc, run.AnnotationRestoreSnapshot),
			run.AnnotationRestoreCapacity:      observed(pvc, run.AnnotationRestoreCapacity),
			run.AnnotationVerificationRetry:    nil,
			run.AnnotationVerificationCleanup:  nil,
		}
		if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc, expected, nil, run.AnnotationRestoreAllowNonEmpty); err != nil {
			return kube.WorkerSpec{}, err
		}
	}
	// Consent may have required a conflict retry. Check the binding and
	// mount again, without ever refunding a consumed authorization.
	if err := o.confirmRestoreTarget(ctx, pvc, actual); err != nil {
		return kube.WorkerSpec{}, err
	}
	o.logger.Info("restore preflight completed", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "snapshot_id", lookup.Snapshot.ID, "non_empty_authorized", allow)
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: run.OperationRestore}
	worker := kube.WorkerSpec{
		Name: resourceName("restore", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity,
		Image: o.config.ResticImage, Args: []string{"restore"}, Env: restoreWorkerEnv(ref, id, lookup.Snapshot.ID, allow),
		ActiveDeadline: o.config.WorkerActiveDeadline, TargetPVCName: pvc.Name, TargetPVCUID: pvc.UID,
	}
	o.logger.Info("restore worker authorized", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", id, "snapshot_id", lookup.Snapshot.ID, "job", worker.Name)
	return worker, nil
}

func (o *Orchestrator) confirmRestoreTarget(ctx context.Context, original *corev1.PersistentVolumeClaim, size int64) error {
	fresh, err := o.kube.RefreshPVC(ctx, original)
	if err != nil {
		return err
	}
	for _, key := range []string{run.AnnotationRestoreSnapshot, run.AnnotationRestoreCapacity} {
		before, had := original.Annotations[key]
		now, has := fresh.Annotations[key]
		if had != has || now != before {
			return fmt.Errorf("%s changed during restore authorization", key)
		}
	}
	if observed(fresh, run.AnnotationRestoreAllowNonEmpty) != nil || observed(fresh, run.AnnotationVerificationRetry) != nil || observed(fresh, run.AnnotationVerificationCleanup) != nil {
		return fmt.Errorf("restore authorization or verification state changed before dispatch")
	}
	actual, err := kube.RestoreTargetBytes(fresh)
	if err != nil {
		return err
	}
	if actual != size || fresh.Spec.VolumeName != original.Spec.VolumeName {
		return fmt.Errorf("restore target binding changed before dispatch")
	}
	return o.kube.AssertPVCUnmounted(ctx, fresh.Namespace, fresh.Name)
}

func matchesRestoreSnapshot(worker kube.ManagedWorker, snapshot string) bool {
	containers := worker.Job.Spec.Template.Spec.Containers
	if len(containers) != 1 {
		return false
	}
	found := false
	for _, env := range containers[0].Env {
		if env.Name == "RESTIC_WORKER_SNAPSHOT" {
			if found || env.ValueFrom != nil || env.Value != snapshot {
				return false
			}
			found = true
		}
	}
	return found
}

func (o *Orchestrator) restoreProblem(ctx context.Context, pvc *corev1.PersistentVolumeClaim, code string) error {
	expected := map[string]*string{run.AnnotationRestoreCapacityProblem: observed(pvc, run.AnnotationRestoreCapacityProblem)}
	if code == run.RestoreTargetUndersized {
		expected[run.AnnotationRestoreCapacity] = observed(pvc, run.AnnotationRestoreCapacity)
	}
	_, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc, expected, map[string]string{run.AnnotationRestoreCapacityProblem: code})
	return err
}

type restoredSnapshot struct {
	id               string
	clearedSelection bool
	// Keep the worker until a surviving inspection or newest comparison is
	// consumed. A restart can then recover both Jobs without another write.
	retained *kube.ManagedWorker
}

func (o *Orchestrator) restorePVC(ctx context.Context, p pvcWork, previous *repositoryAnswer, restored restoredSnapshot) error {
	requested, err := config.RestoreSnapshotOverride(p.pvc.Annotations)
	if restored.id != "" {
		if err != nil {
			return errors.Join(err, o.cleanupRestore(ctx, p, restored.retained))
		}
		return o.matchRecoveredRestore(ctx, p, requested, restored)
	}
	if err != nil {
		p.slot.release()
		return err
	}
	answer, err := o.inspectRepository(ctx, p, previous, run.OperationRestore, "", requested)
	if err != nil {
		return err
	}
	if err := p.slot.waitForSlot(ctx); err != nil {
		return err
	}
	spec, err := o.authorizeRestoreWorker(ctx, p.pvc, answer.request.Repository, requested, answer.result)
	if err != nil {
		// Preflight may spend consent, but it has not submitted a writer.
		p.slot.release()
		return err
	}
	worker, err := o.startWorker(ctx, spec)
	if err != nil {
		if kube.IsCreateRefused(err) {
			p.slot.release()
		}
		return err
	}
	_, err = o.finishRestore(ctx, p, worker, false, true)
	return err
}

func (o *Orchestrator) matchRecoveredRestore(ctx context.Context, p pvcWork, requested string, restored restoredSnapshot) error {
	fresh, err := o.kube.RefreshPVC(ctx, p.pvc)
	if err != nil {
		p.slot.preserve()
		return err
	}
	outstanding := func(reason string) error {
		return fmt.Errorf("previous restore completed snapshot %s; current restore request remains outstanding: %s", restored.id, reason)
	}
	var mismatch error
	switch {
	case observed(p.pvc, run.AnnotationRestoreAllowNonEmpty) != nil || observed(fresh, run.AnnotationRestoreAllowNonEmpty) != nil:
		mismatch = outstanding("restore consent is pending")
	case !sameAnnotations(p.pvc, fresh, run.AnnotationRestoreCapacity):
		mismatch = outstanding("restore capacity changed")
	case !sameAnnotations(p.pvc, fresh, run.AnnotationRestoreSnapshot) &&
		!(restored.clearedSelection && observed(fresh, run.AnnotationRestoreSnapshot) == nil):
		mismatch = outstanding("snapshot selection changed")
	case requested != "":
		if requested != restored.id {
			mismatch = outstanding("requested snapshot is " + requested)
		}
	default:
		answer, err := o.inspectRepository(ctx, p, nil, run.OperationRestore, "", "")
		if err != nil {
			// Never leave an unfinished comparison detached from its restore Job.
			p.slot.preserve()
			return err
		}
		if answer.result.Status != repository.InspectionRepositoryReadable || !answer.result.NewestComplete.Found ||
			answer.result.NewestComplete.Snapshot.ID != restored.id {
			mismatch = outstanding("the newest complete snapshot could not be confirmed as restored")
		}
		live, err := o.kube.RefreshPVC(ctx, p.pvc)
		if err != nil {
			p.slot.preserve()
			return err
		}
		if !sameAnnotations(p.pvc, live, run.AnnotationRestoreSnapshot, run.AnnotationRestoreAllowNonEmpty, run.AnnotationRestoreCapacity) {
			mismatch = outstanding("restore request changed during comparison")
		}
	}
	return errors.Join(mismatch, o.cleanupRestore(ctx, p, restored.retained))
}

func (o *Orchestrator) resumeRestore(ctx context.Context, p pvcWork, fresh *corev1.PersistentVolumeClaim, worker kube.ManagedWorker, hasInspection bool) (restoredSnapshot, error) {
	spec, err := o.reattachedWorkerSpec(p, worker)
	if err != nil {
		p.slot.preserve()
		return restoredSnapshot{}, err
	}
	uid := worker.Job.Spec.Template.Annotations[kube.RestoreTargetUIDAnnotation]
	if uid == "" || uid != string(fresh.UID) {
		p.slot.preserve()
		return restoredSnapshot{}, fmt.Errorf("restore Job %s does not prove the current target PVC UID", worker.Job.Name)
	}
	spec.TargetPVCName, spec.TargetPVCUID = fresh.Name, fresh.UID
	exact, _, err := o.kube.WaitForReattachedManagedWorker(ctx, spec, o.pollInterval)
	if err != nil {
		p.slot.preserve()
		return restoredSnapshot{}, err
	}
	// A present grant cannot be the one spent by the previous Job.
	unspent := observed(p.pvc, run.AnnotationRestoreAllowNonEmpty) != nil
	compareNewest := o.config.Mode == config.ModeRestoreOnly && !unspent && observed(p.pvc, run.AnnotationRestoreSnapshot) == nil
	return o.finishRestore(ctx, p, exact, compareNewest || hasInspection, !unspent)
}

func (o *Orchestrator) finishRestore(ctx context.Context, p pvcWork, worker kube.ManagedWorker, deferCleanup, clearSelection bool) (restoredSnapshot, error) {
	fresh, err := o.kube.RefreshPVC(ctx, p.pvc)
	if err != nil {
		p.slot.preserve()
		return restoredSnapshot{}, err
	}
	evidence, err := o.kube.WorkerResult(ctx, worker)
	if err != nil {
		p.slot.preserve()
		return restoredSnapshot{}, fmt.Errorf("read terminal restore worker %s: %w", worker.Job.Name, err)
	}
	result := evidence.Result
	if result.Restore.Succeeded && !matchesRestoreSnapshot(worker, result.RestoreSnapshotID) {
		p.slot.preserve()
		return restoredSnapshot{}, fmt.Errorf("restore result does not match the authorized snapshot for Job %s", worker.Job.Name)
	}
	if result.ErrorCode != "" {
		if evidence.ContradictoryStatus || worker.Succeeded {
			p.slot.preserve()
			return restoredSnapshot{}, fmt.Errorf("contradictory worker status for %s", result.ErrorCode)
		}
		o.logTargetExhaustion(fresh, result)
		if err := o.restoreProblem(ctx, fresh, result.ErrorCode); err != nil {
			p.slot.preserve()
			return restoredSnapshot{}, err
		}
	}
	failure := o.logWorkerResult(fresh, worker, result, nil)
	if failure == nil && (!result.Restore.Succeeded || evidence.ContradictoryStatus) {
		failure = fmt.Errorf("terminal restore worker %s did not confirm success", worker.Job.Name)
	}
	var restored restoredSnapshot
	if result.Restore.Succeeded {
		restored.id = result.RestoreSnapshotID
		restored.clearedSelection, err = o.recordRestore(ctx, p.pvc, fresh, result, clearSelection)
		if err != nil {
			p.slot.preserve()
			return restoredSnapshot{}, errors.Join(failure, err)
		}
	}
	if deferCleanup && failure == nil {
		restored.retained = &worker
		return restored, nil
	}
	return restored, errors.Join(failure, o.cleanupRestore(ctx, p, &worker))
}

func (o *Orchestrator) recordRestore(ctx context.Context, request, fresh *corev1.PersistentVolumeClaim, result run.Result, clearSelection bool) (bool, error) {
	values := map[string]string{
		run.AnnotationLastRestoreSnapshot:    result.RestoreSnapshotID,
		run.AnnotationLastRestoreCompletedAt: result.RestoreCompletedAt,
	}
	projected, err := o.kube.CompareAndPatchPVCAnnotations(ctx, fresh,
		map[string]*string{run.AnnotationRestoreCapacityProblem: observed(fresh, run.AnnotationRestoreCapacityProblem)},
		values, run.AnnotationRestoreCapacityProblem)
	if err != nil {
		return false, fmt.Errorf("record restore milestone: %w", err)
	}
	o.logger.Info("restore PVC milestone recorded", "cluster", o.config.ClusterName, "namespace", fresh.Namespace, "pvc", fresh.Name, "run_id", result.RunID, "snapshot_id", result.RestoreSnapshotID, "completed_at", result.RestoreCompletedAt)

	if !clearSelection || request.Annotations[run.AnnotationRestoreSnapshot] != result.RestoreSnapshotID ||
		!sameAnnotations(request, projected, run.AnnotationRestoreSnapshot, run.AnnotationRestoreCapacity) ||
		observed(projected, run.AnnotationRestoreAllowNonEmpty) != nil {
		return false, nil
	}
	expected := map[string]*string{
		run.AnnotationRestoreSnapshot:      &result.RestoreSnapshotID,
		run.AnnotationRestoreAllowNonEmpty: nil,
		run.AnnotationRestoreCapacity:      observed(request, run.AnnotationRestoreCapacity),
	}
	for key, value := range values {
		expected[key] = ptr(value)
	}
	_, err = o.kube.CompareAndPatchPVCAnnotations(ctx, projected, expected, nil, run.AnnotationRestoreSnapshot)
	if errors.Is(err, kube.ErrPVCAnnotationPrecondition) {
		// The result is already durable. Preserve the changed request.
		return false, nil
	}
	return err == nil, err
}

func (o *Orchestrator) cleanupRestore(ctx context.Context, p pvcWork, worker *kube.ManagedWorker) error {
	if worker == nil {
		p.slot.release()
		return nil
	}
	if err := o.kube.DeleteObservedWorker(ctx, *worker, o.pollInterval); err != nil {
		p.slot.preserve()
		return fmt.Errorf("cleanup terminal restore worker %s: %w", worker.Job.Name, err)
	}
	o.logWorkerCleanup(p.pvc, *worker)
	err := p.slot.refresh(ctx)
	if err == nil {
		p.slot.release()
	}
	return err
}
