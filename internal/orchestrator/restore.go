package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
)

func restoreWorkerEnv(ref repository.RepositoryRef, id run.ID, snapshot string, allowNonEmpty bool) []corev1.EnvVar {
	return append(workerIdentityEnv(ref, id), corev1.EnvVar{Name: "RESTIC_WORKER_SNAPSHOT", Value: snapshot}, corev1.EnvVar{Name: "RESTIC_WORKER_ALLOW_NON_EMPTY", Value: fmt.Sprint(allowNonEmpty)})
}

// authorizeRestoreWorker keeps restore snapshot selection, mount safety, and
// one-shot non-empty authorization in restore.go.  The lifecycle runner owns
// the subsequent exact worker rendezvous and terminal handling.
func (o *Orchestrator) authorizeRestoreWorker(ctx context.Context, pvc *corev1.PersistentVolumeClaim, ref repository.RepositoryRef, requested string, result repository.InspectionResult) (pvcWorkerAuthorization, error) {
	if result.Status != repository.InspectionRepositoryReadable {
		return pvcWorkerAuthorization{}, fmt.Errorf("restore inspection did not find readable repository")
	}
	lookup := result.NewestComplete
	if requested != "" {
		if result.RequestedSnapshot == nil {
			return pvcWorkerAuthorization{}, fmt.Errorf("restore inspection omitted requested snapshot")
		}
		lookup = *result.RequestedSnapshot
	}
	if !lookup.Found {
		return pvcWorkerAuthorization{}, fmt.Errorf("no requested complete restore snapshot")
	}
	current, err := o.kube.RefreshPVC(ctx, pvc)
	if err != nil {
		return pvcWorkerAuthorization{}, err
	}
	for _, key := range []string{run.AnnotationRestoreSnapshot, run.AnnotationRestoreAllowNonEmpty, run.AnnotationRestoreCapacity, run.AnnotationVerificationRetry} {
		before, had := pvc.Annotations[key]
		now, has := current.Annotations[key]
		if had != has || now != before {
			return pvcWorkerAuthorization{}, fmt.Errorf("%s changed during restore inspection", key)
		}
	}
	pvc = current
	capacity, err := run.ConfiguredCapacity(pvc.Annotations)
	if err != nil {
		return pvcWorkerAuthorization{}, err
	}
	actual, err := kube.RestoreTargetBytes(pvc)
	if err != nil {
		return pvcWorkerAuthorization{}, err
	}
	if capacity != "" {
		required, err := run.ParseCapacity(capacity)
		if err != nil {
			return pvcWorkerAuthorization{}, err
		}
		if required.CmpInt64(actual) > 0 {
			err := fmt.Errorf("%s: bound restore target has %d bytes, requires %s. Provision a larger empty target or complete an operator-managed expansion before restoring", run.RestoreTargetUndersized, actual, capacity)
			return pvcWorkerAuthorization{}, errors.Join(err, o.restoreProblem(ctx, pvc, run.RestoreTargetUndersized))
		}
	}
	if warning, ok := pvc.Annotations[run.AnnotationVerificationCapacityWarning]; ok {
		if w, err := run.ParseCapacityWarning(warning); err == nil {
			o.logger.Warn("outstanding verification capacity warning", "namespace", pvc.Namespace, "pvc", pvc.Name, "reason", w.Reason(), "failed_capacity", w.Bound, "verified_capacity", w.Verified, "target_bytes", actual)
		}
	}
	if err := o.kube.AssertPVCUnmounted(ctx, pvc.Namespace, pvc.Name); err != nil {
		return pvcWorkerAuthorization{}, err
	}
	id, err := o.ids.New()
	if err != nil {
		return pvcWorkerAuthorization{}, err
	}
	allow := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty] == "true"
	if value, present := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty]; present && value != "true" {
		return pvcWorkerAuthorization{}, fmt.Errorf("%s must be exactly true when present", run.AnnotationRestoreAllowNonEmpty)
	}
	if allow {
		v := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty]
		expected := map[string]*string{
			run.AnnotationRestoreAllowNonEmpty: &v,
			run.AnnotationRestoreSnapshot:      observed(pvc, run.AnnotationRestoreSnapshot),
			run.AnnotationRestoreCapacity:      observed(pvc, run.AnnotationRestoreCapacity),
			run.AnnotationVerificationRetry:    nil,
		}
		if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc, expected, nil, run.AnnotationRestoreAllowNonEmpty); err != nil {
			return pvcWorkerAuthorization{}, blockedAuthorizationError(err)
		}
	}
	// Consent may have required a conflict retry. Check the binding and
	// mount again, without ever refunding a consumed authorization.
	if err := o.confirmRestoreTarget(ctx, pvc, actual); err != nil {
		return pvcWorkerAuthorization{}, blockedAuthorizationError(err)
	}
	o.logger.Info("restore preflight completed", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "snapshot_id", lookup.Snapshot.ID, "non_empty_authorized", allow)
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: run.OperationRestore}
	worker := kube.WorkerSpec{
		Name: resourceName("restore", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity,
		Image: o.config.ResticImage, Args: []string{"restore"}, Env: restoreWorkerEnv(ref, id, lookup.Snapshot.ID, allow),
		ActiveDeadline: o.config.WorkerActiveDeadline, TargetPVCName: pvc.Name, TargetPVCUID: pvc.UID,
	}
	o.logger.Info("restore worker authorized", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", id, "snapshot_id", lookup.Snapshot.ID, "job", worker.Name)
	return pvcWorkerAuthorization{Worker: &worker}, nil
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
	if observed(fresh, run.AnnotationRestoreAllowNonEmpty) != nil || observed(fresh, run.AnnotationVerificationRetry) != nil {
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
