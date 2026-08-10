package orchestrator

import (
	"context"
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

func (o *Orchestrator) restore(ctx context.Context, pvc *corev1.PersistentVolumeClaim, inspections []kube.ManagedInspection, canCreate bool) (bool, error) {
	ref, err := repositoryRef(o.config.ClusterName, pvc.Namespace, pvc.Name)
	if err != nil {
		return false, err
	}
	requested, err := config.RestoreSnapshotOverride(pvc.Annotations)
	if err != nil {
		return false, err
	}
	result, ready, created, err := o.inspect(ctx, pvc, ref, run.OperationRestore, "", requested, inspections, canCreate)
	if err != nil || !ready {
		return created, err
	}
	// A terminal inspection is preflight evidence, not a concurrency exemption.
	// In particular, consuming it may not consume a one-shot authorization or
	// replace retained restore history when another active operation owns the
	// final available slot.
	if !canCreate {
		return false, nil
	}
	if result.Status != repository.InspectionRepositoryReadable {
		return false, fmt.Errorf("restore inspection did not find readable repository")
	}
	lookup := result.NewestComplete
	if requested != "" {
		if result.RequestedSnapshot == nil {
			return false, fmt.Errorf("restore inspection omitted requested snapshot")
		}
		lookup = *result.RequestedSnapshot
	}
	if !lookup.Found {
		return false, fmt.Errorf("no requested complete restore snapshot")
	}
	if err = o.kube.AssertPVCUnmounted(ctx, pvc.Namespace, pvc.Name); err != nil {
		return false, err
	}
	id, err := o.ids.New()
	if err != nil {
		return false, err
	}
	allow := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty] == "true"
	if value, present := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty]; present && value != "true" {
		return false, fmt.Errorf("%s must be exactly true when present", run.AnnotationRestoreAllowNonEmpty)
	}
	if allow {
		v := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty]
		if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationRestoreAllowNonEmpty: &v}, nil, run.AnnotationRestoreAllowNonEmpty); err != nil {
			return false, err
		}
	}
	o.logger.Info("restore preflight completed", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "snapshot_id", lookup.Snapshot.ID, "non_empty_authorized", allow)
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: run.OperationRestore}
	_, err = o.kube.CreateWorker(ctx, kube.WorkerSpec{Name: resourceName("restore", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity, Image: o.config.ResticImage, Args: []string{"restore"}, Env: restoreWorkerEnv(ref, id, lookup.Snapshot.ID, allow), ActiveDeadline: o.config.WorkerActiveDeadline, TargetPVCName: pvc.Name})
	if err == nil {
		o.logger.Info("restore worker dispatched", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", id, "snapshot_id", lookup.Snapshot.ID, "job", resourceName("restore", pvc.Name, id))
	}
	return err == nil, err
}
