package orchestrator

import (
	"context"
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
		if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationRestoreAllowNonEmpty: &v}, nil, run.AnnotationRestoreAllowNonEmpty); err != nil {
			return pvcWorkerAuthorization{}, blockedAuthorizationError(err)
		}
	}
	o.logger.Info("restore preflight completed", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "snapshot_id", lookup.Snapshot.ID, "non_empty_authorized", allow)
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: run.OperationRestore}
	worker := kube.WorkerSpec{Name: resourceName("restore", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity, Image: o.config.ResticImage, Args: []string{"restore"}, Env: restoreWorkerEnv(ref, id, lookup.Snapshot.ID, allow), ActiveDeadline: o.config.WorkerActiveDeadline, TargetPVCName: pvc.Name}
	o.logger.Info("restore worker authorized", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", id, "snapshot_id", lookup.Snapshot.ID, "job", worker.Name)
	return pvcWorkerAuthorization{Worker: &worker}, nil
}
