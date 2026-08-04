package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
)

type terminalEvidence int

const (
	terminalEvidenceNone terminalEvidence = iota
	terminalEvidenceKnown
	terminalEvidenceUncertain
)

// reconcileTerminalWorkers returns uncertainty separately so callers cannot
// delete or replace a worker whose terminal evidence could not be consumed.
func (o *Orchestrator) reconcileTerminalWorkers(ctx context.Context, pvc *corev1.PersistentVolumeClaim, workers []kube.ManagedWorker) (terminalEvidence, error) {
	var all error
	known := false
	for _, worker := range workers {
		if worker.Identity.SourcePVC != pvc.Name || !worker.Terminal {
			continue
		}
		known = true
		result, err := o.kube.WorkerResult(ctx, pvc.Namespace, worker.Job.Name, worker.Identity)
		if err != nil {
			return terminalEvidenceUncertain, fmt.Errorf("read terminal %s worker %s: %w", worker.Identity.Operation, worker.Job.Name, err)
		}
		o.logger.Info("PVC worker terminal result", "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "snapshot", result.BackupSnapshotID, "backup", result.Backup, "verification", result.Verification, "retention", result.Retention, "prune", result.Prune, "restore", result.Restore)
		if err := o.projectWorkerMilestones(ctx, pvc, result); err != nil {
			return terminalEvidenceUncertain, fmt.Errorf("record terminal %s worker %s: %w", worker.Identity.Operation, worker.Job.Name, err)
		}
		if result.Operation == run.OperationBackup {
			if err := o.cleanupBackupArtifacts(ctx, pvc.Namespace, worker.Identity); err != nil {
				all = errors.Join(all, err)
			}
		}
		if !worker.Succeeded {
			o.logger.Error("terminal worker failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", worker.Identity.Operation, "job", worker.Job.Name)
			all = errors.Join(all, fmt.Errorf("terminal %s worker %s failed", worker.Identity.Operation, worker.Job.Name))
		}
	}
	if known {
		return terminalEvidenceKnown, all
	}
	return terminalEvidenceNone, all
}

func (o *Orchestrator) projectWorkerMilestones(ctx context.Context, pvc *corev1.PersistentVolumeClaim, result run.Result) error {
	if result.Operation == run.OperationBackup && result.Backup.Succeeded {
		if pvc.Annotations[run.AnnotationCurrentRun] == string(result.RunID) {
			if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationCurrentRun: ptr(string(result.RunID))}, map[string]string{run.AnnotationLastBackupRun: string(result.RunID), run.AnnotationLastBackupCompletedAt: result.BackupCompletedAt}, run.AnnotationCurrentRun); err != nil {
				return err
			}
		}
		if result.Verification.Succeeded {
			if err := o.kube.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]string{run.AnnotationLastVerificationCompletedAt: result.VerificationCompletedAt}); err != nil {
				return err
			}
		}
		if result.Prune.Succeeded {
			if err := o.kube.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]string{run.AnnotationLastPruneCompletedAt: result.PruneCompletedAt}); err != nil {
				return err
			}
		}
	}
	if result.Operation == run.OperationRestore && result.Restore.Succeeded {
		if err := o.kube.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]string{run.AnnotationLastRestoreSnapshot: result.RestoreSnapshotID, run.AnnotationLastRestoreCompletedAt: result.RestoreCompletedAt}); err != nil {
			return err
		}
		if value := pvc.Annotations[run.AnnotationRestoreSnapshot]; value == result.RestoreSnapshotID {
			if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationRestoreSnapshot: &value}, nil, run.AnnotationRestoreSnapshot); err != nil {
				return err
			}
		}
	}
	return nil
}
