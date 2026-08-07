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

// terminalReconciliation keeps the exact terminal runs whose result could not
// be consumed.  Backup recovery may proceed only when inspection is about that
// one current run; all other uncertain terminal evidence remains fail-closed.
type terminalReconciliation struct {
	evidence  terminalEvidence
	uncertain []kube.ManagedIdentity
	// blocked prevents same-invocation replacement when exact worker or
	// artifact cleanup failed after the terminal result was consumed.
	blocked bool
}

// reconcileTerminalWorkers returns uncertainty separately so callers cannot
// delete or replace a worker whose terminal evidence could not be consumed.
func (o *Orchestrator) reconcileTerminalWorkers(ctx context.Context, pvc *corev1.PersistentVolumeClaim, workers []kube.ManagedWorker) (terminalReconciliation, error) {
	var all error
	known := false
	blocked := false
	var uncertain []kube.ManagedIdentity
	for _, worker := range workers {
		if worker.Identity.SourcePVC != pvc.Name || !worker.Terminal {
			continue
		}
		known = true
		result, err := o.kube.WorkerResult(ctx, pvc.Namespace, worker.Job.Name, worker.Identity)
		if err != nil {
			uncertain = append(uncertain, worker.Identity)
			all = errors.Join(all, fmt.Errorf("read terminal %s worker %s: %w", worker.Identity.Operation, worker.Job.Name, err))
			continue
		}
		o.logger.Info("PVC worker terminal result", "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "snapshot", result.BackupSnapshotID, "backup", result.Backup, "verification", result.Verification, "retention", result.Retention, "prune", result.Prune, "restore", result.Restore)
		if err := o.projectWorkerMilestones(ctx, pvc, result); err != nil {
			uncertain = append(uncertain, worker.Identity)
			all = errors.Join(all, fmt.Errorf("record terminal %s worker %s: %w", worker.Identity.Operation, worker.Job.Name, err))
			continue
		}
		if err := o.kube.DeleteManagedWorker(ctx, pvc.Namespace, worker.Job.Name, worker.Identity, o.pollInterval); err != nil {
			blocked = true
			all = errors.Join(all, fmt.Errorf("delete terminal %s worker %s: %w", worker.Identity.Operation, worker.Job.Name, err))
			continue
		}
		if result.Operation == run.OperationBackup {
			if err := o.cleanupBackupArtifacts(ctx, pvc.Namespace, worker.Identity); err != nil {
				blocked = true
				all = errors.Join(all, err)
			}
		}
		if !worker.Succeeded {
			o.logger.Error("terminal worker failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", worker.Identity.Operation, "job", worker.Job.Name)
			all = errors.Join(all, fmt.Errorf("terminal %s worker %s failed", worker.Identity.Operation, worker.Job.Name))
		}
	}
	if len(uncertain) != 0 {
		return terminalReconciliation{evidence: terminalEvidenceUncertain, uncertain: uncertain, blocked: blocked}, all
	}
	if known {
		return terminalReconciliation{evidence: terminalEvidenceKnown, blocked: blocked}, all
	}
	return terminalReconciliation{evidence: terminalEvidenceNone}, all
}

func (o *Orchestrator) canRecoverUncertainBackup(pvc *corev1.PersistentVolumeClaim, uncertain []kube.ManagedIdentity) bool {
	state, err := o.parseBackupState(pvc)
	if err != nil || state.current == "" || len(uncertain) != 1 {
		return false
	}
	id := uncertain[0]
	return id.SourcePVC == pvc.Name && id.Operation == run.OperationBackup && id.RunID == state.current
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
		// The successful restore baseline is one atomic PVC projection.  Its
		// returned object is the readback that authorizes any later removal of a
		// matching rollback request; never clear an override based solely on the
		// stale PVC read that preceded worker reconciliation.
		projected, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, nil, map[string]string{run.AnnotationLastRestoreSnapshot: result.RestoreSnapshotID, run.AnnotationLastRestoreCompletedAt: result.RestoreCompletedAt})
		if err != nil {
			return err
		}
		if value := projected.Annotations[run.AnnotationRestoreSnapshot]; value == result.RestoreSnapshotID {
			if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationRestoreSnapshot: &value}, nil, run.AnnotationRestoreSnapshot); err != nil {
				return err
			}
		}
	}
	return nil
}
