package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/retry"
)

type terminalEvidence int

const (
	terminalEvidenceNone terminalEvidence = iota
	terminalEvidenceKnown
	terminalEvidenceUncertain
)

// terminalReconciliation keeps unreadable results separate from results whose
// milestones could not be recorded. Only unreadable results are eligible for
// the exact current-run inspection fallback.
type terminalReconciliation struct {
	evidence  terminalEvidence
	uncertain []kube.ManagedIdentity
	// Observation, projection and cleanup failures all block replacement.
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
			if errors.Is(err, kube.ErrUnreadableWorkerResult) {
				uncertain = append(uncertain, worker.Identity)
			} else {
				blocked = true
			}
			all = errors.Join(all, fmt.Errorf("read terminal %s worker %s: %w", worker.Identity.Operation, worker.Job.Name, err))
			continue
		}
		o.logger.Info("worker result consumed", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "run_id", result.RunID, "backup_snapshot_id", result.BackupSnapshotID, "restore_snapshot_id", result.RestoreSnapshotID, "backup", result.Backup, "verification", result.Verification, "retention", result.Retention, "prune", result.Prune, "restore", result.Restore)
		if err := o.projectWorkerMilestones(ctx, pvc, result); err != nil {
			blocked = true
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
			} else {
				o.logger.Info("temporary resources cleaned", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "run_id", result.RunID)
			}
		} else {
			o.logger.Info("worker resources cleaned", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "run_id", result.RunID)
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
		components := map[string]string{}
		if result.Verification.Succeeded {
			components[run.AnnotationLastVerificationCompletedAt] = result.VerificationCompletedAt
		}
		if result.Prune.Succeeded {
			components[run.AnnotationLastPruneCompletedAt] = result.PruneCompletedAt
		}
		if err := o.recordBackupMilestones(ctx, pvc, result.RunID, result.BackupCompletedAt, components); err != nil {
			return err
		}
		o.logger.Info("backup PVC milestone recorded", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", result.RunID, "snapshot_id", result.BackupSnapshotID, "completed_at", result.BackupCompletedAt)
		if result.Verification.Succeeded {
			o.logger.Info("verification PVC milestone recorded", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", result.RunID, "completed_at", result.VerificationCompletedAt)
		}
		if result.Prune.Succeeded {
			o.logger.Info("prune PVC milestone recorded", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", result.RunID, "completed_at", result.PruneCompletedAt)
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
		o.logger.Info("restore PVC milestone recorded", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", result.RunID, "snapshot_id", result.RestoreSnapshotID, "completed_at", result.RestoreCompletedAt)
	}
	return nil
}

// recordBackupMilestones atomically projects all achieved milestones before
// cleanup. Another consumer may have finalized this exact run already, but a
// different current run or backup milestone never authorizes stale projection.
func (o *Orchestrator) recordBackupMilestones(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, completedAt string, components map[string]string) error {
	set := map[string]string{run.AnnotationLastBackupRun: string(id), run.AnnotationLastBackupCompletedAt: completedAt}
	for key, value := range components {
		set[key] = value
	}
	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		return errors.Is(err, kube.ErrPVCAnnotationPrecondition)
	}, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		fresh, err := o.kube.GetPVC(ctx, pvc.Namespace, pvc.Name)
		if err != nil {
			return err
		}
		a := fresh.Annotations
		current, hasCurrent := a[run.AnnotationCurrentRun]
		sameRun := a[run.AnnotationLastBackupRun] == string(id)
		identicalBackup := sameRun && a[run.AnnotationLastBackupCompletedAt] == completedAt
		switch {
		case hasCurrent && current != string(id):
			return fmt.Errorf("PVC %s/%s current run no longer matches result run %s", pvc.Namespace, pvc.Name, id)
		case !hasCurrent && !identicalBackup, sameRun && !identicalBackup:
			return fmt.Errorf("PVC %s/%s backup milestone no longer matches result run %s", pvc.Namespace, pvc.Name, id)
		}
		// Partial projection by an interrupted older invocation can still be
		// completed, but never move component milestones backwards.
		for key, value := range components {
			if old, found := a[key]; found {
				oldTime, err := canonicalTime(old)
				if err != nil {
					return fmt.Errorf("PVC %s/%s has invalid %s", pvc.Namespace, pvc.Name, key)
				}
				newTime, err := canonicalTime(value)
				if err != nil || oldTime.After(newTime) {
					return fmt.Errorf("PVC %s/%s has incompatible %s", pvc.Namespace, pvc.Name, key)
				}
			}
		}
		expected := map[string]*string{run.AnnotationCurrentRun: nil}
		if hasCurrent {
			expected[run.AnnotationCurrentRun] = ptr(current)
		}
		alreadyRecorded := !hasCurrent
		for key, want := range set {
			value, found := a[key]
			expected[key] = nil
			if found {
				expected[key] = ptr(value)
			}
			alreadyRecorded = alreadyRecorded && found && value == want
		}
		if alreadyRecorded {
			return nil
		}
		_, err = o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, expected, set, run.AnnotationCurrentRun)
		return err
	})
}
