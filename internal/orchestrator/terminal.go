package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"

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

// terminalReconciliation keeps unreadable results separate from results whose
// milestones could not be recorded. Only unreadable results are eligible for
// the exact current-run inspection fallback.
type terminalReconciliation struct {
	verificationPending bool
	evidence            terminalEvidence
	uncertain           []kube.ManagedIdentity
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
		evidence, err := o.kube.WorkerResult(ctx, worker)
		if err != nil {
			if errors.Is(err, kube.ErrUnreadableWorkerResult) {
				uncertain = append(uncertain, worker.Identity)
			} else {
				blocked = true
			}
			if worker.Identity.Operation == run.OperationBackup {
				reasons := []run.ProblemReason{run.ProblemWorkerResultFailed}
				if _, stateErr := o.parseBackupState(pvc); stateErr != nil {
					reasons = append(reasons, run.ProblemPVCValidationFailed)
				}
				if writeErr := o.recordProblems(ctx, pvc, worker.Identity.RunID, reasons...); writeErr != nil {
					blocked = true
					all = errors.Join(all, writeErr)
				}
			}
			all = errors.Join(all, fmt.Errorf("read terminal %s worker %s: %w", worker.Identity.Operation, worker.Job.Name, err))
			continue
		}
		result := evidence.Result
		if result.Restore.Succeeded && !matchesRestoreSnapshot(worker, result.RestoreSnapshotID) {
			return terminalReconciliation{blocked: true}, fmt.Errorf("restore result does not match the authorized snapshot for Job %s", worker.Job.Name)
		}
		if result.ErrorCode != "" {
			if evidence.ContradictoryStatus || worker.Succeeded {
				err := fmt.Errorf("contradictory worker status for %s", result.ErrorCode)
				if result.Operation == run.OperationBackup {
					err = o.backupFailure(ctx, pvc, result.RunID, err, run.ProblemWorkerResultFailed)
					return terminalReconciliation{verificationPending: true, blocked: true}, err
				}
				return terminalReconciliation{blocked: true}, err
			}
			o.logger.Error("restore target exhausted", "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "run_id", result.RunID, "code", result.ErrorCode, "error", result.Error)
			if result.Operation == run.OperationBackup {
				if err := o.beginVerificationRetry(ctx, pvc, worker, result); err != nil {
					return terminalReconciliation{verificationPending: true, blocked: true}, err
				}
				return terminalReconciliation{evidence: terminalEvidenceKnown, verificationPending: true}, nil
			}
			if err := o.restoreProblem(ctx, pvc, result.ErrorCode); err != nil {
				return terminalReconciliation{blocked: true}, err
			}
		}
		o.logger.Info("worker result consumed", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "run_id", result.RunID, "backup_snapshot_id", result.BackupSnapshotID, "restore_snapshot_id", result.RestoreSnapshotID, "backup", result.Backup, "verification", result.Verification, "retention", result.Retention, "prune", result.Prune, "restore", result.Restore)
		var problems []run.ProblemReason
		if result.Operation == run.OperationBackup {
			problems = backupWorkerProblems(worker, result)
			if evidence.ContradictoryStatus && !slices.Contains(problems, run.ProblemWorkerResultFailed) {
				problems = append(problems, run.ProblemWorkerResultFailed)
			}
		}
		if !worker.Succeeded || len(problems) > 0 {
			o.logger.Error("terminal worker failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", worker.Identity.Operation, "run_id", result.RunID, "job", worker.Job.Name, "problems", problems, "error", result.Error)
			all = errors.Join(all, fmt.Errorf("terminal %s worker %s failed", worker.Identity.Operation, worker.Job.Name))
		}
		if err := o.projectWorkerMilestones(ctx, pvc, result, problems...); err != nil {
			blocked = true
			all = errors.Join(all, fmt.Errorf("record terminal %s worker %s: %w", worker.Identity.Operation, worker.Job.Name, err))
			continue
		}
		err = o.cleanupTerminalWorker(ctx, pvc, worker, result)
		if err != nil {
			blocked = true
			if result.Operation == run.OperationBackup {
				err = o.backupFailure(ctx, pvc, result.RunID, err, run.ProblemCleanupFailed)
			}
			all = errors.Join(all, fmt.Errorf("cleanup terminal %s worker %s: %w", result.Operation, worker.Job.Name, err))
			// Pinned cleanup can outlive the Job. Keep its reservation even
			// when inventory can no longer see the worker.
			if _, pinned := worker.Job.Spec.Template.Annotations[kube.VerificationContextAnnotation]; result.Operation == run.OperationBackup && pinned {
				return terminalReconciliation{evidence: terminalEvidenceKnown, verificationPending: true, blocked: true}, all
			}
			continue
		}
		o.logger.Info("worker resources cleaned", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "run_id", result.RunID)
		if result.Operation == run.OperationBackup && len(problems) == 0 {
			if err := o.clearCapacityWarning(ctx, pvc, worker, result); err != nil {
				blocked = true
				all = errors.Join(all, fmt.Errorf("clear capacity warning: %w", err))
			}
			if err := o.clearProblems(ctx, pvc, result); err != nil {
				blocked = true
				all = errors.Join(all, fmt.Errorf("clear resolved backup problems: %w", err))
			}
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

func (o *Orchestrator) projectWorkerMilestones(ctx context.Context, pvc *corev1.PersistentVolumeClaim, result run.Result, problems ...run.ProblemReason) error {
	if result.Operation == run.OperationBackup {
		if !result.Backup.Succeeded {
			return o.recordProblems(ctx, pvc, result.RunID, problems...)
		}
		components := map[string]string{}
		if result.Verification.Succeeded {
			components[run.AnnotationLastVerificationCompletedAt] = result.VerificationCompletedAt
		}
		if result.Prune.Succeeded {
			components[run.AnnotationLastPruneCompletedAt] = result.PruneCompletedAt
		}
		if err := o.recordBackupMilestones(ctx, pvc, result.RunID, result.BackupCompletedAt, components, problems...); err != nil {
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
		projected, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc, map[string]*string{run.AnnotationRestoreCapacityProblem: observed(pvc, run.AnnotationRestoreCapacityProblem)}, map[string]string{run.AnnotationLastRestoreSnapshot: result.RestoreSnapshotID, run.AnnotationLastRestoreCompletedAt: result.RestoreCompletedAt}, run.AnnotationRestoreCapacityProblem)
		if err != nil {
			return err
		}
		if value := projected.Annotations[run.AnnotationRestoreSnapshot]; value == result.RestoreSnapshotID {
			if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc, map[string]*string{run.AnnotationRestoreSnapshot: &value}, nil, run.AnnotationRestoreSnapshot); err != nil {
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
func (o *Orchestrator) recordBackupMilestones(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, completedAt string, components map[string]string, problems ...run.ProblemReason) error {
	err := retryProjection(func() error {
		set := map[string]string{run.AnnotationLastBackupRun: string(id), run.AnnotationLastBackupCompletedAt: completedAt}
		for key, value := range components {
			set[key] = value
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		fresh, err := o.kube.RefreshPVC(ctx, pvc)
		if err != nil {
			return err
		}
		a := fresh.Annotations
		if observed(fresh, run.AnnotationVerificationRetry) != nil || observed(fresh, run.AnnotationVerificationCleanup) != nil {
			return fmt.Errorf("PVC %s/%s has pending verification work, cannot project ordinary backup milestones", pvc.Namespace, pvc.Name)
		}
		current, hasCurrent := a[run.AnnotationCurrentRun]
		sameRun := a[run.AnnotationLastBackupRun] == string(id)
		identicalBackup := sameRun && a[run.AnnotationLastBackupCompletedAt] == completedAt
		switch {
		case hasCurrent && current != string(id):
			return fmt.Errorf("PVC %s/%s current run no longer matches result run %s", pvc.Namespace, pvc.Name, id)
		case !identicalBackup && (!hasCurrent || sameRun || !sameBackupBaseline(a, pvc.Annotations)):
			return fmt.Errorf("PVC %s/%s backup milestone no longer matches result run %s", pvc.Namespace, pvc.Name, id)
		}
		// Partial projection by an interrupted older invocation can still be
		// completed, but never move component milestones backwards.
		for key, value := range components {
			if old, found := a[key]; found {
				oldTime, err := run.ParseMilestoneTime(old)
				if err != nil {
					return fmt.Errorf("PVC %s/%s has invalid %s", pvc.Namespace, pvc.Name, key)
				}
				newTime, err := run.ParseMilestoneTime(value)
				if err != nil || oldTime.After(newTime) {
					return fmt.Errorf("PVC %s/%s has incompatible %s", pvc.Namespace, pvc.Name, key)
				}
			}
		}
		expected := backupPreconditions(a)
		expected[run.AnnotationVerificationRetry] = nil
		expected[run.AnnotationVerificationCleanup] = nil
		if len(problems) > 0 && o.tracksProblems(fresh) {
			marker, err := mergeProblems(a, id, problems)
			if err != nil {
				return err
			}
			set[run.AnnotationBackupProblems] = marker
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
		_, err = o.kube.CompareAndPatchPVCAnnotations(ctx, pvc, expected, set, run.AnnotationCurrentRun)
		return err
	})

	if err != nil {
		// A second, guarded marker patch cannot stand in for the failed
		// projection. Preserve the worker even when this write succeeds.
		if pvc.Annotations[run.AnnotationCurrentRun] == string(id) || (pvc.Annotations[run.AnnotationLastBackupRun] == string(id) && pvc.Annotations[run.AnnotationLastBackupCompletedAt] == completedAt) {
			return o.backupFailure(ctx, pvc, "", err, append(problems, run.ProblemMilestoneRecordingFailed)...)
		}
		return err
	}
	return nil
}
