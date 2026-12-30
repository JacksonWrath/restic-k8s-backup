package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
)

// startWorker reconciles an uncertain create response against the exact
// deterministic Job. Only an explicit create refusal permits input cleanup.
func (o *Orchestrator) startWorker(ctx context.Context, spec kube.WorkerSpec) (kube.ManagedWorker, error) {
	created, err := o.kube.CreateWorker(ctx, spec)
	if err != nil {
		if kube.IsCreateRefused(err) {
			return kube.ManagedWorker{}, err
		}
		uid, lookupErr := o.kube.LookupWorker(ctx, spec)
		if lookupErr != nil || uid == "" {
			return kube.ManagedWorker{}, errors.Join(err, lookupErr)
		}
		spec.JobUID = uid
	} else {
		spec.JobUID = created.UID
	}
	worker, _, err := o.kube.WaitForManagedWorker(ctx, spec, o.pollInterval)
	return worker, err
}

func (o *Orchestrator) logWorkerResult(pvc *corev1.PersistentVolumeClaim, worker kube.ManagedWorker, result run.Result, problems []run.ProblemReason) error {
	o.logger.Info("worker result consumed", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "run_id", result.RunID, "backup_snapshot_id", result.BackupSnapshotID, "restore_snapshot_id", result.RestoreSnapshotID, "backup", result.Backup, "verification", result.Verification, "retention", result.Retention, "prune", result.Prune, "restore", result.Restore)
	if !worker.Succeeded || len(problems) != 0 {
		o.logger.Error("terminal worker failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", worker.Identity.Operation, "run_id", result.RunID, "job", worker.Job.Name, "problems", problems, "error", result.Error)
		return fmt.Errorf("terminal %s worker %s failed", worker.Identity.Operation, worker.Job.Name)
	}
	return nil
}

func (o *Orchestrator) logTargetExhaustion(pvc *corev1.PersistentVolumeClaim, result run.Result) {
	o.logger.Error("restore target exhausted", "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "run_id", result.RunID, "code", result.ErrorCode, "error", result.Error)
}

func (o *Orchestrator) logWorkerCleanup(pvc *corev1.PersistentVolumeClaim, worker kube.ManagedWorker) {
	o.logger.Info("worker resources cleaned", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", worker.Identity.Operation, "run_id", worker.Identity.RunID)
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
