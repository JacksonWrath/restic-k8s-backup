package orchestrator

import (
	"context"
	"fmt"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
)

const (
	attemptSucceeded          = string(pipeline.FinalizationSucceeded)
	attemptFailed             = string(pipeline.FinalizationFailed)
	attemptVerificationFailed = string(pipeline.FinalizationVerificationFailed)
	attemptBootstrapRequired  = string(pipeline.FinalizationBootstrapRequired)
	attemptSafetyLockRejected = string(pipeline.FinalizationSafetyLockRejected)
	attemptRepositoryMissing  = string(pipeline.FinalizationRepositoryMissing)
)

func (o *Orchestrator) persistBackupAttempt(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, result restic.RunnerResult, status string, verified bool) error {
	if o.config.DryRun {
		return nil
	}
	now := o.now().Format(time.RFC3339)
	annotations := map[string]string{
		lastAttemptAtAnnotation:        now,
		lastAttemptStatusAnnotation:    status,
		lastAttemptOperationAnnotation: string(pipeline.OperationBackup),
		lastAttemptPipelineAnnotation:  state.Identity().PipelineID,
	}
	if status == attemptSucceeded {
		if result.SnapshotID == "" {
			return fmt.Errorf("refuse to finalize backup without an exact Restic snapshot ID")
		}
		runID := o.config.CurrentJobName
		if runID == "" {
			runID = state.Identity().PipelineID
		}
		annotations[lastBackupRunAnnotation] = runID
		annotations[lastBackupAtAnnotation] = now
		annotations[lastBackupStatusAnnotation] = attemptSucceeded
		annotations[lastBackupSnapshotAnnotation] = result.SnapshotID
		if verified {
			annotations[lastRestoreValidationAt] = now
		}
	}
	if err := o.kubeClient.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, annotations); err != nil {
		return fmt.Errorf("patch source PVC %s: %w", pvc.Name, err)
	}
	return nil
}

func (o *Orchestrator) persistBootstrapProbeAttempt(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, status string) error {
	if o.config.DryRun {
		return nil
	}
	if state.Identity().Operation != pipeline.OperationBootstrapProbe {
		return fmt.Errorf("refuse to finalize bootstrap probe for operation %q", state.Identity().Operation)
	}
	annotations := map[string]string{
		lastAttemptAtAnnotation:        o.now().Format(time.RFC3339),
		lastAttemptStatusAnnotation:    status,
		lastAttemptOperationAnnotation: string(pipeline.OperationBootstrapProbe),
		lastAttemptPipelineAnnotation:  state.Identity().PipelineID,
	}
	if err := o.kubeClient.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, annotations); err != nil {
		return fmt.Errorf("patch source PVC %s: %w", pvc.Name, err)
	}
	return nil
}

func (o *Orchestrator) persistRestoreAttempt(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, result restic.RunnerResult, succeeded bool) error {
	if o.config.DryRun {
		return nil
	}
	now := o.now().Format(time.RFC3339)
	status := attemptFailed
	if succeeded {
		if result.SnapshotID == "" {
			return fmt.Errorf("refuse to finalize restore without an exact Restic snapshot ID")
		}
		status = attemptSucceeded
	}
	annotations := map[string]string{
		lastAttemptAtAnnotation:        now,
		lastAttemptStatusAnnotation:    status,
		lastAttemptOperationAnnotation: string(state.Identity().Operation),
		lastAttemptPipelineAnnotation:  state.Identity().PipelineID,
		lastRestoreTimestampAnnotation: now,
		lastRestoreStatusAnnotation:    status,
		lastRestoreOperationAnnotation: string(state.Identity().Operation),
	}
	if succeeded {
		annotations[lastRestoreSnapshotAnnotation] = result.SnapshotID
	}
	if err := o.kubeClient.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, annotations, restoreTriggerAnnotation); err != nil {
		return fmt.Errorf("patch source PVC %s: %w", pvc.Name, err)
	}
	return nil
}
