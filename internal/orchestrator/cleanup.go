package orchestrator

import (
	"context"
	"fmt"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
)

type cleanupOptions struct {
	PreserveVerificationArtifacts bool
}

const normalCleanupTimeout = 2 * time.Minute

func boundedCleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), normalCleanupTimeout)
}

func (o *Orchestrator) cleanupCompletedResources(ctx context.Context, namespace string, state pipeline.State, opts cleanupOptions) error {
	o.logger.Info(
		"cleaning up completed pipeline resources",
		"namespace", namespace,
		"backupJob", state.BackupJobName(),
		"verificationJob", state.VerificationJobName(),
		"clonePVC", state.ClonePVCName(),
		"verificationRestorePVC", state.VerificationPVCName(),
		"snapshot", state.SnapshotName(),
		"preserveVerificationArtifacts", opts.PreserveVerificationArtifacts,
	)
	if o.config.DryRun {
		return nil
	}

	cleanupCtx, cancel := boundedCleanupContext(ctx)
	defer cancel()
	backupOwnership := kube.PipelineOwnership(state.Identity(), pipeline.StageBackup)
	verificationOwnership := kube.PipelineOwnership(state.Identity(), pipeline.StageVerification)
	cloneOwnership := kube.PipelineOwnership(state.Identity(), pipeline.StageClone)
	verificationPVCOwnership := kube.PipelineOwnership(state.Identity(), pipeline.StageVerificationVolume)
	snapshotOwnership := kube.PipelineOwnership(state.Identity(), pipeline.StageSnapshot)

	if state.VerificationJobName() != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification Job for inspection", "namespace", namespace, "job", state.VerificationJobName())
		} else {
			if err := o.kubeClient.DeleteRunner(cleanupCtx, namespace, state.VerificationJobName(), verificationOwnership); err != nil {
				return fmt.Errorf("delete verification Job %s: %w", state.VerificationJobName(), err)
			}
		}
	}

	if state.BackupJobName() != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving backup Job supporting failed verification", "namespace", namespace, "job", state.BackupJobName())
		} else {
			if err := o.kubeClient.DeleteRunner(cleanupCtx, namespace, state.BackupJobName(), backupOwnership); err != nil {
				return fmt.Errorf("delete backup Job %s: %w", state.BackupJobName(), err)
			}
		}
	}

	if state.VerificationPVCName() != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification restore PVC for inspection", "namespace", namespace, "pvc", state.VerificationPVCName())
		} else {
			if err := o.kubeClient.DeletePVC(cleanupCtx, namespace, state.VerificationPVCName(), verificationPVCOwnership, true); err != nil {
				return fmt.Errorf("delete verification restore PVC %s: %w", state.VerificationPVCName(), err)
			}
		}
	}

	if state.ClonePVCName() != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification clone PVC for inspection", "namespace", namespace, "pvc", state.ClonePVCName())
		} else {
			if err := o.kubeClient.DeletePVC(cleanupCtx, namespace, state.ClonePVCName(), cloneOwnership, true); err != nil {
				return fmt.Errorf("delete clone PVC %s: %w", state.ClonePVCName(), err)
			}
		}
	}

	if state.SnapshotName() != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification VolumeSnapshot for inspection", "namespace", namespace, "snapshot", state.SnapshotName())
		} else {
			if err := o.kubeClient.DeleteSnapshot(cleanupCtx, namespace, state.SnapshotName(), snapshotOwnership, true); err != nil {
				return fmt.Errorf("delete VolumeSnapshot %s: %w", state.SnapshotName(), err)
			}
		}
	}

	return nil
}
