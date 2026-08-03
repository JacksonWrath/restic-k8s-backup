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
	artifacts := state.Artifacts()
	o.logger.Info(
		"cleaning up completed pipeline resources",
		"namespace", namespace,
		"backupJob", artifacts.BackupJob,
		"repositoryCommitJob", artifacts.RepositoryCommitJob,
		"verificationJob", artifacts.VerificationJob,
		"clonePVC", artifacts.ClonePVC,
		"verificationRestorePVC", artifacts.VerificationPVC,
		"snapshot", artifacts.Snapshot,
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

	for _, runner := range []struct {
		stage pipeline.Stage
		name  string
	}{
		{pipeline.StageRepositoryCommit, artifacts.RepositoryCommitJob},
		{pipeline.StageRepositoryInit, artifacts.RepositoryInitJob},
		{pipeline.StageRepositoryInspect, artifacts.RepositoryInspectJob},
	} {
		if runner.name == "" {
			continue
		}
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving repository-state Job supporting failed verification", "namespace", namespace, "job", runner.name)
			continue
		}
		if err := o.kubeClient.DeleteRunner(cleanupCtx, namespace, runner.name, kube.PipelineOwnership(state.Identity(), runner.stage)); err != nil {
			return fmt.Errorf("delete %s Job %s: %w", runner.stage, runner.name, err)
		}
	}

	if artifacts.VerificationJob != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification Job for inspection", "namespace", namespace, "job", artifacts.VerificationJob)
		} else {
			if err := o.kubeClient.DeleteRunner(cleanupCtx, namespace, artifacts.VerificationJob, verificationOwnership); err != nil {
				return fmt.Errorf("delete verification Job %s: %w", artifacts.VerificationJob, err)
			}
		}
	}

	if artifacts.BackupJob != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving backup Job supporting failed verification", "namespace", namespace, "job", artifacts.BackupJob)
		} else {
			if err := o.kubeClient.DeleteRunner(cleanupCtx, namespace, artifacts.BackupJob, backupOwnership); err != nil {
				return fmt.Errorf("delete backup Job %s: %w", artifacts.BackupJob, err)
			}
		}
	}

	if artifacts.VerificationPVC != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification restore PVC for inspection", "namespace", namespace, "pvc", artifacts.VerificationPVC)
		} else {
			if err := o.kubeClient.DeletePVC(cleanupCtx, namespace, artifacts.VerificationPVC, verificationPVCOwnership, true); err != nil {
				return fmt.Errorf("delete verification restore PVC %s: %w", artifacts.VerificationPVC, err)
			}
		}
	}

	if artifacts.ClonePVC != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification clone PVC for inspection", "namespace", namespace, "pvc", artifacts.ClonePVC)
		} else {
			if err := o.kubeClient.DeletePVC(cleanupCtx, namespace, artifacts.ClonePVC, cloneOwnership, true); err != nil {
				return fmt.Errorf("delete clone PVC %s: %w", artifacts.ClonePVC, err)
			}
		}
	}

	if artifacts.Snapshot != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification VolumeSnapshot for inspection", "namespace", namespace, "snapshot", artifacts.Snapshot)
		} else {
			if err := o.kubeClient.DeleteSnapshot(cleanupCtx, namespace, artifacts.Snapshot, snapshotOwnership, true); err != nil {
				return fmt.Errorf("delete VolumeSnapshot %s: %w", artifacts.Snapshot, err)
			}
		}
	}

	return nil
}
