package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
)

func (o *Orchestrator) Run(ctx context.Context) error {
	if o.config.CleanupManagedResources {
		return o.cleanupAllManagedResources(ctx)
	}

	if !o.config.DryRun {
		password, err := o.loadResticPassword(ctx)
		if err != nil {
			return err
		}
		o.resticPassword = password
	}

	pvcs, err := o.listBackupPVCs(ctx)
	if err != nil {
		return err
	}

	if len(pvcs.Items) == 0 {
		o.logger.Info("no PVCs matched backup selector", "scope", o.scanScope())
		return nil
	}

	sort.Slice(pvcs.Items, func(i, j int) bool {
		if pvcs.Items[i].Namespace == pvcs.Items[j].Namespace {
			return pvcs.Items[i].Name < pvcs.Items[j].Name
		}
		return pvcs.Items[i].Namespace < pvcs.Items[j].Namespace
	})

	nsMap := make(map[string]bool)
	for _, pvc := range pvcs.Items {
		nsMap[pvc.Namespace] = true
	}
	targetNamespaces := make([]string, 0, len(nsMap))
	for ns := range nsMap {
		targetNamespaces = append(targetNamespaces, ns)
	}
	sort.Strings(targetNamespaces)

	if _, err := o.ensureNFSVolumesForNamespaces(ctx, targetNamespaces); err != nil {
		return fmt.Errorf("ensure static NFS storage: %w", err)
	}

	type workItem struct {
		pvc   corev1.PersistentVolumeClaim
		state pipeline.State
	}

	type runStats struct {
		succeeded int
		failed    int
		skipped   int
	}

	var runningItems []workItem
	var queuedItems []workItem

	for _, pvc := range pvcs.Items {
		pvcCopy := pvc
		hasRestoreTrigger := pvcCopy.Annotations != nil && pvcCopy.Annotations[restoreTriggerAnnotation] != ""
		hasBackupState := pvcCopy.Annotations != nil && pvcCopy.Annotations[lastBackupAtAnnotation] != ""
		hasRestoreState := pvcCopy.Annotations != nil && pvcCopy.Annotations[lastRestoreStatusAnnotation] == attemptSucceeded

		if o.config.RestoreOnly && !hasRestoreTrigger && (hasBackupState || hasRestoreState) {
			o.logger.Debug("skipping PVC with durable backup or restore state in restore-only mode", "namespace", pvcCopy.Namespace, "pvc", pvcCopy.Name)
			continue
		}

		state, err := o.detectPipelineState(ctx, &pvcCopy)
		if err != nil {
			return fmt.Errorf("detect state for PVC %s: %w", pvcCopy.Name, err)
		}

		o.logger.Info("detected pipeline state", "namespace", pvcCopy.Namespace, "pvc", pvcCopy.Name, "phase", state.Phase(), "outcome", state.Outcome())
		item := workItem{pvc: pvcCopy, state: state}
		if state.ActiveRunner() {
			runningItems = append(runningItems, item)
			continue
		}
		queuedItems = append(queuedItems, item)
	}

	var runErrs error
	var errMu sync.Mutex
	stats := runStats{}
	var wg sync.WaitGroup

	for _, item := range runningItems {
		item := item
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := o.reconcilePVC(ctx, &item.pvc, item.state); err != nil {
				o.logger.Error("PVC reconciliation failed", "namespace", item.pvc.Namespace, "pvc", item.pvc.Name, "error", err)
				errMu.Lock()
				stats.failed++
				runErrs = errors.Join(runErrs, err)
				errMu.Unlock()
				return
			}
			errMu.Lock()
			if item.state.Phase() == pipeline.PhaseSkipped {
				stats.skipped++
			} else {
				stats.succeeded++
			}
			errMu.Unlock()
		}()
	}

	semSize := o.config.MaxConcurrentJobs
	if semSize < 1 {
		semSize = 1
	}
	sem := make(chan struct{}, semSize)

	for _, item := range queuedItems {
		item := item
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			if err := o.reconcilePVC(ctx, &item.pvc, item.state); err != nil {
				o.logger.Error("PVC reconciliation failed", "namespace", item.pvc.Namespace, "pvc", item.pvc.Name, "error", err)
				errMu.Lock()
				stats.failed++
				runErrs = errors.Join(runErrs, err)
				errMu.Unlock()
				return
			}
			errMu.Lock()
			if item.state.Phase() == pipeline.PhaseSkipped {
				stats.skipped++
			} else {
				stats.succeeded++
			}
			errMu.Unlock()
		}()
	}

	wg.Wait()
	o.logger.Info("backup reconciliation summary", "scope", o.scanScope(), "succeeded", stats.succeeded, "failed", stats.failed, "skipped", stats.skipped, "total", len(pvcs.Items))
	if runErrs != nil {
		return runErrs
	}

	return nil
}

func (o *Orchestrator) listBackupPVCs(ctx context.Context) (*corev1.PersistentVolumeClaimList, error) {
	namespaces, err := o.listTargetNamespaces(ctx)
	if err != nil {
		return nil, err
	}

	result := &corev1.PersistentVolumeClaimList{}
	for _, namespace := range namespaces {
		pvcs, err := o.kubeClient.ListPVCs(ctx, namespace, backupEnabledLabel+"=true")
		if err != nil {
			if kube.IsAccessDenied(err) {
				o.logger.Info("skipping namespace without PVC list access", "namespace", namespace, "error", err)
				continue
			}
			return nil, fmt.Errorf("list backup PVCs in namespace %s: %w", namespace, err)
		}
		result.Items = append(result.Items, pvcs.Items...)
	}

	return result, nil
}

func (o *Orchestrator) listTargetNamespaces(ctx context.Context) ([]string, error) {
	if o.config.Namespace != "" {
		return []string{o.config.Namespace}, nil
	}

	namespaces, err := o.kubeClient.ListNamespaces(ctx)
	if err != nil {
		return nil, fmt.Errorf("list namespaces for PVC scan: %w", err)
	}

	return namespaces, nil
}

func (o *Orchestrator) scanScope() string {
	if o.config.Namespace != "" {
		return o.config.Namespace
	}
	return "all-namespaces"
}

func (o *Orchestrator) reconcilePVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) error {
	hasRestoreTrigger := pvc.Annotations != nil && pvc.Annotations[restoreTriggerAnnotation] != ""
	if state.Phase() == pipeline.PhaseRestoreJobActive || state.Phase() == pipeline.PhaseRestoreJobCompleted {
		return o.reconcileRestore(ctx, pvc, state, restoreRequest{
			operation: state.Identity().Operation,
			selector:  state.RestoreSelector(),
		})
	}
	if hasRestoreTrigger {
		return o.reconcileRestore(ctx, pvc, state, restoreRequest{
			operation: pipeline.OperationRestore,
			selector:  pvc.Annotations[restoreTriggerAnnotation],
		})
	}
	if o.config.RestoreOnly {
		return o.reconcileRestore(ctx, pvc, state, restoreRequest{
			operation: pipeline.OperationBootstrapRestore,
			selector:  "latest",
		})
	}
	return o.reconcileBackup(ctx, pvc, state)
}

func (o *Orchestrator) reconcileBackup(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) error {
	if state.Phase() == pipeline.PhaseNeedsAttention {
		return fmt.Errorf("pipeline for PVC %s needs attention: %s", pvc.Name, strings.Join(state.Reasons(), "; "))
	}
	if state.Phase() == pipeline.PhaseSkipped {
		o.logger.Info("skipping PVC already completed in this orchestrator run", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", o.config.CurrentJobName)
		return nil
	}
	if state.Phase() == pipeline.PhaseReady && state.Identity().PipelineID == "" {
		var err error
		state, err = o.newPipelineState(pvc.Name, pipeline.OperationBackup)
		if err != nil {
			return fmt.Errorf("create backup pipeline identity for PVC %s: %w", pvc.Name, err)
		}
	}

	settings, err := o.settingsFromPVC(pvc)
	if err != nil {
		return fmt.Errorf("parse annotations for %s: %w", pvc.Name, err)
	}

	if state.Phase() == pipeline.PhaseReady {
		snapshotName := o.resourceName("backup-snap", state.Identity())
		if err := o.createSnapshot(ctx, pvc, settings, state.Identity(), snapshotName); err != nil {
			return err
		}
		state, err = state.WithSnapshot(snapshotName)
		if err != nil {
			return err
		}
	}

	if state.Phase() == pipeline.PhaseSnapshotReady {
		if err := o.waitForSnapshotReady(ctx, pvc.Namespace, state.SnapshotName()); err != nil {
			return err
		}
		cloneName := o.resourceName("backup-clone", state.Identity())
		if err := o.createClonePVC(ctx, pvc, state.Identity(), state.SnapshotName(), cloneName); err != nil {
			return err
		}
		state, err = state.WithClone(cloneName)
		if err != nil {
			return err
		}
	}

	if state.Phase() == pipeline.PhaseCloneReady {
		if err := o.waitForPVCBound(ctx, pvc.Namespace, state.ClonePVCName()); err != nil {
			return err
		}
		backupJobName := o.resourceName("backup-job", state.Identity())
		hasSuccessfulBackup := pvc.Annotations != nil && pvc.Annotations[lastBackupAtAnnotation] != ""
		hasSuccessfulRestore := pvc.Annotations != nil && pvc.Annotations[lastRestoreStatusAnnotation] == attemptSucceeded
		checkEmptySafety := !hasSuccessfulBackup && !hasSuccessfulRestore
		if err := o.runResticJob(ctx, pvc, settings, state.Identity(), state.SnapshotName(), state.ClonePVCName(), backupJobName, checkEmptySafety); err != nil {
			return err
		}
		state, err = state.WithBackupJob(backupJobName)
		if err != nil {
			return err
		}
	}

	if state.Phase() == pipeline.PhaseBackupJobActive {
		jobSucceeded, err := o.waitForJobCompletion(ctx, pvc.Namespace, state.BackupJobName())
		if err != nil {
			return err
		}
		state, err = state.CompleteRunner(jobSucceeded)
		if err != nil {
			return err
		}
	}

	if state.Phase() == pipeline.PhaseBackupJobCompleted {
		runnerResult, resultErr := o.readRunnerResult(ctx, pvc.Namespace, state.BackupJobName(), "restic", pipeline.StageBackup)
		if resultErr != nil {
			return resultErr
		}
		if state.Outcome() != pipeline.OutcomeSucceeded {
			if runnerResult.ExitCode == restic.ExitCodeRepositoryExistsEmpty {
				o.logger.Info("safety lock triggered: repository exists and PVC is empty. Launching auto-restore...", "namespace", pvc.Namespace, "pvc", pvc.Name)
				if err := o.persistBackupAttempt(ctx, pvc, state, runnerResult, attemptBootstrapRequired, false); err != nil {
					return fmt.Errorf("persist bootstrap-required backup attempt before cleanup: %w", err)
				}
				if err := o.cleanupCompletedResources(context.WithoutCancel(ctx), pvc.Namespace, state, cleanupOptions{}); err != nil {
					return err
				}
				state, err = o.newPipelineState(pvc.Name, pipeline.OperationBootstrapRestore)
				if err != nil {
					return fmt.Errorf("create bootstrap restore pipeline identity for PVC %s: %w", pvc.Name, err)
				}
				restoreJobName := o.resourceName("restore-job", state.Identity())
				if err := o.runRestoreJob(ctx, pvc, state.Identity(), "latest", restoreJobName); err != nil {
					return err
				}
				state, err = state.WithRestoreJob("latest", restoreJobName)
				if err != nil {
					return err
				}
				return o.reconcileRestore(ctx, pvc, state, restoreRequest{operation: pipeline.OperationBootstrapRestore, selector: "latest"})
			} else if runnerResult.ExitCode == restic.ExitCodeRepositoryExistsNotEmpty {
				failureMsg := "Safety lock: restic repository exists and target PVC is not empty, but has no backup annotations. Failing to prevent data loss."
				o.logger.Error(failureMsg, "namespace", pvc.Namespace, "pvc", pvc.Name)
				if err := o.persistBackupAttempt(ctx, pvc, state, runnerResult, attemptSafetyLockRejected, false); err != nil {
					return fmt.Errorf("persist safety-lock backup attempt before cleanup: %w", err)
				}
				if err := o.cleanupCompletedResources(context.WithoutCancel(ctx), pvc.Namespace, state, cleanupOptions{}); err != nil {
					return err
				}
				return fmt.Errorf("%s", failureMsg)
			}

			failureDetail := o.describeJobFailure(ctx, pvc.Namespace, state.BackupJobName())
			o.logger.Error("backup Job failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.BackupJobName(), "detail", failureDetail)
			if err := o.persistBackupAttempt(ctx, pvc, state, runnerResult, attemptFailed, false); err != nil {
				return fmt.Errorf("persist backup failure before cleanup: %w", err)
			}
			if err := o.cleanupCompletedResources(context.WithoutCancel(ctx), pvc.Namespace, state, cleanupOptions{}); err != nil {
				return err
			}
			return fmt.Errorf("backup job %s failed for PVC %s: %s", state.BackupJobName(), pvc.Name, failureDetail)
		}

		verifyDue, err := o.verificationDue(pvc)
		if err != nil {
			return err
		}

		if verifyDue {
			verificationPVCName := o.resourceName("verify-restore", state.Identity())
			if err := o.createVerificationRestorePVC(ctx, pvc, state.Identity(), state.SnapshotName(), state.ClonePVCName(), runnerResult.SnapshotID, verificationPVCName); err != nil {
				return err
			}
			state, err = state.WithVerificationPVC(verificationPVCName, runnerResult.SnapshotID)
			if err != nil {
				return err
			}
		} else {
			if err := o.persistBackupAttempt(ctx, pvc, state, runnerResult, attemptSucceeded, false); err != nil {
				return fmt.Errorf("persist backup success before cleanup: %w", err)
			}
			return o.cleanupCompletedResources(context.WithoutCancel(ctx), pvc.Namespace, state, cleanupOptions{})
		}
	}

	if state.Phase() == pipeline.PhaseVerificationVolumeReady || state.Phase() == pipeline.PhaseVerificationJobActive || state.Phase() == pipeline.PhaseVerificationJobCompleted {
		backupResult, resultErr := o.readRunnerResult(ctx, pvc.Namespace, state.BackupJobName(), "restic", pipeline.StageBackup)
		if resultErr != nil {
			return resultErr
		}
		if backupResult.Outcome != pipeline.OutcomeSucceeded || backupResult.SnapshotID != state.ResticSnapshotID() {
			return fmt.Errorf("verification pipeline references Restic snapshot %q, but backup Job %s produced %q", state.ResticSnapshotID(), state.BackupJobName(), backupResult.SnapshotID)
		}
	}

	if state.Phase() == pipeline.PhaseVerificationVolumeReady {
		if err := o.waitForPVCBound(ctx, pvc.Namespace, state.VerificationPVCName()); err != nil {
			return err
		}
		verificationJobName := o.resourceName("verify-job", state.Identity())
		if err := o.runRestoreVerificationJob(ctx, pvc, state.Identity(), state.SnapshotName(), state.ClonePVCName(), state.ResticSnapshotID(), state.VerificationPVCName(), verificationJobName); err != nil {
			return err
		}
		state, err = state.WithVerificationJob(verificationJobName)
		if err != nil {
			return err
		}
	}

	if state.Phase() == pipeline.PhaseVerificationJobActive {
		jobSucceeded, err := o.waitForJobCompletion(ctx, pvc.Namespace, state.VerificationJobName())
		if err != nil {
			return err
		}
		state, err = state.CompleteRunner(jobSucceeded)
		if err != nil {
			return err
		}
	}

	if state.Phase() == pipeline.PhaseVerificationJobCompleted {
		verificationResult, resultErr := o.readRunnerResult(ctx, pvc.Namespace, state.VerificationJobName(), "verify-restore", pipeline.StageVerification)
		if resultErr != nil {
			return resultErr
		}
		if state.Outcome() == pipeline.OutcomeSucceeded && verificationResult.SnapshotID != state.ResticSnapshotID() {
			return fmt.Errorf("verification Job %s restored Restic snapshot %q, expected %q", state.VerificationJobName(), verificationResult.SnapshotID, state.ResticSnapshotID())
		}
		if state.Outcome() == pipeline.OutcomeSucceeded {
			if err := o.persistBackupAttempt(ctx, pvc, state, verificationResult, attemptSucceeded, true); err != nil {
				return fmt.Errorf("persist verified backup success before cleanup: %w", err)
			}
		} else if err := o.persistBackupAttempt(ctx, pvc, state, verificationResult, attemptVerificationFailed, false); err != nil {
			return fmt.Errorf("persist verification failure before cleanup: %w", err)
		}
		failureDetail := ""
		if state.Outcome() != pipeline.OutcomeSucceeded {
			failureDetail = o.describeJobFailure(ctx, pvc.Namespace, state.VerificationJobName())
			o.logger.Error(
				"restore verification failed",
				"namespace", pvc.Namespace,
				"pvc", pvc.Name,
				"verificationJob", state.VerificationJobName(),
				"verificationRestorePVC", state.VerificationPVCName(),
				"clonePVC", state.ClonePVCName(),
				"snapshot", state.SnapshotName(),
				"detail", failureDetail,
			)
		}
		if err := o.cleanupCompletedResources(context.WithoutCancel(ctx), pvc.Namespace, state, cleanupOptions{
			PreserveVerificationArtifacts: state.Outcome() != pipeline.OutcomeSucceeded,
		}); err != nil {
			return err
		}
		if state.Outcome() != pipeline.OutcomeSucceeded {
			return fmt.Errorf("restore verification job %s failed for PVC %s: %s", state.VerificationJobName(), pvc.Name, failureDetail)
		}
	}

	return nil
}
