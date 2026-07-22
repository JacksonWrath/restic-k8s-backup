package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
		state *PipelineState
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

		if o.config.RestoreOnly && !hasRestoreTrigger && hasBackupState {
			o.logger.Debug("skipping PVC with backup state in restore-only mode", "namespace", pvcCopy.Namespace, "pvc", pvcCopy.Name)
			continue
		}

		state, err := o.detectPipelineState(ctx, &pvcCopy)
		if err != nil {
			return fmt.Errorf("detect state for PVC %s: %w", pvcCopy.Name, err)
		}

		o.logger.Info("detected pipeline state", "namespace", pvcCopy.Namespace, "pvc", pvcCopy.Name, "state", state.State)
		item := workItem{pvc: pvcCopy, state: state}
		if state.State == StateBackupJobActive || state.State == StateVerificationJobActive || state.State == StateRestoreJobActive {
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
			if item.state.State == StateSkipped {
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
			if item.state.State == StateSkipped {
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
		pvcs, err := o.k8sClient.CoreV1().PersistentVolumeClaims(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: backupEnabledLabel + "=true",
		})
		if err != nil {
			if apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) {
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

	namespaces, err := o.k8sClient.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list namespaces for PVC scan: %w", err)
	}

	items := make([]string, 0, len(namespaces.Items))
	for _, namespace := range namespaces.Items {
		items = append(items, namespace.Name)
	}
	sort.Strings(items)
	return items, nil
}

func (o *Orchestrator) scanScope() string {
	if o.config.Namespace != "" {
		return o.config.Namespace
	}
	return "all-namespaces"
}

func (o *Orchestrator) reconcilePVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state *PipelineState) error {
	hasRestoreTrigger := pvc.Annotations != nil && pvc.Annotations[restoreTriggerAnnotation] != ""
	if state.State == StateRestoreJobActive || state.State == StateRestoreJobCompleted || hasRestoreTrigger {
		return o.reconcileRestore(ctx, pvc, state, hasRestoreTrigger)
	}
	if err := o.ensurePipelineIdentity(state, pvc.Name, pipeline.OperationBackup); err != nil {
		return fmt.Errorf("create backup pipeline identity for PVC %s: %w", pvc.Name, err)
	}

	settings, err := o.settingsFromPVC(pvc)
	if err != nil {
		return fmt.Errorf("parse annotations for %s: %w", pvc.Name, err)
	}

	if state.State == StateSkipped {
		o.logger.Info("skipping PVC already completed in this orchestrator run", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", o.config.CurrentJobName)
		return nil
	}

	if state.State == StateNoResources {
		state.SnapshotName = o.resourceName("backup-snap", state.Identity)
		if err := o.createSnapshot(ctx, pvc, settings, state.Identity, state.SnapshotName); err != nil {
			return err
		}
		state.State = StateSnapshotOnly
	}

	if state.State == StateSnapshotOnly {
		if err := o.waitForSnapshotReady(ctx, pvc.Namespace, state.SnapshotName); err != nil {
			return err
		}
		state.ClonePVCName = o.resourceName("backup-clone", state.Identity)
		if err := o.createClonePVC(ctx, pvc, state.Identity, state.SnapshotName, state.ClonePVCName); err != nil {
			return err
		}
		state.State = StateCloneOnly
	}

	if state.State == StateCloneOnly {
		if err := o.waitForPVCBound(ctx, pvc.Namespace, state.ClonePVCName); err != nil {
			return err
		}
		state.BackupJobName = o.resourceName("backup-job", state.Identity)
		checkEmptySafety := pvc.Annotations == nil || pvc.Annotations[lastBackupAtAnnotation] == ""
		if err := o.runResticJob(ctx, pvc, settings, state.Identity, state.SnapshotName, state.ClonePVCName, state.BackupJobName, checkEmptySafety); err != nil {
			return err
		}
		state.State = StateBackupJobActive
	}

	if state.State == StateBackupJobActive {
		jobSucceeded, err := o.waitForJobCompletion(ctx, pvc.Namespace, state.BackupJobName)
		if err != nil {
			return err
		}
		state.BackupJobSucceeded = jobSucceeded
		state.State = StateBackupJobCompleted
	}

	if state.State == StateBackupJobCompleted {
		if !state.BackupJobSucceeded {
			runnerResult := restic.ResultFromExitCode(o.getJobExitCode(ctx, pvc.Namespace, state.BackupJobName))
			if runnerResult.ExitCode == restic.ExitCodeRepositoryExistsEmpty {
				o.logger.Info("safety lock triggered: repository exists and PVC is empty. Launching auto-restore...", "namespace", pvc.Namespace, "pvc", pvc.Name)
				if err := o.cleanupCompletedResources(context.Background(), pvc.Namespace, state, cleanupOptions{}); err != nil {
					return err
				}
				state.State = StateRestoreJobActive
				state.Identity = pipeline.Identity{}
				if err := o.ensurePipelineIdentity(state, pvc.Name, pipeline.OperationRestore); err != nil {
					return fmt.Errorf("create bootstrap restore pipeline identity for PVC %s: %w", pvc.Name, err)
				}
				state.BackupJobName = o.resourceName("restore-job", state.Identity)
				state.SnapshotName = "latest"
				if err := o.runRestoreJob(ctx, pvc, state.Identity, "latest", state.BackupJobName); err != nil {
					return err
				}
				return o.reconcileRestore(ctx, pvc, state, false)
			} else if runnerResult.ExitCode == restic.ExitCodeRepositoryExistsNotEmpty {
				failureMsg := "Safety lock: restic repository exists and target PVC is not empty, but has no backup annotations. Failing to prevent data loss."
				o.logger.Error(failureMsg, "namespace", pvc.Namespace, "pvc", pvc.Name)
				if err := o.cleanupCompletedResources(context.Background(), pvc.Namespace, state, cleanupOptions{}); err != nil {
					return err
				}
				return fmt.Errorf("%s", failureMsg)
			}

			failureDetail := o.describeJobFailure(ctx, pvc.Namespace, state.BackupJobName)
			o.logger.Error("backup Job failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.BackupJobName, "detail", failureDetail)
			if err := o.cleanupCompletedResources(context.Background(), pvc.Namespace, state, cleanupOptions{}); err != nil {
				return err
			}
			return fmt.Errorf("backup job %s failed for PVC %s: %s", state.BackupJobName, pvc.Name, failureDetail)
		}

		verifyDue, err := o.verificationDue(pvc)
		if err != nil {
			return err
		}

		if verifyDue {
			state.VerificationRestorePVCName = o.resourceName("verify-restore", state.Identity)
			if err := o.createVerificationRestorePVC(ctx, pvc, state.Identity, state.SnapshotName, state.ClonePVCName, state.VerificationRestorePVCName); err != nil {
				return err
			}
			state.State = StateVerificationRestoreOnly
		} else {
			if err := o.stampSourcePVCSucceeded(ctx, pvc, false); err != nil {
				o.logger.Warn("failed to stamp source PVC success annotations", "namespace", pvc.Namespace, "pvc", pvc.Name, "error", err)
			}
			return o.cleanupCompletedResources(context.Background(), pvc.Namespace, state, cleanupOptions{})
		}
	}

	if state.State == StateVerificationRestoreOnly {
		if err := o.waitForPVCBound(ctx, pvc.Namespace, state.VerificationRestorePVCName); err != nil {
			return err
		}
		state.VerificationJobName = o.resourceName("verify-job", state.Identity)
		if err := o.runRestoreVerificationJob(ctx, pvc, state.Identity, state.SnapshotName, state.ClonePVCName, state.VerificationRestorePVCName, state.VerificationJobName); err != nil {
			return err
		}
		state.State = StateVerificationJobActive
	}

	if state.State == StateVerificationJobActive {
		jobSucceeded, err := o.waitForJobCompletion(ctx, pvc.Namespace, state.VerificationJobName)
		if err != nil {
			return err
		}
		state.VerificationJobSucceeded = jobSucceeded
		state.State = StateVerificationJobCompleted
	}

	if state.State == StateVerificationJobCompleted {
		if state.VerificationJobSucceeded {
			if err := o.stampSourcePVCSucceeded(ctx, pvc, true); err != nil {
				o.logger.Warn("failed to stamp source PVC success annotations", "namespace", pvc.Namespace, "pvc", pvc.Name, "error", err)
			}
		}
		failureDetail := ""
		if !state.VerificationJobSucceeded {
			failureDetail = o.describeJobFailure(ctx, pvc.Namespace, state.VerificationJobName)
			o.logger.Error(
				"restore verification failed",
				"namespace", pvc.Namespace,
				"pvc", pvc.Name,
				"verificationJob", state.VerificationJobName,
				"verificationRestorePVC", state.VerificationRestorePVCName,
				"clonePVC", state.ClonePVCName,
				"snapshot", state.SnapshotName,
				"detail", failureDetail,
			)
		}
		if err := o.cleanupCompletedResources(context.Background(), pvc.Namespace, state, cleanupOptions{
			PreserveVerificationArtifacts: !state.VerificationJobSucceeded,
		}); err != nil {
			return err
		}
		if !state.VerificationJobSucceeded {
			return fmt.Errorf("restore verification job %s failed for PVC %s: %s", state.VerificationJobName, pvc.Name, failureDetail)
		}
	}

	return nil
}
