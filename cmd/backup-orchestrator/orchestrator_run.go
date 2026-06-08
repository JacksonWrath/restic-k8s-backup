package main

import (
	"context"
	"errors"
	"fmt"
	"sync"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (o *Orchestrator) Run(ctx context.Context) error {
	password, err := o.loadResticPassword(ctx)
	if err != nil {
		return err
	}
	o.resticPassword = password

	pvcs, err := o.k8sClient.CoreV1().PersistentVolumeClaims(o.config.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: backupEnabledLabel + "=true",
	})
	if err != nil {
		return fmt.Errorf("list backup PVCs: %w", err)
	}

	if len(pvcs.Items) == 0 {
		o.logger.Info("no PVCs matched backup selector", "namespace", o.config.Namespace)
		return nil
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
		state, err := o.detectPipelineState(ctx, &pvcCopy)
		if err != nil {
			return fmt.Errorf("detect state for PVC %s: %w", pvcCopy.Name, err)
		}

		o.logger.Info("detected pipeline state", "namespace", pvcCopy.Namespace, "pvc", pvcCopy.Name, "state", state.State)
		item := workItem{pvc: pvcCopy, state: state}
		if state.State == StateBackupJobActive || state.State == StateVerificationJobActive {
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
	o.logger.Info("backup reconciliation summary", "namespace", o.config.Namespace, "succeeded", stats.succeeded, "failed", stats.failed, "skipped", stats.skipped, "total", len(pvcs.Items))
	if runErrs != nil {
		return runErrs
	}

	return nil
}

func (o *Orchestrator) reconcilePVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state *PipelineState) error {
	settings, err := o.settingsFromPVC(pvc)
	if err != nil {
		return fmt.Errorf("parse annotations for %s: %w", pvc.Name, err)
	}

	if state.State == StateSkipped {
		o.logger.Info("skipping PVC already completed in this orchestrator run", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", o.config.CurrentJobName)
		return nil
	}

	if state.State == StateNoResources {
		state.SnapshotName = o.resourceName("backup-snap", pvc.Name)
		if err := o.createSnapshot(ctx, pvc, settings, state.SnapshotName); err != nil {
			return err
		}
		state.State = StateSnapshotOnly
	}

	if state.State == StateSnapshotOnly {
		if err := o.waitForSnapshotReady(ctx, pvc.Namespace, state.SnapshotName); err != nil {
			return err
		}
		state.ClonePvcName = o.resourceName("backup-clone", pvc.Name)
		if err := o.createClonePVC(ctx, pvc, state.SnapshotName, state.ClonePvcName); err != nil {
			return err
		}
		state.State = StateCloneOnly
	}

	if state.State == StateCloneOnly {
		if err := o.waitForPVCBound(ctx, pvc.Namespace, state.ClonePvcName); err != nil {
			return err
		}
		state.BackupJobName = o.resourceName("backup-job", pvc.Name)
		if err := o.runResticJob(ctx, pvc, settings, state.SnapshotName, state.ClonePvcName, state.BackupJobName); err != nil {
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
			state.VerificationRestorePvcName = o.resourceName("verify-restore", pvc.Name)
			if err := o.createVerificationRestorePVC(ctx, pvc, state.SnapshotName, state.ClonePvcName, state.VerificationRestorePvcName); err != nil {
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
		if err := o.waitForPVCBound(ctx, pvc.Namespace, state.VerificationRestorePvcName); err != nil {
			return err
		}
		state.VerificationJobName = o.resourceName("verify-job", pvc.Name)
		if err := o.runRestoreVerificationJob(ctx, pvc, state.SnapshotName, state.ClonePvcName, state.VerificationRestorePvcName, state.VerificationJobName); err != nil {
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
				"verificationRestorePVC", state.VerificationRestorePvcName,
				"clonePVC", state.ClonePvcName,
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
