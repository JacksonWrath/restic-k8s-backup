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
		if state.State == StateJobActive {
			runningItems = append(runningItems, item)
			continue
		}
		queuedItems = append(queuedItems, item)
	}

	var runErrs error
	var errMu sync.Mutex
	var wg sync.WaitGroup

	for _, item := range runningItems {
		item := item
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := o.reconcilePVC(ctx, &item.pvc, item.state); err != nil {
				errMu.Lock()
				runErrs = errors.Join(runErrs, err)
				errMu.Unlock()
			}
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
				errMu.Lock()
				runErrs = errors.Join(runErrs, err)
				errMu.Unlock()
			}
		}()
	}

	wg.Wait()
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
		state.JobName = o.resourceName("backup-job", pvc.Name)
		if err := o.runResticJob(ctx, pvc, settings, state.SnapshotName, state.ClonePvcName, state.JobName); err != nil {
			return err
		}
		state.State = StateJobActive
	}

	if state.State == StateJobActive {
		jobSucceeded, err := o.waitForJobCompletion(ctx, pvc.Namespace, state.JobName)
		if err != nil {
			return err
		}
		state.JobSucceeded = jobSucceeded
		state.State = StateJobCompleted
	}

	if state.State == StateJobCompleted {
		if state.JobSucceeded {
			if err := o.stampSourcePVCSucceeded(ctx, pvc); err != nil {
				o.logger.Warn("failed to stamp source PVC success annotations", "namespace", pvc.Namespace, "pvc", pvc.Name, "error", err)
			}
		}
		if err := o.cleanupCompletedResources(context.Background(), pvc.Namespace, state); err != nil {
			return err
		}
	}

	return nil
}
