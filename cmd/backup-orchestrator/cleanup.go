package main

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type cleanupOptions struct {
	PreserveVerificationArtifacts bool
}

func (o *Orchestrator) cleanupCompletedResources(ctx context.Context, namespace string, state *PipelineState, opts cleanupOptions) error {
	o.logger.Info(
		"cleaning up completed pipeline resources",
		"namespace", namespace,
		"backupJob", state.BackupJobName,
		"verificationJob", state.VerificationJobName,
		"clonePVC", state.ClonePvcName,
		"verificationRestorePVC", state.VerificationRestorePvcName,
		"snapshot", state.SnapshotName,
		"preserveVerificationArtifacts", opts.PreserveVerificationArtifacts,
	)
	if o.config.DryRun {
		return nil
	}

	cleanupCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	if state.VerificationJobName != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification Job for inspection", "namespace", namespace, "job", state.VerificationJobName)
		} else {
			if err := o.deleteJobPods(cleanupCtx, namespace, state.VerificationJobName); err != nil {
				return err
			}

			background := metav1.DeletePropagationBackground
			if err := o.k8sClient.BatchV1().Jobs(namespace).Delete(cleanupCtx, state.VerificationJobName, metav1.DeleteOptions{PropagationPolicy: &background}); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete verification Job %s: %w", state.VerificationJobName, err)
			}
		}
	}

	if state.BackupJobName != "" {
		if err := o.deleteJobPods(cleanupCtx, namespace, state.BackupJobName); err != nil {
			return err
		}

		background := metav1.DeletePropagationBackground
		if err := o.k8sClient.BatchV1().Jobs(namespace).Delete(cleanupCtx, state.BackupJobName, metav1.DeleteOptions{PropagationPolicy: &background}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete backup Job %s: %w", state.BackupJobName, err)
		}
	}

	if state.VerificationRestorePvcName != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification restore PVC for inspection", "namespace", namespace, "pvc", state.VerificationRestorePvcName)
		} else {
			if err := o.k8sClient.CoreV1().PersistentVolumeClaims(namespace).Delete(cleanupCtx, state.VerificationRestorePvcName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete verification restore PVC %s: %w", state.VerificationRestorePvcName, err)
			}
			err := pollWithContext(cleanupCtx, 1*time.Second, func() (bool, error) {
				_, err := o.k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(cleanupCtx, state.VerificationRestorePvcName, metav1.GetOptions{})
				return apierrors.IsNotFound(err), nil
			})
			if err != nil {
				return fmt.Errorf("timeout waiting for verification restore PVC %s deletion: %w", state.VerificationRestorePvcName, err)
			}
		}
	}

	if state.ClonePvcName != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification clone PVC for inspection", "namespace", namespace, "pvc", state.ClonePvcName)
		} else {
			if err := o.k8sClient.CoreV1().PersistentVolumeClaims(namespace).Delete(cleanupCtx, state.ClonePvcName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete clone PVC %s: %w", state.ClonePvcName, err)
			}
			err := pollWithContext(cleanupCtx, 1*time.Second, func() (bool, error) {
				_, err := o.k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(cleanupCtx, state.ClonePvcName, metav1.GetOptions{})
				return apierrors.IsNotFound(err), nil
			})
			if err != nil {
				return fmt.Errorf("timeout waiting for clone PVC %s deletion: %w", state.ClonePvcName, err)
			}
		}
	}

	if state.SnapshotName != "" {
		if opts.PreserveVerificationArtifacts {
			o.logger.Warn("preserving failed verification VolumeSnapshot for inspection", "namespace", namespace, "snapshot", state.SnapshotName)
		} else {
			if err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(namespace).Delete(cleanupCtx, state.SnapshotName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete VolumeSnapshot %s: %w", state.SnapshotName, err)
			}
			err := pollWithContext(cleanupCtx, 1*time.Second, func() (bool, error) {
				_, err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(namespace).Get(cleanupCtx, state.SnapshotName, metav1.GetOptions{})
				return apierrors.IsNotFound(err), nil
			})
			if err != nil {
				return fmt.Errorf("timeout waiting for VolumeSnapshot %s deletion: %w", state.SnapshotName, err)
			}
		}
	}

	return nil
}

func (o *Orchestrator) deleteJobPods(ctx context.Context, namespace, jobName string) error {
	selector := "job-name=" + jobName

	pods, err := o.k8sClient.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return fmt.Errorf("list pods for Job %s: %w", jobName, err)
	}
	o.logger.Info("deleting backup Job pods", "namespace", namespace, "job", jobName, "podCount", len(pods.Items))

	for _, pod := range pods.Items {
		o.logger.Info("deleting backup Job pod", "namespace", namespace, "job", jobName, "pod", pod.Name)
		if err := o.k8sClient.CoreV1().Pods(namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete pod %s for Job %s: %w", pod.Name, jobName, err)
		}
	}

	return pollWithContext(ctx, 2*time.Second, func() (bool, error) {
		pods, err := o.k8sClient.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if err != nil {
			return false, err
		}
		if len(pods.Items) > 0 {
			o.logger.Info("waiting for backup Job pods to disappear", "namespace", namespace, "job", jobName, "remainingPods", len(pods.Items))
		}
		return len(pods.Items) == 0, nil
	})
}
