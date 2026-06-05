package main

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (o *Orchestrator) cleanupCompletedResources(ctx context.Context, namespace string, state *PipelineState) error {
	o.logger.Info("cleaning up completed pipeline resources", "namespace", namespace, "job", state.JobName, "clonePVC", state.ClonePvcName, "snapshot", state.SnapshotName)
	if o.config.DryRun {
		return nil
	}

	cleanupCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	if state.JobName != "" {
		if err := o.deleteJobPods(cleanupCtx, namespace, state.JobName); err != nil {
			return err
		}

		background := metav1.DeletePropagationBackground
		if err := o.k8sClient.BatchV1().Jobs(namespace).Delete(cleanupCtx, state.JobName, metav1.DeleteOptions{PropagationPolicy: &background}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete Job %s: %w", state.JobName, err)
		}
	}

	if state.ClonePvcName != "" {
		if err := o.k8sClient.CoreV1().PersistentVolumeClaims(namespace).Delete(cleanupCtx, state.ClonePvcName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete clone PVC %s: %w", state.ClonePvcName, err)
		}
	}

	if state.SnapshotName != "" {
		if err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(namespace).Delete(cleanupCtx, state.SnapshotName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete VolumeSnapshot %s: %w", state.SnapshotName, err)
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
