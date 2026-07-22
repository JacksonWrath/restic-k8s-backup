package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func (o *Orchestrator) runResticJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, settings PVCSettings, identity pipeline.Identity, snapshotName, cloneName, jobName string, checkEmptySafety bool) error {
	o.logger.Info("creating restic backup Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageBackup, kube.Relationships{SnapshotName: snapshotName, ClonePVCName: cloneName})
	environment := restic.CommonEnvironment(restic.EnvironmentSpec{
		TargetNamespace: pvc.Namespace,
		TargetPVC:       pvc.Name,
		Repository:      resticRepositoryPath(pvc),
		Password:        o.resticPassword,
	})
	environment = append(environment,
		corev1.EnvVar{Name: "RESTIC_HOST", Value: o.config.ClusterName},
		corev1.EnvVar{Name: "KEEP_DAILY", Value: strconv.Itoa(settings.KeepDaily)},
		corev1.EnvVar{Name: "KEEP_WEEKLY", Value: strconv.Itoa(settings.KeepWeekly)},
	)
	if checkEmptySafety {
		environment = append(environment, corev1.EnvVar{Name: "CHECK_EMPTY_SAFETY", Value: "true"})
	}
	if o.config.RestoreOnly {
		environment = append(environment, corev1.EnvVar{Name: "RESTORE_ONLY", Value: "true"})
	}

	job, err := restic.BuildRunnerJob(restic.RunnerSpec{
		Name: jobName, Namespace: pvc.Namespace, Image: o.config.ResticImage,
		ContainerName: "restic", Stage: pipeline.StageBackup, Metadata: metadata,
		Script: restic.Script(pipeline.StageBackup), Environment: environment,
		VolumeMounts: []corev1.VolumeMount{
			{Name: "clone-data", MountPath: "/data", ReadOnly: true},
			restic.NFSVolumeMount(),
		},
		Volumes: []corev1.Volume{
			restic.PVCVolume("clone-data", cloneName, !o.config.TestHooks.MutateVerificationSnapshot),
			restic.NFSVolume("backup-nfs-pvc"),
		},
		ResultExpectation: restic.ExpectExitCode,
	})
	if err != nil {
		return fmt.Errorf("build backup Job %s: %w", jobName, err)
	}

	_, err = o.k8sClient.BatchV1().Jobs(pvc.Namespace).Create(ctx, job, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("create Job %s: %w", jobName, err)
	}
	return nil
}

func (o *Orchestrator) runRestoreVerificationJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotName, cloneName, restorePVCName, jobName string) error {
	o.logger.Info("creating restore verification Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName, "restorePVC", restorePVCName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageVerification, kube.Relationships{
		SnapshotName:   snapshotName,
		ClonePVCName:   cloneName,
		RestorePVCName: restorePVCName,
	})
	environment := restic.CommonEnvironment(restic.EnvironmentSpec{
		TargetNamespace: pvc.Namespace,
		TargetPVC:       pvc.Name,
		Repository:      resticRepositoryPath(pvc),
		Password:        o.resticPassword,
	})
	if o.config.TestHooks.MutateVerificationSnapshot {
		environment = append(environment, corev1.EnvVar{Name: "MUTATE_VERIFICATION_SNAPSHOT", Value: "true"})
	}
	job, err := restic.BuildRunnerJob(restic.RunnerSpec{
		Name: jobName, Namespace: pvc.Namespace, Image: o.config.ResticImage,
		ContainerName: "verify-restore", Stage: pipeline.StageVerification, Metadata: metadata,
		Script: restic.Script(pipeline.StageVerification), Environment: environment,
		VolumeMounts: []corev1.VolumeMount{
			{Name: "clone-data", MountPath: "/snapshot", ReadOnly: !o.config.TestHooks.MutateVerificationSnapshot},
			{Name: "restore-data", MountPath: "/restore-target"},
			restic.NFSVolumeMount(),
		},
		Volumes: []corev1.Volume{
			restic.PVCVolume("clone-data", cloneName, !o.config.TestHooks.MutateVerificationSnapshot),
			restic.PVCVolume("restore-data", restorePVCName, false),
			restic.NFSVolume("backup-nfs-pvc"),
		},
		ResultExpectation: restic.ExpectJobSuccess,
	})
	if err != nil {
		return fmt.Errorf("build verification Job %s: %w", jobName, err)
	}

	_, err = o.k8sClient.BatchV1().Jobs(pvc.Namespace).Create(ctx, job, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("create verification Job %s: %w", jobName, err)
	}
	return nil
}

var podPendingTimeout = 5 * time.Minute

func (o *Orchestrator) waitForJobCompletion(ctx context.Context, namespace, jobName string) (bool, error) {
	o.logger.Info("waiting for restic Job to complete", "namespace", namespace, "job", jobName)
	if o.config.DryRun {
		return true, nil
	}

	logCtx, cancelLogs := context.WithCancel(ctx)
	defer cancelLogs()

	logDone := make(chan struct{})
	go func() {
		defer close(logDone)
		o.streamJobLogs(logCtx, namespace, jobName)
	}()

	var pendingStart time.Time
	var succeeded bool
	err := pollWithContext(ctx, 5*time.Second, func() (bool, error) {
		job, err := o.k8sClient.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		completed, ok := jobCompletion(job.Status)
		if completed {
			succeeded = ok
			return true, nil
		}

		pods, err := o.k8sClient.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "job-name=" + jobName,
		})
		if err == nil && len(pods.Items) > 0 {
			sort.Slice(pods.Items, func(i, j int) bool {
				return pods.Items[i].CreationTimestamp.Time.Before(pods.Items[j].CreationTimestamp.Time)
			})
			pod := pods.Items[0]
			if pod.Status.Phase == corev1.PodPending {
				if pendingStart.IsZero() {
					if !pod.CreationTimestamp.IsZero() {
						pendingStart = pod.CreationTimestamp.Time
					} else {
						pendingStart = o.now()
					}
				}
				pendingDuration := o.now().Sub(pendingStart)
				if pendingDuration > podPendingTimeout {
					o.logger.Error("pod stayed in Pending phase longer than timeout", "namespace", namespace, "job", jobName, "pod", pod.Name, "pendingDuration", pendingDuration, "timeout", podPendingTimeout)
					succeeded = false
					return true, nil
				}
			} else {
				pendingStart = time.Time{}
			}
		}

		return false, nil
	})

	cancelLogs()
	<-logDone

	if err != nil {
		return false, err
	}
	return succeeded, nil
}

func (o *Orchestrator) streamJobLogs(ctx context.Context, namespace, jobName string) {
	podName, err := o.waitForJobPod(ctx, namespace, jobName)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			o.logger.Warn("unable to attach to restic Job logs", "namespace", namespace, "job", jobName, "error", err)
		}
		return
	}

	req := o.k8sClient.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{Follow: true})
	stream, err := req.Stream(ctx)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			o.logger.Warn("unable to stream pod logs", "namespace", namespace, "job", jobName, "pod", podName, "error", err)
		}
		return
	}
	defer stream.Close()

	scanner := bufio.NewScanner(stream)
	for scanner.Scan() {
		o.logger.Info("restic job log", "job", jobName, "pod", podName, "line", scanner.Text())
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, context.Canceled) {
		o.logger.Warn("log stream ended with error", "namespace", namespace, "job", jobName, "pod", podName, "error", err)
	}
}

func (o *Orchestrator) waitForJobPod(ctx context.Context, namespace, jobName string) (string, error) {
	return pollValueWithContext(ctx, 3*time.Second, func() (string, bool, error) {
		pods, err := o.k8sClient.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "job-name=" + jobName,
		})
		if err != nil {
			return "", false, err
		}
		if len(pods.Items) == 0 {
			return "", false, nil
		}
		sort.Slice(pods.Items, func(i, j int) bool {
			return pods.Items[i].CreationTimestamp.Time.Before(pods.Items[j].CreationTimestamp.Time)
		})
		return pods.Items[0].Name, true, nil
	})
}

func (o *Orchestrator) describeJobFailure(ctx context.Context, namespace, jobName string) string {
	job, err := o.k8sClient.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
	if err == nil {
		for _, cond := range job.Status.Conditions {
			if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
				parts := make([]string, 0, 2)
				if cond.Reason != "" {
					parts = append(parts, "job reason="+cond.Reason)
				}
				if cond.Message != "" {
					parts = append(parts, "message="+cond.Message)
				}
				if len(parts) > 0 {
					return strings.Join(parts, ", ")
				}
			}
		}
	}

	pods, err := o.k8sClient.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + jobName,
	})
	if err != nil || len(pods.Items) == 0 {
		return "job did not succeed; inspect verification job logs for details"
	}

	sort.Slice(pods.Items, func(i, j int) bool {
		return pods.Items[i].CreationTimestamp.Time.After(pods.Items[j].CreationTimestamp.Time)
	})
	pod := pods.Items[0]

	if pod.Status.Phase == corev1.PodPending {
		parts := []string{"pod=" + pod.Name, "phase=Pending"}
		for _, status := range pod.Status.ContainerStatuses {
			if status.State.Waiting != nil {
				if status.State.Waiting.Reason != "" {
					parts = append(parts, "containerReason="+status.State.Waiting.Reason)
				}
				if status.State.Waiting.Message != "" {
					parts = append(parts, "containerMessage="+status.State.Waiting.Message)
				}
			}
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Status == corev1.ConditionFalse && cond.Message != "" {
				parts = append(parts, "podConditionMessage="+cond.Message)
			}
		}
		if len(parts) == 2 {
			parts = append(parts, "reason=timed out waiting in Pending phase (>5 minutes)")
		}
		return strings.Join(parts, ", ")
	}

	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Terminated != nil {
			parts := []string{"container=" + status.Name}
			if status.State.Terminated.Reason != "" {
				parts = append(parts, "reason="+status.State.Terminated.Reason)
			}
			if status.State.Terminated.Message != "" {
				parts = append(parts, "message="+status.State.Terminated.Message)
			}
			return strings.Join(parts, ", ")
		}
	}

	return "job did not succeed; inspect verification job logs for details"
}

func (o *Orchestrator) stampSourcePVCSucceeded(ctx context.Context, pvc *corev1.PersistentVolumeClaim, validatedRestore bool) error {
	if o.config.DryRun || o.config.CurrentJobName == "" {
		return nil
	}

	annotations := map[string]string{
		lastBackupRunAnnotation:    o.config.CurrentJobName,
		lastBackupAtAnnotation:     o.now().Format(time.RFC3339),
		lastBackupStatusAnnotation: "Succeeded",
	}
	if validatedRestore {
		annotations[lastRestoreValidationAt] = o.now().Format(time.RFC3339)
	}

	body, err := kube.BuildAnnotationMergePatch(annotations)
	if err != nil {
		return fmt.Errorf("build source PVC success patch: %w", err)
	}

	_, err = o.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(ctx, pvc.Name, types.MergePatchType, body, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("patch source PVC %s: %w", pvc.Name, err)
	}
	return nil
}

func (o *Orchestrator) runRestoreJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotID, jobName string) error {
	if err := config.ValidateRestoreSelector(snapshotID); err != nil {
		return fmt.Errorf("invalid %s value %q: %w", restoreTriggerAnnotation, snapshotID, err)
	}
	o.logger.Info("creating restic restore Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageRestore, kube.Relationships{SnapshotName: snapshotID})
	environment := restic.CommonEnvironment(restic.EnvironmentSpec{
		TargetNamespace: pvc.Namespace,
		TargetPVC:       pvc.Name,
		Repository:      resticRepositoryPath(pvc),
		Password:        o.resticPassword,
	})
	environment = append(environment, corev1.EnvVar{Name: "RESTIC_SNAPSHOT_ID", Value: snapshotID})
	job, err := restic.BuildRunnerJob(restic.RunnerSpec{
		Name: jobName, Namespace: pvc.Namespace, Image: o.config.ResticImage,
		ContainerName: "restic", Stage: pipeline.StageRestore, Metadata: metadata,
		Script: restic.Script(pipeline.StageRestore), Environment: environment,
		VolumeMounts: []corev1.VolumeMount{
			{Name: "target-data", MountPath: "/target"},
			restic.NFSVolumeMount(),
		},
		Volumes: []corev1.Volume{
			restic.PVCVolume("target-data", pvc.Name, false),
			restic.NFSVolume("backup-nfs-pvc"),
		},
		ResultExpectation: restic.ExpectRestoreSnapshotID,
	})
	if err != nil {
		return fmt.Errorf("build restore Job %s: %w", jobName, err)
	}

	_, err = o.k8sClient.BatchV1().Jobs(pvc.Namespace).Create(ctx, job, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("create restore Job %s: %w", jobName, err)
	}
	return nil
}

func resticRepositoryPath(pvc *corev1.PersistentVolumeClaim) string {
	return "/mnt/restic-nfs/" + pvc.Namespace + "-" + pvc.Name
}

func (o *Orchestrator) reconcileRestore(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state *PipelineState, hasTrigger bool) error {
	if err := o.ensurePipelineIdentity(state, pvc.Name, pipeline.OperationRestore); err != nil {
		return fmt.Errorf("create restore pipeline identity for PVC %s: %w", pvc.Name, err)
	}
	if state.State != StateRestoreJobActive && state.State != StateRestoreJobCompleted {
		snapshotID := "latest"
		if hasTrigger {
			snapshotID = pvc.Annotations[restoreTriggerAnnotation]
		}
		state.BackupJobName = o.resourceName("restore-job", state.Identity)
		state.SnapshotName = snapshotID // Store original snapshotID target
		if err := o.runRestoreJob(ctx, pvc, state.Identity, snapshotID, state.BackupJobName); err != nil {
			return err
		}
		state.State = StateRestoreJobActive
	}

	if state.State == StateRestoreJobActive {
		jobSucceeded, err := o.waitForJobCompletion(ctx, pvc.Namespace, state.BackupJobName)
		if err != nil {
			return err
		}
		state.BackupJobSucceeded = jobSucceeded
		state.State = StateRestoreJobCompleted
	}

	if state.State == StateRestoreJobCompleted {
		if !state.BackupJobSucceeded {
			failureDetail := o.describeJobFailure(ctx, pvc.Namespace, state.BackupJobName)
			o.logger.Error("restore Job failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.BackupJobName, "detail", failureDetail)

			if err := o.stampRestoreResult(ctx, pvc, false, state.SnapshotName, ""); err != nil {
				o.logger.Warn("failed to stamp restore failure annotations", "namespace", pvc.Namespace, "pvc", pvc.Name, "error", err)
			}

			background := metav1.DeletePropagationBackground
			if err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).Delete(context.Background(), state.BackupJobName, metav1.DeleteOptions{PropagationPolicy: &background}); err != nil {
				o.logger.Warn("failed to clean up failed restore job", "namespace", pvc.Namespace, "job", state.BackupJobName, "error", err)
			}
			return fmt.Errorf("restore job %s failed for PVC %s: %s", state.BackupJobName, pvc.Name, failureDetail)
		}

		resolvedSnapshotID := o.parseRestoredSnapshotID(ctx, pvc.Namespace, state.BackupJobName)
		if resolvedSnapshotID == "" {
			resolvedSnapshotID = state.SnapshotName
		}

		if err := o.stampRestoreResult(ctx, pvc, true, state.SnapshotName, resolvedSnapshotID); err != nil {
			return fmt.Errorf("failed to stamp restore success annotations: %w", err)
		}

		o.logger.Info("restore Job completed successfully, cleaning up job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.BackupJobName)
		background := metav1.DeletePropagationBackground
		if err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).Delete(context.Background(), state.BackupJobName, metav1.DeleteOptions{PropagationPolicy: &background}); err != nil {
			o.logger.Warn("failed to clean up completed restore job", "namespace", pvc.Namespace, "job", state.BackupJobName, "error", err)
		}
	}

	return nil
}

func (o *Orchestrator) parseRestoredSnapshotID(ctx context.Context, namespace, jobName string) string {
	podName, err := o.waitForJobPod(ctx, namespace, jobName)
	if err != nil {
		return ""
	}

	req := o.k8sClient.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{})
	stream, err := req.Stream(ctx)
	if err != nil {
		return ""
	}
	defer stream.Close()

	buf := new(bytes.Buffer)
	_, _ = io.Copy(buf, stream)
	scanner := bufio.NewScanner(buf)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "RESTORE_SUCCESS_SNAPSHOT_ID: ") {
			return strings.TrimPrefix(line, "RESTORE_SUCCESS_SNAPSHOT_ID: ")
		}
	}
	return ""
}

func (o *Orchestrator) stampRestoreResult(ctx context.Context, pvc *corev1.PersistentVolumeClaim, succeeded bool, triggerVal, resolvedSnapshotID string) error {
	if o.config.DryRun {
		return nil
	}

	annotations := map[string]string{
		lastRestoreTimestampAnnotation: o.now().Format(time.RFC3339),
	}

	if succeeded {
		annotations[lastRestoreSnapshotAnnotation] = resolvedSnapshotID
		annotations[lastBackupAtAnnotation] = o.now().Format(time.RFC3339)
		annotations[lastBackupStatusAnnotation] = "Succeeded"
		annotations[lastBackupRunAnnotation] = "restored-from-" + resolvedSnapshotID
	} else {
		annotations[lastRestoreSnapshotAnnotation] = "failed-to-restore-" + triggerVal
	}

	body, err := kube.BuildAnnotationMergePatch(annotations, restoreTriggerAnnotation)
	if err != nil {
		return fmt.Errorf("build restore result PVC patch: %w", err)
	}

	_, err = o.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(ctx, pvc.Name, types.MergePatchType, body, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("patch source PVC %s: %w", pvc.Name, err)
	}
	return nil
}

func (o *Orchestrator) getJobExitCode(ctx context.Context, namespace, jobName string) restic.ExitCode {
	pods, err := o.k8sClient.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + jobName,
	})
	if err != nil || len(pods.Items) == 0 {
		return restic.ExitCodeUnknown
	}
	sort.Slice(pods.Items, func(i, j int) bool {
		return pods.Items[i].CreationTimestamp.Time.After(pods.Items[j].CreationTimestamp.Time)
	})
	pod := pods.Items[0]
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == "restic" && status.State.Terminated != nil {
			return restic.ExitCode(status.State.Terminated.ExitCode)
		}
	}
	return restic.ExitCodeUnknown
}
