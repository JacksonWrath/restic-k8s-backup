package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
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

	if err := o.kubeClient.CreateOrValidateJob(ctx, job); err != nil {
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

	if err := o.kubeClient.CreateOrValidateJob(ctx, job); err != nil {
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

	result, err := o.kubeClient.WaitForJobCompletion(ctx, namespace, jobName, 5*time.Second, podPendingTimeout, o.now)

	cancelLogs()
	<-logDone

	if err != nil {
		return false, err
	}
	if result.PendingPodName != "" {
		o.logger.Error("pod stayed in Pending phase longer than timeout", "namespace", namespace, "job", jobName, "pod", result.PendingPodName, "pendingDuration", result.PendingFor, "timeout", podPendingTimeout)
	}
	return result.Succeeded, nil
}

func (o *Orchestrator) streamJobLogs(ctx context.Context, namespace, jobName string) {
	stream, podName, err := o.kubeClient.OpenJobLogs(ctx, namespace, jobName, true)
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
	pod, err := o.kubeClient.WaitForJobPod(ctx, namespace, jobName, 3*time.Second)
	if err != nil {
		return "", err
	}
	return pod.Name, nil
}

func (o *Orchestrator) describeJobFailure(ctx context.Context, namespace, jobName string) string {
	return o.kubeClient.InspectJobFailure(ctx, namespace, jobName).String()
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

	if err := o.kubeClient.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, annotations); err != nil {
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

	if err := o.kubeClient.CreateOrValidateJob(ctx, job); err != nil {
		return fmt.Errorf("create restore Job %s: %w", jobName, err)
	}
	return nil
}

func resticRepositoryPath(pvc *corev1.PersistentVolumeClaim) string {
	return "/mnt/restic-nfs/" + pvc.Namespace + "-" + pvc.Name
}

func (o *Orchestrator) reconcileRestore(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, hasTrigger bool) error {
	if state.Phase() == pipeline.PhaseNeedsAttention {
		return fmt.Errorf("pipeline for PVC %s needs attention: %s", pvc.Name, strings.Join(state.Reasons(), "; "))
	}
	if state.Phase() != pipeline.PhaseRestoreJobActive && state.Phase() != pipeline.PhaseRestoreJobCompleted {
		if state.Phase() != pipeline.PhaseReady {
			return fmt.Errorf("restore requested for PVC %s while backup pipeline is in phase %q", pvc.Name, state.Phase())
		}
		var err error
		state, err = o.newPipelineState(pvc.Name, pipeline.OperationRestore)
		if err != nil {
			return fmt.Errorf("create restore pipeline identity for PVC %s: %w", pvc.Name, err)
		}
		snapshotID := "latest"
		if hasTrigger {
			snapshotID = pvc.Annotations[restoreTriggerAnnotation]
		}
		restoreJobName := o.resourceName("restore-job", state.Identity())
		if err := o.runRestoreJob(ctx, pvc, state.Identity(), snapshotID, restoreJobName); err != nil {
			return err
		}
		state, err = state.WithRestoreJob(snapshotID, restoreJobName)
		if err != nil {
			return err
		}
	}

	if state.Phase() == pipeline.PhaseRestoreJobActive {
		jobSucceeded, err := o.waitForJobCompletion(ctx, pvc.Namespace, state.RestoreJobName())
		if err != nil {
			return err
		}
		state, err = state.CompleteRunner(jobSucceeded)
		if err != nil {
			return err
		}
	}

	if state.Phase() == pipeline.PhaseRestoreJobCompleted {
		if state.Outcome() != pipeline.OutcomeSucceeded {
			failureDetail := o.describeJobFailure(ctx, pvc.Namespace, state.RestoreJobName())
			o.logger.Error("restore Job failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.RestoreJobName(), "detail", failureDetail)

			if err := o.stampRestoreResult(ctx, pvc, false, state.RestoreSelector(), ""); err != nil {
				return fmt.Errorf("persist restore failure before cleanup: %w", err)
			}

			if err := o.deleteRestoreJobBounded(ctx, pvc.Namespace, state); err != nil {
				o.logger.Warn("failed to clean up failed restore job", "namespace", pvc.Namespace, "job", state.RestoreJobName(), "error", err)
			}
			return fmt.Errorf("restore job %s failed for PVC %s: %s", state.RestoreJobName(), pvc.Name, failureDetail)
		}

		resolvedSnapshotID := o.parseRestoredSnapshotID(ctx, pvc.Namespace, state.RestoreJobName())
		if resolvedSnapshotID == "" {
			resolvedSnapshotID = state.RestoreSelector()
		}

		if err := o.stampRestoreResult(ctx, pvc, true, state.RestoreSelector(), resolvedSnapshotID); err != nil {
			return fmt.Errorf("failed to stamp restore success annotations: %w", err)
		}

		o.logger.Info("restore Job completed successfully, cleaning up job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.RestoreJobName())
		if err := o.deleteRestoreJobBounded(ctx, pvc.Namespace, state); err != nil {
			o.logger.Warn("failed to clean up completed restore job", "namespace", pvc.Namespace, "job", state.RestoreJobName(), "error", err)
		}
	}

	return nil
}

func (o *Orchestrator) parseRestoredSnapshotID(ctx context.Context, namespace, jobName string) string {
	stream, _, err := o.kubeClient.OpenJobLogs(ctx, namespace, jobName, false)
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

	if err := o.kubeClient.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, annotations, restoreTriggerAnnotation); err != nil {
		return fmt.Errorf("patch source PVC %s: %w", pvc.Name, err)
	}
	return nil
}

func (o *Orchestrator) getJobExitCode(ctx context.Context, namespace, jobName string) restic.ExitCode {
	exitCode, found, err := o.kubeClient.JobContainerExitCode(ctx, namespace, jobName, "restic")
	if err != nil || !found {
		return restic.ExitCodeUnknown
	}
	return restic.ExitCode(exitCode)
}

func (o *Orchestrator) deleteRestoreJobBounded(ctx context.Context, namespace string, state pipeline.State) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	return o.kubeClient.DeleteJob(cleanupCtx, namespace, state.RestoreJobName(), kube.PipelineOwnership(state.Identity(), pipeline.StageRestore))
}
