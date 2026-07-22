package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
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

	backoffLimit := int32(0)
	ttlSeconds := int32(3600)
	metadata := o.metadataFor(identity, pipeline.StageBackup, kube.Relationships{SnapshotName: snapshotName, ClonePVCName: cloneName})
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        jobName,
			Namespace:   pvc.Namespace,
			Labels:      metadata.Labels,
			Annotations: metadata.Annotations,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttlSeconds,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: metadata.Labels,
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{
						{
							Name:            "restic",
							Image:           o.config.ResticImage,
							ImagePullPolicy: corev1.PullIfNotPresent,
							Command:         []string{"/bin/sh", "-c"},
							Args: []string{
								o.resticScript(pvc, settings),
							},
							Env: func() []corev1.EnvVar {
								env := []corev1.EnvVar{
									{Name: "TARGET_NS", Value: pvc.Namespace},
									{Name: "TARGET_PVC", Value: pvc.Name},
									{Name: "RESTIC_REPOSITORY", Value: resticRepositoryPath(pvc)},
									{Name: "RESTIC_PASSWORD", Value: o.resticPassword},
								}
								if checkEmptySafety {
									env = append(env, corev1.EnvVar{Name: "CHECK_EMPTY_SAFETY", Value: "true"})
								}
								if o.config.RestoreOnly {
									env = append(env, corev1.EnvVar{Name: "RESTORE_ONLY", Value: "true"})
								}
								return env
							}(),
							VolumeMounts: []corev1.VolumeMount{
								{Name: "clone-data", MountPath: "/data", ReadOnly: true},
								{Name: "nfs-data", MountPath: "/mnt/restic-nfs"},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "clone-data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: cloneName,
									ReadOnly:  !o.config.TestHooks.MutateVerificationSnapshot,
								},
							},
						},
						{
							Name: "nfs-data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "backup-nfs-pvc"},
							},
						},
					},
				},
			},
		},
	}

	_, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).Create(ctx, job, metav1.CreateOptions{})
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

	backoffLimit := int32(0)
	ttlSeconds := int32(3600)
	metadata := o.metadataFor(identity, pipeline.StageVerification, kube.Relationships{
		SnapshotName:   snapshotName,
		ClonePVCName:   cloneName,
		RestorePVCName: restorePVCName,
	})
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        jobName,
			Namespace:   pvc.Namespace,
			Labels:      metadata.Labels,
			Annotations: metadata.Annotations,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttlSeconds,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: metadata.Labels,
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{
						{
							Name:            "verify-restore",
							Image:           o.config.ResticImage,
							ImagePullPolicy: corev1.PullIfNotPresent,
							Command:         []string{"/bin/sh", "-c"},
							Args: []string{
								o.restoreVerificationScript(),
							},
							Env: []corev1.EnvVar{
								{Name: "TARGET_NS", Value: pvc.Namespace},
								{Name: "TARGET_PVC", Value: pvc.Name},
								{Name: "RESTIC_REPOSITORY", Value: resticRepositoryPath(pvc)},
								{Name: "RESTIC_PASSWORD", Value: o.resticPassword},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "clone-data", MountPath: "/snapshot", ReadOnly: !o.config.TestHooks.MutateVerificationSnapshot},
								{Name: "restore-data", MountPath: "/restore-target"},
								{Name: "nfs-data", MountPath: "/mnt/restic-nfs"},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "clone-data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: cloneName,
									ReadOnly:  !o.config.TestHooks.MutateVerificationSnapshot,
								},
							},
						},
						{
							Name: "restore-data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: restorePVCName},
							},
						},
						{
							Name: "nfs-data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "backup-nfs-pvc"},
							},
						},
					},
				},
			},
		},
	}

	_, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).Create(ctx, job, metav1.CreateOptions{})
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

	payload := map[string]any{
		"metadata": map[string]any{
			"annotations": annotations,
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal PVC patch: %w", err)
	}

	_, err = o.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(ctx, pvc.Name, types.MergePatchType, body, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("patch source PVC %s: %w", pvc.Name, err)
	}
	return nil
}

func (o *Orchestrator) resticScript(pvc *corev1.PersistentVolumeClaim, settings PVCSettings) string {
	var buf bytes.Buffer
	buf.WriteString("set -euo pipefail\n")
	buf.WriteString("mkdir -p \"$RESTIC_REPOSITORY\"\n")
	buf.WriteString("REPO_EXISTS=false\n")
	buf.WriteString("if restic -r \"$RESTIC_REPOSITORY\" cat config >/dev/null 2>&1; then\n")
	buf.WriteString("  REPO_EXISTS=true\n")
	buf.WriteString("fi\n")
	buf.WriteString("if [ \"$REPO_EXISTS\" = \"false\" ]; then\n")
	buf.WriteString("  if [ \"${RESTORE_ONLY:-false}\" = \"true\" ]; then\n")
	buf.WriteString("    echo \"Restore-only mode and repository does not exist. Skipping backup.\"\n")
	buf.WriteString(fmt.Sprintf("    exit %d\n", restic.ExitCodeSuccess))
	buf.WriteString("  fi\n")
	buf.WriteString("  echo \"Initializing new restic repository...\"\n")
	buf.WriteString("  restic -r \"$RESTIC_REPOSITORY\" init\n")
	buf.WriteString("elif [ \"${CHECK_EMPTY_SAFETY:-false}\" = \"true\" ]; then\n")
	buf.WriteString("  IS_EMPTY=true\n")
	buf.WriteString("  if [ -d /data ]; then\n")
	buf.WriteString("    FILE_COUNT=$(find /data -mindepth 1 -maxdepth 1 ! -name 'lost+found' | wc -l)\n")
	buf.WriteString("    if [ \"$FILE_COUNT\" -ne 0 ]; then\n")
	buf.WriteString("      IS_EMPTY=false\n")
	buf.WriteString("    fi\n")
	buf.WriteString("  fi\n")
	buf.WriteString("  if [ \"$IS_EMPTY\" = \"true\" ]; then\n")
	buf.WriteString("    echo \"SAFETY_CHECK: REPO_EXISTS_AND_PVC_EMPTY\"\n")
	buf.WriteString(fmt.Sprintf("    exit %d\n", restic.ExitCodeRepositoryExistsEmpty))
	buf.WriteString("  else\n")
	buf.WriteString("    echo \"SAFETY_CHECK: REPO_EXISTS_AND_PVC_NOT_EMPTY\"\n")
	buf.WriteString(fmt.Sprintf("    exit %d\n", restic.ExitCodeRepositoryExistsNotEmpty))
	buf.WriteString("  fi\n")
	buf.WriteString("fi\n")
	buf.WriteString("if [ \"${RESTORE_ONLY:-false}\" = \"true\" ]; then\n")
	buf.WriteString("  echo \"Restore-only mode: skipping backup execution.\"\n")
	buf.WriteString(fmt.Sprintf("  exit %d\n", restic.ExitCodeSuccess))
	buf.WriteString("fi\n")
	buf.WriteString(fmt.Sprintf("restic -r \"$RESTIC_REPOSITORY\" backup /data --host %q --tag %q --tag %q\n", o.config.ClusterName, pvc.Namespace, pvc.Name))
	buf.WriteString(fmt.Sprintf("restic -r \"$RESTIC_REPOSITORY\" forget --keep-daily %d --keep-weekly %d --prune\n", settings.KeepDaily, settings.KeepWeekly))
	return buf.String()
}

func (o *Orchestrator) restoreVerificationScript() string {
	var buf bytes.Buffer
	buf.WriteString("set -euo pipefail\n")
	if o.config.TestHooks.MutateVerificationSnapshot {
		buf.WriteString("echo \"Mutating snapshot clone before restore verification (test mode)...\"\n")
		buf.WriteString("printf 'corrupted snapshot sentinel\\n' > /snapshot/configs/restore-check.txt\n")
		buf.WriteString("sync\n")
	}
	buf.WriteString("rm -rf /restore-target/data\n")
	buf.WriteString("mkdir -p /restore-target\n")
	buf.WriteString("restic -r \"$RESTIC_REPOSITORY\" restore latest --target /restore-target\n")
	buf.WriteString("if [ ! -d /restore-target/data ]; then\n")
	buf.WriteString("  echo \"restic restore did not recreate /restore-target/data\" >&2\n")
	buf.WriteString(fmt.Sprintf("  exit %d\n", restic.ExitCodeFailure))
	buf.WriteString("fi\n")
	buf.WriteString("if ! diff -qr /snapshot /restore-target/data; then\n")
	buf.WriteString("  echo \"[RESTORE_VERIFICATION_FAILED] restored data does not match snapshot marker\" >&2\n")
	buf.WriteString(fmt.Sprintf("  exit %d\n", restic.ExitCodeVerificationMismatch))
	buf.WriteString("fi\n")
	return buf.String()
}

func (o *Orchestrator) runRestoreJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotID, jobName string) error {
	if err := config.ValidateRestoreSelector(snapshotID); err != nil {
		return fmt.Errorf("invalid %s value %q: %w", restoreTriggerAnnotation, snapshotID, err)
	}
	o.logger.Info("creating restic restore Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName)
	if o.config.DryRun {
		return nil
	}

	backoffLimit := int32(0)
	ttlSeconds := int32(3600)
	metadata := o.metadataFor(identity, pipeline.StageRestore, kube.Relationships{SnapshotName: snapshotID})
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        jobName,
			Namespace:   pvc.Namespace,
			Labels:      metadata.Labels,
			Annotations: metadata.Annotations,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttlSeconds,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: metadata.Labels,
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{
						{
							Name:            "restic",
							Image:           o.config.ResticImage,
							ImagePullPolicy: corev1.PullIfNotPresent,
							Command:         []string{"/bin/sh", "-c"},
							Args: []string{
								o.restoreScript(snapshotID),
							},
							Env: []corev1.EnvVar{
								{Name: "TARGET_NS", Value: pvc.Namespace},
								{Name: "TARGET_PVC", Value: pvc.Name},
								{Name: "RESTIC_REPOSITORY", Value: resticRepositoryPath(pvc)},
								{Name: "RESTIC_PASSWORD", Value: o.resticPassword},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "target-data", MountPath: "/target"},
								{Name: "nfs-data", MountPath: "/mnt/restic-nfs"},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "target-data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: pvc.Name,
									ReadOnly:  false,
								},
							},
						},
						{
							Name: "nfs-data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "backup-nfs-pvc"},
							},
						},
					},
				},
			},
		},
	}

	_, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).Create(ctx, job, metav1.CreateOptions{})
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

func (o *Orchestrator) restoreScript(snapshotID string) string {
	var buf bytes.Buffer
	buf.WriteString("set -euo pipefail\n")
	buf.WriteString("SNAPSHOT_ID=\"" + snapshotID + "\"\n")
	buf.WriteString("if [ \"$SNAPSHOT_ID\" = \"latest\" ]; then\n")
	buf.WriteString("  SNAPSHOT_ID=$(restic -r \"$RESTIC_REPOSITORY\" snapshots --latest 1 --json | grep -o '\"id\":\"[^\"]*' | head -n 1 | cut -d'\"' -f4)\n")
	buf.WriteString("fi\n")
	buf.WriteString("echo \"Resolving restore snapshot ID to: $SNAPSHOT_ID\"\n")
	buf.WriteString("restic -r \"$RESTIC_REPOSITORY\" restore \"$SNAPSHOT_ID\" --target /target\n")
	buf.WriteString("echo \"Tagging snapshot with restore timestamp...\"\n")
	buf.WriteString("restic -r \"$RESTIC_REPOSITORY\" tag --add \"restored-at:$(date -Iseconds)\" \"$SNAPSHOT_ID\"\n")
	buf.WriteString("echo \"RESTORE_SUCCESS_SNAPSHOT_ID: $SNAPSHOT_ID\"\n")
	return buf.String()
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

	payloadAnnotations := map[string]any{
		restoreTriggerAnnotation: nil,
	}

	if succeeded {
		annotations[lastRestoreSnapshotAnnotation] = resolvedSnapshotID
		annotations[lastBackupAtAnnotation] = o.now().Format(time.RFC3339)
		annotations[lastBackupStatusAnnotation] = "Succeeded"
		annotations[lastBackupRunAnnotation] = "restored-from-" + resolvedSnapshotID
		payloadAnnotations[lastRestoreTimestampAnnotation] = annotations[lastRestoreTimestampAnnotation]
		payloadAnnotations[lastRestoreSnapshotAnnotation] = annotations[lastRestoreSnapshotAnnotation]
		payloadAnnotations[lastBackupAtAnnotation] = annotations[lastBackupAtAnnotation]
		payloadAnnotations[lastBackupStatusAnnotation] = annotations[lastBackupStatusAnnotation]
		payloadAnnotations[lastBackupRunAnnotation] = annotations[lastBackupRunAnnotation]
	} else {
		annotations[lastRestoreSnapshotAnnotation] = "failed-to-restore-" + triggerVal
		payloadAnnotations[lastRestoreTimestampAnnotation] = annotations[lastRestoreTimestampAnnotation]
		payloadAnnotations[lastRestoreSnapshotAnnotation] = annotations[lastRestoreSnapshotAnnotation]
	}

	payload := map[string]any{
		"metadata": map[string]any{
			"annotations": payloadAnnotations,
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal PVC patch: %w", err)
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
