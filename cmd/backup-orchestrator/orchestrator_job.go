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
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func (o *Orchestrator) runResticJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, settings PVCSettings, snapshotName, cloneName, jobName string) error {
	o.logger.Info("creating restic backup Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName)
	if o.config.DryRun {
		return nil
	}

	backoffLimit := int32(0)
	ttlSeconds := int32(3600)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        jobName,
			Namespace:   pvc.Namespace,
			Labels:      o.labelsFor(pvc.Name, "backup", snapshotName, cloneName),
			Annotations: map[string]string{timestampAnnotation: strconv.FormatInt(time.Now().Unix(), 10)},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttlSeconds,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						sourcePVCLabel: pvc.Name,
					},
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
							Env: []corev1.EnvVar{
								{Name: "TARGET_NS", Value: pvc.Namespace},
								{Name: "TARGET_PVC", Value: pvc.Name},
								{Name: "RESTIC_REPOSITORY", Value: "/mnt/restic-nfs/repos/" + pvc.Namespace + "-" + pvc.Name},
								{Name: "RESTIC_PASSWORD", Value: o.resticPassword},
							},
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
									ReadOnly:  !o.config.TestMutateVerificationSnapshot,
								},
							},
						},
						{
							Name: "nfs-data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: o.config.NfsPvcName},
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

func (o *Orchestrator) runRestoreVerificationJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, snapshotName, cloneName, restorePVCName, jobName string) error {
	o.logger.Info("creating restore verification Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName, "restorePVC", restorePVCName)
	if o.config.DryRun {
		return nil
	}

	backoffLimit := int32(0)
	ttlSeconds := int32(3600)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: pvc.Namespace,
			Labels: func() map[string]string {
				labels := o.labelsFor(pvc.Name, "verify", snapshotName, cloneName)
				labels[restorePVCNameLabel] = restorePVCName
				return labels
			}(),
			Annotations: map[string]string{timestampAnnotation: strconv.FormatInt(time.Now().Unix(), 10)},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttlSeconds,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						sourcePVCLabel: pvc.Name,
					},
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
								{Name: "RESTIC_REPOSITORY", Value: "/mnt/restic-nfs/repos/" + pvc.Namespace + "-" + pvc.Name},
								{Name: "RESTIC_PASSWORD", Value: o.resticPassword},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "clone-data", MountPath: "/snapshot", ReadOnly: !o.config.TestMutateVerificationSnapshot},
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
									ReadOnly:  !o.config.TestMutateVerificationSnapshot,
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
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: o.config.NfsPvcName},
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
		lastBackupAtAnnotation:     time.Now().Format(time.RFC3339),
		lastBackupStatusAnnotation: "Succeeded",
	}
	if validatedRestore {
		annotations[lastRestoreValidationAt] = time.Now().Format(time.RFC3339)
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
	buf.WriteString("if ! restic -r \"$RESTIC_REPOSITORY\" cat config >/dev/null 2>&1; then\n")
	buf.WriteString("  echo \"Initializing new restic repository...\"\n")
	buf.WriteString("  restic -r \"$RESTIC_REPOSITORY\" init\n")
	buf.WriteString("fi\n")
	buf.WriteString(fmt.Sprintf("restic -r \"$RESTIC_REPOSITORY\" backup /data --host %q --tag %q --tag %q\n", o.config.ClusterName, pvc.Namespace, pvc.Name))
	buf.WriteString(fmt.Sprintf("restic -r \"$RESTIC_REPOSITORY\" forget --keep-daily %d --keep-weekly %d --prune\n", settings.KeepDaily, settings.KeepWeekly))
	return buf.String()
}

func (o *Orchestrator) restoreVerificationScript() string {
	var buf bytes.Buffer
	buf.WriteString("set -euo pipefail\n")
	if o.config.TestMutateVerificationSnapshot {
		buf.WriteString("echo \"Mutating snapshot clone before restore verification (test mode)...\"\n")
		buf.WriteString("printf 'corrupted snapshot sentinel\\n' > /snapshot/configs/restore-check.txt\n")
		buf.WriteString("sync\n")
	}
	buf.WriteString("rm -rf /restore-target/data\n")
	buf.WriteString("mkdir -p /restore-target\n")
	buf.WriteString("restic -r \"$RESTIC_REPOSITORY\" restore latest --target /restore-target\n")
	buf.WriteString("if [ ! -d /restore-target/data ]; then\n")
	buf.WriteString("  echo \"restic restore did not recreate /restore-target/data\" >&2\n")
	buf.WriteString("  exit 1\n")
	buf.WriteString("fi\n")
	buf.WriteString("diff -qr /snapshot /restore-target/data\n")
	return buf.String()
}
