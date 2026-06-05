package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

const (
	backupEnabledLabel         = "backup.restic.io/enabled"
	orchestratedByLabel        = "backup.restic.io/orchestrated-by"
	sourcePVCLabel             = "backup.restic.io/source-pvc"
	stageLabel                 = "backup.restic.io/stage"
	snapshotNameLabel          = "backup.restic.io/snapshot-name"
	clonePVCNameLabel          = "backup.restic.io/clone-pvc-name"
	jobNameLabel               = "backup.restic.io/job-name"
	timestampAnnotation        = "backup.restic.io/timestamp"
	lastBackupRunAnnotation    = "backup.restic.io/last-backup-run"
	lastBackupAtAnnotation     = "backup.restic.io/last-backup-timestamp"
	lastBackupStatusAnnotation = "backup.restic.io/last-backup-status"
	snapshotClassAnnotation    = "backup.restic.io/snapshot-class"
	keepDailyAnnotation        = "backup.restic.io/retention-keep-daily"
	keepWeeklyAnnotation       = "backup.restic.io/retention-keep-weekly"
)

var volumeSnapshotGVR = schema.GroupVersionResource{
	Group:    "snapshot.storage.k8s.io",
	Version:  "v1",
	Resource: "volumesnapshots",
}

type BackupConfig struct {
	Namespace            string
	NfsPvcName           string
	DefaultSnapshotClass string
	ResticSecretName     string
	ResticSecretKey      string
	ResticImage          string
	ClusterName          string
	DefaultKeepDaily     int
	DefaultKeepWeekly    int
	MaxConcurrentJobs    int
	LogLevel             string
	DryRun               bool
	CurrentJobName       string
}

type BackupState string

const (
	StateSkipped      BackupState = "Skipped"
	StateNoResources  BackupState = "NoResources"
	StateSnapshotOnly BackupState = "SnapshotOnly"
	StateCloneOnly    BackupState = "CloneOnly"
	StateJobActive    BackupState = "JobActive"
	StateJobCompleted BackupState = "JobCompleted"
)

type PipelineState struct {
	State        BackupState
	SnapshotName string
	ClonePvcName string
	JobName      string
	JobSucceeded bool
}

type PVCSettings struct {
	SnapshotClass string
	KeepDaily     int
	KeepWeekly    int
}

type Orchestrator struct {
	k8sClient      kubernetes.Interface
	dynamicClient  dynamic.Interface
	config         BackupConfig
	logger         *slog.Logger
	resticPassword string
}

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

func (o *Orchestrator) detectPipelineState(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (*PipelineState, error) {
	if o.config.CurrentJobName != "" && pvc.Annotations != nil && pvc.Annotations[lastBackupRunAnnotation] == o.config.CurrentJobName {
		return &PipelineState{State: StateSkipped}, nil
	}

	selector := sourcePVCLabel + "=" + pvc.Name

	jobs, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("list Jobs: %w", err)
	}
	if len(jobs.Items) > 0 {
		sort.Slice(jobs.Items, func(i, j int) bool {
			return jobs.Items[i].CreationTimestamp.Time.After(jobs.Items[j].CreationTimestamp.Time)
		})
		job := jobs.Items[0]
		completed, succeeded := jobCompletion(job.Status)
		state := StateJobActive
		if completed {
			state = StateJobCompleted
		}
		return &PipelineState{
			State:        state,
			SnapshotName: job.Labels[snapshotNameLabel],
			ClonePvcName: job.Labels[clonePVCNameLabel],
			JobName:      job.Name,
			JobSucceeded: succeeded,
		}, nil
	}

	clones, err := o.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector + "," + stageLabel + "=clone"})
	if err != nil {
		return nil, fmt.Errorf("list clone PVCs: %w", err)
	}
	if len(clones.Items) > 0 {
		sort.Slice(clones.Items, func(i, j int) bool {
			return clones.Items[i].CreationTimestamp.Time.After(clones.Items[j].CreationTimestamp.Time)
		})
		clone := clones.Items[0]
		return &PipelineState{
			State:        StateCloneOnly,
			SnapshotName: clone.Labels[snapshotNameLabel],
			ClonePvcName: clone.Name,
		}, nil
	}

	snapshots, err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(pvc.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector + "," + stageLabel + "=snapshot"})
	if err != nil {
		return nil, fmt.Errorf("list VolumeSnapshots: %w", err)
	}
	if len(snapshots.Items) > 0 {
		sort.Slice(snapshots.Items, func(i, j int) bool {
			return snapshots.Items[i].GetCreationTimestamp().Time.After(snapshots.Items[j].GetCreationTimestamp().Time)
		})
		snap := snapshots.Items[0]
		return &PipelineState{
			State:        StateSnapshotOnly,
			SnapshotName: snap.GetName(),
		}, nil
	}

	return &PipelineState{State: StateNoResources}, nil
}

func (o *Orchestrator) createSnapshot(ctx context.Context, pvc *corev1.PersistentVolumeClaim, settings PVCSettings, snapshotName string) error {
	o.logger.Info("creating VolumeSnapshot", "namespace", pvc.Namespace, "pvc", pvc.Name, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	snapshot := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "snapshot.storage.k8s.io/v1",
			"kind":       "VolumeSnapshot",
			"metadata": map[string]any{
				"name":        snapshotName,
				"namespace":   pvc.Namespace,
				"labels":      o.labelsFor(pvc.Name, "snapshot", snapshotName, ""),
				"annotations": map[string]any{timestampAnnotation: strconv.FormatInt(time.Now().Unix(), 10)},
			},
			"spec": map[string]any{
				"source": map[string]any{
					"persistentVolumeClaimName": pvc.Name,
				},
				"volumeSnapshotClassName": settings.SnapshotClass,
			},
		},
	}

	_, err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(pvc.Namespace).Create(ctx, snapshot, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("create VolumeSnapshot %s: %w", snapshotName, err)
	}
	return nil
}

func (o *Orchestrator) waitForSnapshotReady(ctx context.Context, namespace, snapshotName string) error {
	o.logger.Info("waiting for VolumeSnapshot to become ready", "namespace", namespace, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	return pollWithContext(ctx, 5*time.Second, func() (bool, error) {
		snapshot, err := o.dynamicClient.Resource(volumeSnapshotGVR).Namespace(namespace).Get(ctx, snapshotName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}

		ready, found, err := unstructured.NestedBool(snapshot.Object, "status", "readyToUse")
		if err != nil {
			return false, err
		}
		if found && ready {
			return true, nil
		}

		if errMessage, found, _ := unstructured.NestedString(snapshot.Object, "status", "error", "message"); found && errMessage != "" {
			return false, fmt.Errorf("snapshot reported error: %s", errMessage)
		}

		return false, nil
	})
}

func (o *Orchestrator) createClonePVC(ctx context.Context, sourcePVC *corev1.PersistentVolumeClaim, snapshotName, cloneName string) error {
	o.logger.Info("creating clone PVC from snapshot", "namespace", sourcePVC.Namespace, "pvc", sourcePVC.Name, "clone", cloneName, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	storageClass := sourcePVC.Spec.StorageClassName
	mode := corev1.PersistentVolumeFilesystem
	if sourcePVC.Spec.VolumeMode != nil {
		mode = *sourcePVC.Spec.VolumeMode
	}

	clonePVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        cloneName,
			Namespace:   sourcePVC.Namespace,
			Labels:      o.labelsFor(sourcePVC.Name, "clone", snapshotName, cloneName),
			Annotations: map[string]string{timestampAnnotation: strconv.FormatInt(time.Now().Unix(), 10)},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: sourcePVC.Spec.AccessModes,
			Resources:   sourcePVC.Spec.Resources,
			VolumeMode:  &mode,
			DataSource: &corev1.TypedLocalObjectReference{
				APIGroup: stringPtr("snapshot.storage.k8s.io"),
				Kind:     "VolumeSnapshot",
				Name:     snapshotName,
			},
		},
	}
	if storageClass != nil {
		clonePVC.Spec.StorageClassName = storageClass
	}

	_, err := o.k8sClient.CoreV1().PersistentVolumeClaims(sourcePVC.Namespace).Create(ctx, clonePVC, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("create clone PVC %s: %w", cloneName, err)
	}
	return nil
}

func (o *Orchestrator) waitForPVCBound(ctx context.Context, namespace, pvcName string) error {
	o.logger.Info("waiting for clone PVC to bind", "namespace", namespace, "clonePVC", pvcName)
	if o.config.DryRun {
		return nil
	}

	return pollWithContext(ctx, 5*time.Second, func() (bool, error) {
		pvc, err := o.k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		return pvc.Status.Phase == corev1.ClaimBound, nil
	})
}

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
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: cloneName, ReadOnly: true},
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

func (o *Orchestrator) stampSourcePVCSucceeded(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	if o.config.DryRun || o.config.CurrentJobName == "" {
		return nil
	}

	payload := map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{
				lastBackupRunAnnotation:    o.config.CurrentJobName,
				lastBackupAtAnnotation:     time.Now().Format(time.RFC3339),
				lastBackupStatusAnnotation: "Succeeded",
			},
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

func (o *Orchestrator) settingsFromPVC(pvc *corev1.PersistentVolumeClaim) (PVCSettings, error) {
	settings := PVCSettings{
		SnapshotClass: o.config.DefaultSnapshotClass,
		KeepDaily:     o.config.DefaultKeepDaily,
		KeepWeekly:    o.config.DefaultKeepWeekly,
	}

	if pvc.Annotations == nil {
		return settings, nil
	}
	if value := strings.TrimSpace(pvc.Annotations[snapshotClassAnnotation]); value != "" {
		settings.SnapshotClass = value
	}
	if value := strings.TrimSpace(pvc.Annotations[keepDailyAnnotation]); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return settings, fmt.Errorf("invalid %s: %q", keepDailyAnnotation, value)
		}
		settings.KeepDaily = parsed
	}
	if value := strings.TrimSpace(pvc.Annotations[keepWeeklyAnnotation]); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return settings, fmt.Errorf("invalid %s: %q", keepWeeklyAnnotation, value)
		}
		settings.KeepWeekly = parsed
	}
	return settings, nil
}

func (o *Orchestrator) loadResticPassword(ctx context.Context) (string, error) {
	if strings.TrimSpace(o.config.ResticSecretName) == "" {
		return "", fmt.Errorf("restic secret name must be provided")
	}
	if strings.TrimSpace(o.config.ResticSecretKey) == "" {
		return "", fmt.Errorf("restic secret key must be provided")
	}

	secret, err := o.k8sClient.CoreV1().Secrets(o.config.Namespace).Get(ctx, o.config.ResticSecretName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("required restic secret %s/%s not found: %w", o.config.Namespace, o.config.ResticSecretName, err)
	}
	value, ok := secret.Data[o.config.ResticSecretKey]
	if !ok {
		return "", fmt.Errorf("required restic secret %s/%s is missing key %q", o.config.Namespace, o.config.ResticSecretName, o.config.ResticSecretKey)
	}
	if len(value) == 0 {
		return "", fmt.Errorf("required restic secret %s/%s key %q is empty", o.config.Namespace, o.config.ResticSecretName, o.config.ResticSecretKey)
	}
	return string(value), nil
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

func (o *Orchestrator) labelsFor(sourcePVC, stage, snapshotName, cloneName string) map[string]string {
	labels := map[string]string{
		sourcePVCLabel:      sourcePVC,
		stageLabel:          stage,
		orchestratedByLabel: o.orchestratedByValue(),
	}
	if snapshotName != "" {
		labels[snapshotNameLabel] = snapshotName
	}
	if cloneName != "" {
		labels[clonePVCNameLabel] = cloneName
	}
	return labels
}

func (o *Orchestrator) orchestratedByValue() string {
	if o.config.CurrentJobName != "" {
		return o.config.CurrentJobName
	}
	return "backup-orchestrator"
}

func (o *Orchestrator) resourceName(prefix, pvcName string) string {
	name := fmt.Sprintf("%s-%s-%d", prefix, pvcName, time.Now().Unix())
	if len(name) <= 63 {
		return name
	}
	trimmedPVC := pvcName
	excess := len(name) - 63
	if excess < len(trimmedPVC) {
		trimmedPVC = trimmedPVC[:len(trimmedPVC)-excess]
	} else {
		trimmedPVC = trimmedPVC[:1]
	}
	return fmt.Sprintf("%s-%s-%d", prefix, strings.Trim(trimmedPVC, "-"), time.Now().Unix())
}

func jobCompletion(status batchv1.JobStatus) (bool, bool) {
	for _, cond := range status.Conditions {
		switch {
		case cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue:
			return true, true
		case cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue:
			return true, false
		}
	}
	if status.Succeeded > 0 {
		return true, true
	}
	if status.Failed > 0 {
		return true, false
	}
	return false, false
}

func pollWithContext(ctx context.Context, interval time.Duration, fn func() (bool, error)) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		done, err := fn()
		if err != nil {
			return err
		}
		if done {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func pollValueWithContext[T any](ctx context.Context, interval time.Duration, fn func() (T, bool, error)) (T, error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var zero T
	for {
		value, done, err := fn()
		if err != nil {
			return zero, err
		}
		if done {
			return value, nil
		}

		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-ticker.C:
		}
	}
}

func stringPtr(v string) *string {
	return &v
}
