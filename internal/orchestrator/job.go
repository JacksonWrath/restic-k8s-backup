package orchestrator

import (
	"bufio"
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
	})
	environment = append(environment,
		corev1.EnvVar{Name: "RESTIC_HOST", Value: o.config.ClusterName},
		corev1.EnvVar{Name: "KEEP_DAILY", Value: strconv.Itoa(settings.KeepDaily)},
		corev1.EnvVar{Name: "KEEP_WEEKLY", Value: strconv.Itoa(settings.KeepWeekly)},
	)
	if checkEmptySafety {
		environment = append(environment, corev1.EnvVar{Name: "CHECK_EMPTY_SAFETY", Value: "true"})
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
		ResultExpectation: restic.ExpectBackupSnapshotID,
	})
	if err != nil {
		return fmt.Errorf("build backup Job %s: %w", jobName, err)
	}

	if err := o.kubeClient.CreateOrValidateJob(ctx, job); err != nil {
		return fmt.Errorf("create Job %s: %w", jobName, err)
	}
	return nil
}

func (o *Orchestrator) runBootstrapProbeJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, jobName string) error {
	o.logger.Info("creating restore-only bootstrap eligibility probe Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageBootstrapProbe, kube.Relationships{RestorePVCName: pvc.Name})
	environment := restic.CommonEnvironment(restic.EnvironmentSpec{
		TargetNamespace: pvc.Namespace,
		TargetPVC:       pvc.Name,
		Repository:      resticRepositoryPath(pvc),
	})
	job, err := restic.BuildRunnerJob(restic.RunnerSpec{
		Name: jobName, Namespace: pvc.Namespace, Image: o.config.ResticImage,
		ContainerName: "restic-probe", Stage: pipeline.StageBootstrapProbe, Metadata: metadata,
		Script: restic.Script(pipeline.StageBootstrapProbe), Environment: environment,
		VolumeMounts: []corev1.VolumeMount{
			{Name: "target-data", MountPath: "/data", ReadOnly: true},
			restic.NFSVolumeMount(),
		},
		Volumes: []corev1.Volume{
			restic.PVCVolume("target-data", pvc.Name, true),
			restic.NFSVolume("backup-nfs-pvc"),
		},
		ResultExpectation: restic.ExpectBootstrapEligibility,
	})
	if err != nil {
		return fmt.Errorf("build bootstrap probe Job %s: %w", jobName, err)
	}

	if err := o.kubeClient.CreateOrValidateJob(ctx, job); err != nil {
		return fmt.Errorf("create bootstrap probe Job %s: %w", jobName, err)
	}
	return nil
}

func (o *Orchestrator) runRestoreVerificationJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotName, cloneName, resticSnapshotID, restorePVCName, jobName string) error {
	o.logger.Info("creating restore verification Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName, "restorePVC", restorePVCName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageVerification, kube.Relationships{
		SnapshotName:     snapshotName,
		ClonePVCName:     cloneName,
		RestorePVCName:   restorePVCName,
		ResticSnapshotID: resticSnapshotID,
	})
	environment := restic.CommonEnvironment(restic.EnvironmentSpec{
		TargetNamespace: pvc.Namespace,
		TargetPVC:       pvc.Name,
		Repository:      resticRepositoryPath(pvc),
	})
	environment = append(environment, corev1.EnvVar{Name: "RESTIC_SNAPSHOT_ID", Value: resticSnapshotID})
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
		ResultExpectation: restic.ExpectVerificationID,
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

func (o *Orchestrator) waitForJobCompletion(ctx context.Context, namespace, jobName string) (kube.JobObservation, error) {
	o.logger.Info("waiting for restic Job to complete", "namespace", namespace, "job", jobName)
	if o.config.DryRun {
		return kube.JobObservation{State: kube.JobObservationTerminalSucceeded}, nil
	}

	logCtx, cancelLogs := context.WithCancel(ctx)
	defer cancelLogs()

	logDone := make(chan struct{})
	go func() {
		defer close(logDone)
		o.streamJobLogs(logCtx, namespace, jobName)
	}()

	pendingTimeout := podPendingTimeout
	if o.config.TestHooks.RunnerPendingTimeout > 0 {
		pendingTimeout = o.config.TestHooks.RunnerPendingTimeout
	}
	result, err := o.kubeClient.WaitForJobCompletion(ctx, namespace, jobName, 5*time.Second, pendingTimeout, o.now)

	cancelLogs()
	<-logDone

	if err != nil {
		return result, err
	}
	if result.State == kube.JobObservationStillActive {
		o.logger.Error("pod stayed in Pending phase longer than timeout", "namespace", namespace, "job", jobName, "pod", result.PendingPodName, "pendingDuration", result.PendingFor, "timeout", pendingTimeout)
	}
	return result, nil
}

type runnerObservationIncompleteError struct {
	namespace   string
	jobName     string
	observation kube.JobObservation
	cause       error
}

func (e *runnerObservationIncompleteError) Error() string {
	if e.observation.State == kube.JobObservationStillActive {
		return fmt.Sprintf("runner Job %s/%s remains active after observing Pod %s Pending for %s", e.namespace, e.jobName, e.observation.PendingPodName, e.observation.PendingFor)
	}
	if e.cause == nil {
		return fmt.Sprintf("runner Job %s/%s observation ended in non-terminal state %q", e.namespace, e.jobName, e.observation.State)
	}
	return fmt.Sprintf("runner Job %s/%s observation failed: %v", e.namespace, e.jobName, e.cause)
}

func (e *runnerObservationIncompleteError) Unwrap() error {
	return e.cause
}

// observeRunnerCompletion converts only confirmed terminal observations to a
// success value. A still-active or unobservable Job returns a typed error so
// the scheduler can retain its capacity reservation for the rest of the run.
func (o *Orchestrator) observeRunnerCompletion(ctx context.Context, namespace, jobName string) (bool, error) {
	observation, err := o.waitForJobCompletion(ctx, namespace, jobName)
	if err != nil {
		return false, &runnerObservationIncompleteError{namespace: namespace, jobName: jobName, observation: observation, cause: err}
	}
	switch observation.State {
	case kube.JobObservationTerminalSucceeded:
		return true, nil
	case kube.JobObservationTerminalFailed:
		return false, nil
	case kube.JobObservationStillActive, kube.JobObservationFailed:
		return false, &runnerObservationIncompleteError{namespace: namespace, jobName: jobName, observation: observation}
	default:
		return false, &runnerObservationIncompleteError{
			namespace: namespace,
			jobName:   jobName,
			observation: kube.JobObservation{
				State: kube.JobObservationFailed,
			},
			cause: fmt.Errorf("unknown Job observation state %q", observation.State),
		}
	}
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
	failure, err := o.kubeClient.InspectJobFailure(ctx, namespace, jobName)
	if err != nil {
		return fmt.Sprintf("unable to inspect Job failure: %v", err)
	}
	return failure.String()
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

type restoreRequest struct {
	operation pipeline.Operation
	selector  string
}

func (o *Orchestrator) reconcileRestore(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, request restoreRequest) error {
	if state.Phase() == pipeline.PhaseNeedsAttention {
		return fmt.Errorf("pipeline for PVC %s needs attention: %s", pvc.Name, strings.Join(state.Reasons(), "; "))
	}
	if state.Phase() != pipeline.PhaseRestoreJobActive && state.Phase() != pipeline.PhaseRestoreJobCompleted {
		if state.Phase() != pipeline.PhaseReady {
			return fmt.Errorf("restore requested for PVC %s while backup pipeline is in phase %q", pvc.Name, state.Phase())
		}
		if state.Identity().PipelineID == "" {
			var err error
			state, err = o.newPipelineState(pvc.Name, request.operation)
			if err != nil {
				return fmt.Errorf("create restore pipeline identity for PVC %s: %w", pvc.Name, err)
			}
		}
		snapshotID := request.selector
		restoreJobName := o.resourceName("restore-job", state.Identity())
		if err := o.runRestoreJob(ctx, pvc, state.Identity(), snapshotID, restoreJobName); err != nil {
			return err
		}
		nextState, err := state.WithRestoreJob(snapshotID, restoreJobName)
		if err != nil {
			return err
		}
		state = nextState
	}

	if state.Phase() == pipeline.PhaseRestoreJobActive {
		jobSucceeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, state.RestoreJobName())
		if err != nil {
			return err
		}
		state, err = state.CompleteRunner(jobSucceeded)
		if err != nil {
			return err
		}
	}

	if state.Phase() == pipeline.PhaseRestoreJobCompleted {
		result, resultErr := o.readRunnerResult(ctx, pvc.Namespace, state.RestoreJobName(), "restic", pipeline.StageRestore)
		if resultErr != nil {
			return resultErr
		}
		if state.Outcome() != pipeline.OutcomeSucceeded {
			failureDetail := o.describeJobFailure(ctx, pvc.Namespace, state.RestoreJobName())
			o.logger.Error("restore Job failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.RestoreJobName(), "detail", failureDetail)

			if err := o.persistRestoreAttempt(ctx, pvc, state, result, false); err != nil {
				return fmt.Errorf("persist restore failure before cleanup: %w", err)
			}

			if err := o.deleteRestoreJobBounded(ctx, pvc.Namespace, state); err != nil {
				o.logger.Warn("failed to clean up failed restore job", "namespace", pvc.Namespace, "job", state.RestoreJobName(), "error", err)
			}
			return fmt.Errorf("restore job %s failed for PVC %s: %s", state.RestoreJobName(), pvc.Name, failureDetail)
		}

		if err := o.persistRestoreAttempt(ctx, pvc, state, result, true); err != nil {
			return fmt.Errorf("failed to stamp restore success annotations: %w", err)
		}

		o.logger.Info("restore Job completed successfully, cleaning up job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.RestoreJobName())
		if err := o.deleteRestoreJobBounded(ctx, pvc.Namespace, state); err != nil {
			o.logger.Warn("failed to clean up completed restore job", "namespace", pvc.Namespace, "job", state.RestoreJobName(), "error", err)
		}
	}

	return nil
}

func (o *Orchestrator) readRunnerResult(ctx context.Context, namespace, jobName, containerName string, stage pipeline.Stage) (restic.RunnerResult, error) {
	if o.config.DryRun {
		if stage == pipeline.StageBootstrapProbe {
			return restic.RunnerResult{Version: restic.ProtocolVersion, Stage: stage, Outcome: pipeline.OutcomeSucceeded, ExitCode: restic.ExitCodeSuccess, ProbeStatus: restic.BootstrapProbeEligible}, nil
		}
		return restic.RunnerResult{Version: restic.ProtocolVersion, Stage: stage, Outcome: pipeline.OutcomeSucceeded, ExitCode: restic.ExitCodeSuccess, SnapshotID: "dry-run-snapshot"}, nil
	}
	termination, err := o.kubeClient.JobContainerTermination(ctx, namespace, jobName, containerName)
	if err != nil {
		return restic.RunnerResult{}, fmt.Errorf("read runner termination for Job %s: %w", jobName, err)
	}
	if !termination.Found {
		return restic.RunnerResult{}, fmt.Errorf("Job %s has no terminated %s container result", jobName, containerName)
	}
	result, err := restic.ResultFromTermination(stage, restic.ExitCode(termination.ExitCode), termination.Message)
	if err != nil {
		return restic.RunnerResult{}, fmt.Errorf("read structured result for Job %s: %w", jobName, err)
	}
	return result, nil
}

func (o *Orchestrator) deleteBootstrapProbeJobBounded(ctx context.Context, namespace string, state pipeline.State) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	return o.kubeClient.DeleteJobAndPods(cleanupCtx, namespace, state.BootstrapProbeJobName(), kube.PipelineOwnership(state.Identity(), pipeline.StageBootstrapProbe))
}

func (o *Orchestrator) deleteRestoreJobBounded(ctx context.Context, namespace string, state pipeline.State) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	return o.kubeClient.DeleteJob(cleanupCtx, namespace, state.RestoreJobName(), kube.PipelineOwnership(state.Identity(), pipeline.StageRestore))
}
