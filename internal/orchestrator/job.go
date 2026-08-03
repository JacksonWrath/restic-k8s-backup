package orchestrator

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
)

func (o *Orchestrator) runResticJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotName, cloneName, jobName string) error {
	o.logger.Info("creating restic backup Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageBackup, kube.Relationships{SnapshotName: snapshotName, ClonePVCName: cloneName, RepositoryScope: o.config.RepositoryScope})
	job, err := restic.BuildBackupJob(restic.BackupJob{
		RunnerJob:    restic.RunnerJob{Name: jobName, Namespace: pvc.Namespace, Image: o.config.ResticImage, Metadata: metadata, TargetPVC: pvc.Name, RepositoryScope: repository.Scope(o.config.RepositoryScope), RepositoryLayout: repository.LayoutV2},
		ClonePVCName: cloneName, ResticHost: o.config.ClusterName,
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

	metadata := o.metadataFor(identity, pipeline.StageBootstrapProbe, kube.Relationships{RestorePVCName: pvc.Name, RepositoryScope: o.config.RepositoryScope})
	job, err := restic.BuildBootstrapProbeJob(restic.BootstrapProbeJob{
		RunnerJob: restic.RunnerJob{
			Name: jobName, Namespace: pvc.Namespace, Image: o.config.ResticImage,
			Metadata: metadata, TargetPVC: pvc.Name,
			RepositoryScope: repository.Scope(o.config.RepositoryScope), RepositoryLayout: repository.LayoutV2,
		},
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
		RepositoryScope:  o.config.RepositoryScope,
	})
	job, err := restic.BuildVerificationJob(restic.VerificationJob{
		RunnerJob:    restic.RunnerJob{Name: jobName, Namespace: pvc.Namespace, Image: o.config.ResticImage, Metadata: metadata, TargetPVC: pvc.Name, RepositoryScope: repository.Scope(o.config.RepositoryScope), RepositoryLayout: repository.LayoutV2},
		ClonePVCName: cloneName, VerificationPVCName: restorePVCName, ResticSnapshotID: resticSnapshotID,
		MutateSnapshot: o.config.TestHooks.MutateVerificationSnapshot,
	})
	if err != nil {
		return fmt.Errorf("build verification Job %s: %w", jobName, err)
	}

	if err := o.kubeClient.CreateOrValidateJob(ctx, job); err != nil {
		return fmt.Errorf("create verification Job %s: %w", jobName, err)
	}
	return nil
}

func (o *Orchestrator) runRepositoryStateJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, request repositorystate.Request, snapshotID, jobName string) error {
	stage := request.Operation.Stage()
	o.logger.Info("creating repository-state Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName, "stage", stage)
	if o.config.DryRun {
		return nil
	}
	metadata := o.metadataFor(identity, stage, kube.Relationships{
		ResticSnapshotID: snapshotID, RepositoryScope: o.config.RepositoryScope,
	})
	job, err := restic.BuildRepositoryStateJob(restic.RepositoryStateJob{
		RunnerJob: restic.RunnerJob{
			Name: jobName, Namespace: pvc.Namespace, Image: o.config.ResticImage,
			Metadata: metadata, TargetPVC: pvc.Name,
		},
		Request: request,
	})
	if err != nil {
		return fmt.Errorf("build repository-state Job %s: %w", jobName, err)
	}
	if err := o.kubeClient.CreateOrValidateJob(ctx, job); err != nil {
		return fmt.Errorf("create repository-state Job %s: %w", jobName, err)
	}
	return nil
}

func (o *Orchestrator) repositoryRequest(identity pipeline.Identity, namespace string, operation repositorystate.Operation) repositorystate.Request {
	return repositorystate.Request{
		Version: repositorystate.RequestVersion, Operation: operation,
		RepositoryScope: repository.Scope(o.config.RepositoryScope), Namespace: namespace,
		PVC: identity.SourcePVC, Layout: repository.LayoutV2, PipelineID: identity.PipelineID,
	}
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

func (o *Orchestrator) describeJobFailure(ctx context.Context, namespace, jobName string) string {
	failure, err := o.kubeClient.InspectJobFailure(ctx, namespace, jobName)
	if err != nil {
		return fmt.Sprintf("unable to inspect Job failure: %v", err)
	}
	return failure.String()
}

func (o *Orchestrator) runRestoreJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, durable repositorystate.RestoreRequest, jobName string) error {
	if err := repository.ValidateFullResticID("resolved restore snapshot ID", durable.SnapshotID); err != nil {
		return err
	}
	if o.config.DryRun {
		o.logger.Info("would create restic restore Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName, "snapshotID", durable.SnapshotID)
		return nil
	}
	current, err := o.kubeClient.GetPVC(ctx, pvc.Namespace, pvc.Name)
	if err != nil {
		return fmt.Errorf("read restore target PVC before Job creation: %w", err)
	}
	if err := o.validatePendingRestoreRequest(current, identity, durable); err != nil {
		return err
	}
	if err := o.kubeClient.AssertPVCNotMountedByActivePod(ctx, pvc.Namespace, pvc.Name); err != nil {
		return fmt.Errorf("restore target-use safety check for PVC %s: %w", pvc.Name, err)
	}
	o.logger.Info("creating restic restore Job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName)
	if o.config.DryRun {
		return nil
	}

	canonical, err := repositorystate.MarshalRestoreRequest(durable)
	if err != nil {
		return err
	}
	metadata := o.metadataFor(identity, pipeline.StageRestore, kube.Relationships{SnapshotName: durable.SnapshotID, RepositoryScope: o.config.RepositoryScope})
	job, err := restic.BuildRestoreJob(restic.RestoreJob{
		RunnerJob:        restic.RunnerJob{Name: jobName, Namespace: pvc.Namespace, Image: o.config.ResticImage, Metadata: metadata, TargetPVC: pvc.Name, RepositoryScope: repository.Scope(o.config.RepositoryScope), RepositoryLayout: repository.LayoutV2},
		ResticSnapshotID: durable.SnapshotID,
		Bootstrap:        identity.Operation == pipeline.OperationBootstrapRestore,
		CanonicalRequest: string(canonical),
	})
	if err != nil {
		return fmt.Errorf("build restore Job %s: %w", jobName, err)
	}

	if err := o.kubeClient.CreateOrValidateJob(ctx, job); err != nil {
		return fmt.Errorf("create restore Job %s: %w", jobName, err)
	}
	return nil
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
			requestID := strings.TrimSpace(pvc.Annotations[restoreRequestIDAnnotation])
			if requestID == "" {
				var err error
				state, err = o.newPipelineState(pvc.Name, request.operation)
				if err != nil {
					return fmt.Errorf("create restore pipeline identity for PVC %s: %w", pvc.Name, err)
				}
			} else {
				if err := repository.ValidatePipelineID(requestID); err != nil {
					return fmt.Errorf("invalid %s: %w", restoreRequestIDAnnotation, err)
				}
				var err error
				state, err = pipeline.Ready(pipeline.Identity{PipelineID: requestID, SourcePVC: pvc.Name, Operation: request.operation})
				if err != nil {
					return err
				}
			}
		}
		durable, err := o.resolveRestoreRequest(ctx, pvc, state, request.selector)
		if err != nil {
			var selection *restoreSelectionOutcome
			if errors.As(err, &selection) && selection.noOp {
				return nil
			}
			return err
		}
		if !o.config.DryRun {
			pvc, err = o.kubeClient.GetPVC(ctx, pvc.Namespace, pvc.Name)
			if err != nil {
				return fmt.Errorf("read canonical restore request before Job creation: %w", err)
			}
		}
		restoreJobName := o.resourceName("restore-job", state.Identity())
		if err := o.runRestoreJob(ctx, pvc, state.Identity(), durable, restoreJobName); err != nil {
			return err
		}
		state = state.RestoreJobCreated(durable.SnapshotID, restoreJobName)
		if o.config.DryRun {
			return nil
		}
	}

	if state.Phase() == pipeline.PhaseRestoreJobActive || state.Phase() == pipeline.PhaseRestoreJobCompleted {
		durable, err := repositorystate.ParseRestoreRequest([]byte(pvc.Annotations[restoreRequestAnnotation]))
		if err != nil {
			return fmt.Errorf("parse pending restore request before observing Restore Job: %w", err)
		}
		if err := o.validatePendingRestoreRequest(pvc, state.Identity(), durable); err != nil {
			return err
		}
		canonical, err := repositorystate.MarshalRestoreRequest(durable)
		if err != nil {
			return err
		}
		if state.Artifacts().RestoreRequest != "" && state.Artifacts().RestoreRequest != string(canonical) {
			return fmt.Errorf("Restore Job canonical request disagrees with the pending PVC request")
		}
	}

	if state.Phase() == pipeline.PhaseRestoreJobActive {
		jobSucceeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, state.Artifacts().RestoreJob)
		if err != nil {
			return err
		}
		state = state.RunnerCompleted(jobSucceeded)
	}

	if state.Phase() == pipeline.PhaseRestoreJobCompleted {
		result, resultErr := o.readRunnerResult(ctx, pvc.Namespace, state.Artifacts().RestoreJob, "restic", pipeline.StageRestore)
		if resultErr != nil {
			return resultErr
		}
		if state.Outcome() != pipeline.OutcomeSucceeded {
			failureDetail := o.describeJobFailure(ctx, pvc.Namespace, state.Artifacts().RestoreJob)
			o.logger.Error("restore Job failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.Artifacts().RestoreJob, "detail", failureDetail)

			if err := o.persistRestoreFailure(ctx, pvc, state, result, failureDetail); err != nil {
				return fmt.Errorf("persist restore failure: %w", err)
			}
			return fmt.Errorf("restore job %s failed for PVC %s: %s; preserving possibly partial restore evidence", state.Artifacts().RestoreJob, pvc.Name, failureDetail)
		}
		durable, err := repositorystate.ParseRestoreRequest([]byte(pvc.Annotations[restoreRequestAnnotation]))
		if err != nil {
			return fmt.Errorf("parse pending restore request before validation: %w", err)
		}
		if result.SnapshotID != durable.SnapshotID {
			return fmt.Errorf("restore Job returned snapshot %q, expected durable request snapshot %q", result.SnapshotID, durable.SnapshotID)
		}
		validationResult, err := o.validateRestoreRequest(ctx, pvc, state, durable)
		if err != nil {
			if validationResult.RepositoryStatus != "" {
				if persistErr := o.persistRestoreFailure(ctx, pvc, state, validationResult, err.Error()); persistErr != nil {
					return errors.Join(err, fmt.Errorf("persist restore validation failure: %w", persistErr))
				}
			}
			return err
		}
		if err := o.persistValidatedRestoreAttempt(ctx, pvc, state, durable); err != nil {
			return fmt.Errorf("failed to stamp restore success annotations: %w", err)
		}
		validationJobName := o.resourceName("repository-restore-validate", state.Identity())
		if err := o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageRepositoryRestoreValidate, validationJobName); err != nil {
			return fmt.Errorf("clean up restore validation Job %s: %w", validationJobName, err)
		}

		o.logger.Info("restore Job completed successfully, cleaning up job", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.Artifacts().RestoreJob)
		if err := o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageRestore, state.Artifacts().RestoreJob); err != nil {
			return fmt.Errorf("clean up completed restore Job %s: %w", state.Artifacts().RestoreJob, err)
		}
	}

	return nil
}

func (o *Orchestrator) readRunnerResult(ctx context.Context, namespace, jobName, containerName string, stage pipeline.Stage) (restic.RunnerResult, error) {
	if o.config.DryRun {
		if stage == pipeline.StageBootstrapProbe {
			return restic.RunnerResult{Version: restic.ProtocolVersion, Stage: stage, Outcome: pipeline.OutcomeSucceeded, ExitCode: restic.ExitCodeSuccess, ProbeStatus: restic.BootstrapProbeEligible}, nil
		}
		return restic.RunnerResult{Version: restic.ProtocolVersion, Stage: stage, Outcome: pipeline.OutcomeSucceeded, ExitCode: restic.ExitCodeSuccess, SnapshotID: strings.Repeat("0", 64), CompletedAt: o.now().UTC().Format(time.RFC3339Nano)}, nil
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

func (o *Orchestrator) deleteRunnerBounded(ctx context.Context, namespace string, state pipeline.State, stage pipeline.Stage, jobName string) error {
	cleanupCtx, cancel := boundedCleanupContext(ctx)
	defer cancel()
	return o.kubeClient.DeleteRunner(cleanupCtx, namespace, jobName, kube.PipelineOwnership(state.Identity(), stage))
}
