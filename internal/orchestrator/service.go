package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
)

func (o *Orchestrator) Run(ctx context.Context) error {
	if o.config.CleanupManagedResources {
		return o.cleanupAllManagedResources(ctx)
	}
	if o.config.RunRetentionMaintenance != "" {
		return o.runExplicitRetentionMaintenance(ctx)
	}

	namespaces, err := o.listTargetNamespaces(ctx)
	if err != nil {
		return err
	}
	activeRunners, err := o.inventoryActiveRunners(ctx, namespaces)
	if err != nil {
		return err
	}
	pvcs, err := o.listBackupPVCsInNamespaces(ctx, namespaces)
	if err != nil {
		return err
	}

	if len(pvcs.Items) == 0 && len(activeRunners) == 0 {
		o.logger.Info("no PVCs matched backup selector", "scope", o.scanScope())
		return nil
	}

	type runStats struct {
		succeeded int
		failed    int
		skipped   int
	}

	work, reservedActive, inventoryProblems, err := o.preparePipelineWork(ctx, pvcs.Items, activeRunners)
	if err != nil {
		return err
	}
	if err := o.ensureRunnerPrerequisites(ctx, work); err != nil {
		return err
	}
	var runErrs error
	stats := runStats{failed: len(inventoryProblems)}
	for _, problem := range inventoryProblems {
		o.logger.Error("active runner inventory needs attention", "error", problem)
		runErrs = errors.Join(runErrs, problem)
	}
	scheduler := pipelineScheduler{maxActive: o.config.MaxConcurrentJobs, reservedActive: reservedActive, reconcile: o.reconcilePVC}
	for _, result := range scheduler.Run(ctx, work) {
		if result.err != nil {
			o.logger.Error("PVC reconciliation failed", "namespace", result.work.pvc.Namespace, "pvc", result.work.pvc.Name, "error", result.err)
			stats.failed++
			runErrs = errors.Join(runErrs, result.err)
			continue
		}
		if result.work.state.Phase() == pipeline.PhaseSkipped {
			stats.skipped++
		} else {
			stats.succeeded++
		}
	}
	o.logger.Info("backup reconciliation summary", "scope", o.scanScope(), "succeeded", stats.succeeded, "failed", stats.failed, "skipped", stats.skipped, "activeReservations", reservedActive, "total", len(work)+reservedActive)
	if runErrs != nil {
		return runErrs
	}

	return nil
}

func (o *Orchestrator) ensureRunnerPrerequisites(ctx context.Context, work []pipelineWork) error {
	targetNamespaces := runnerPrerequisiteNamespaces(work)
	if len(targetNamespaces) == 0 {
		return nil
	}

	var resticPassword string
	if !o.config.DryRun {
		password, err := o.loadResticPassword(ctx)
		if err != nil {
			return err
		}
		resticPassword = password
	}
	if err := o.ensureRunnerCredentialsForNamespaces(ctx, targetNamespaces, resticPassword); err != nil {
		return fmt.Errorf("ensure runner credentials: %w", err)
	}
	if err := o.ensureNFSVolumesForNamespaces(ctx, targetNamespaces); err != nil {
		return fmt.Errorf("ensure static NFS storage: %w", err)
	}
	return nil
}

func (o *Orchestrator) listBackupPVCsInNamespaces(ctx context.Context, namespaces []string) (*corev1.PersistentVolumeClaimList, error) {
	result := &corev1.PersistentVolumeClaimList{}
	for _, namespace := range namespaces {
		pvcs, err := o.kubeClient.ListPVCs(ctx, namespace, backupEnabledLabel+"=true")
		if err != nil {
			if kube.IsAccessDenied(err) {
				o.logger.Info("skipping namespace without PVC list access", "namespace", namespace, "error", err)
				continue
			}
			return nil, fmt.Errorf("list backup PVCs in namespace %s: %w", namespace, err)
		}
		result.Items = append(result.Items, pvcs.Items...)
	}

	return result, nil
}

func (o *Orchestrator) listTargetNamespaces(ctx context.Context) ([]string, error) {
	if o.config.Namespace != "" {
		return []string{o.config.Namespace}, nil
	}

	namespaces, err := o.kubeClient.ListNamespaces(ctx)
	if err != nil {
		return nil, fmt.Errorf("list namespaces for PVC scan: %w", err)
	}

	return namespaces, nil
}

func (o *Orchestrator) scanScope() string {
	if o.config.Namespace != "" {
		return o.config.Namespace
	}
	return "all-namespaces"
}

func (o *Orchestrator) reconcilePVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) error {
	hasRestoreTrigger := pvc.Annotations != nil && pvc.Annotations[restoreTriggerAnnotation] != ""
	pendingRestore := ""
	if pvc.Annotations != nil {
		pendingRestore = strings.TrimSpace(pvc.Annotations[restoreRequestAnnotation])
	}
	if state.Phase() == pipeline.PhaseNeedsAttention {
		return fmt.Errorf("pipeline for PVC %s needs attention: %s", pvc.Name, strings.Join(state.Reasons(), "; "))
	}
	if state.Phase() == pipeline.PhaseCleanupOnly {
		return o.reconcileFinalizedCleanup(ctx, pvc, state)
	}
	if state.RepositoryStage() == pipeline.StageRetention {
		return o.reconcileRetentionJob(ctx, pvc, state)
	}
	if state.Identity().Operation == pipeline.OperationBackup && state.Identity().PipelineID != "" {
		return o.reconcileBackup(ctx, pvc, state)
	}
	if pipeline.IsRestoreOperation(state.Identity().Operation) && state.RepositoryStage() == pipeline.StageRepositoryRestoreValidate {
		return o.reconcileRestoreValidation(ctx, pvc, state)
	}
	// A reconstructed restore resolver must be observed as an active helper
	// before it can be resumed to publish its durable selection. Treating an
	// active resolver as ready would release its scheduler slot and could start
	// a conflicting pipeline while the exact snapshot proof is unresolved.
	if state.RepositoryStage() != "" && !(pipeline.IsRestoreOperation(state.Identity().Operation) && state.RepositoryStage() == pipeline.StageRepositoryRestoreResolve && !state.ActiveRunner()) {
		return o.reconcileRepositoryHelper(ctx, pvc, state)
	}
	if pipeline.IsRestoreOperation(state.Identity().Operation) {
		selector := state.Artifacts().RestoreSelector
		if state.RepositoryStage() == pipeline.StageRepositoryRestoreResolve {
			request, err := repositorystate.ParseRequest([]byte(state.Artifacts().RepositoryRestoreResolveRequest))
			if err != nil || request.Restore == nil {
				return fmt.Errorf("restore-resolution reconstruction is missing its canonical selector: %w", err)
			}
			selector = request.Restore.RequestedSelector
			state, err = pipeline.Ready(state.Identity())
			if err != nil {
				return err
			}
		}
		return o.reconcileRestore(ctx, pvc, state, restoreRequest{
			operation: state.Identity().Operation,
			selector:  selector,
		})
	}
	if pendingRestore != "" {
		request, err := repositorystate.ParseRestoreRequest([]byte(pendingRestore))
		if err != nil {
			return fmt.Errorf("pending restore request for PVC %s needs attention: %w", pvc.Name, err)
		}
		identity := pipeline.Identity{PipelineID: request.RequestID, SourcePVC: pvc.Name, Operation: request.Operation}
		if pvc.Annotations[lastRestoreStatusAnnotation] == attemptFailed && pvc.Annotations[lastRestoreRequestIDAnnotation] == request.RequestID {
			expected, projectionErr := exactFailedRestoreProjection(pvc, request)
			if projectionErr != nil {
				return fmt.Errorf("failed pending restore request for PVC %s needs attention: %w", pvc.Name, projectionErr)
			}
			freshID := strings.TrimSpace(pvc.Annotations[restoreRequestIDAnnotation])
			if freshID == request.RequestID {
				return fmt.Errorf("failed restore request %s for PVC %s cannot replay automatically; explicit cleanup and a fresh %s are required", request.RequestID, pvc.Name, restoreRequestIDAnnotation)
			}
			if err := repository.ValidatePipelineID(freshID); err != nil {
				return fmt.Errorf("fresh %s is invalid: %w", restoreRequestIDAnnotation, err)
			}
			expected[restoreRequestAnnotation] = ptr(pendingRestore)
			expected[restoreRequestIDAnnotation] = ptr(freshID)
			selector := strings.TrimSpace(pvc.Annotations[restoreTriggerAnnotation])
			if _, _, err := restoreSelector(selector); err != nil {
				if request.Operation == pipeline.OperationBootstrapRestore {
					return fmt.Errorf("a failed bootstrap restore requires an explicit restore trigger plus a fresh request ID: %w", err)
				}
				return fmt.Errorf("fresh restore trigger is invalid: %w", err)
			}
			expected[restoreTriggerAnnotation] = ptr(selector)
			updated, err := o.kubeClient.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, expected, nil, restoreRequestAnnotation)
			if err != nil {
				return fmt.Errorf("replace failed restore request authorization: %w", err)
			}
			pvc = updated
			identity.PipelineID = freshID
			identity.Operation = pipeline.OperationRestore
			restored, err := pipeline.Ready(identity)
			if err != nil {
				return err
			}
			return o.reconcileRestore(ctx, pvc, restored, restoreRequest{operation: identity.Operation, selector: selector})
		}
		if err := o.validatePendingRestoreRequest(pvc, identity, request); err != nil {
			return fmt.Errorf("pending restore request for PVC %s needs attention: %w", pvc.Name, err)
		}
		restored, err := pipeline.Ready(identity)
		if err != nil {
			return err
		}
		return o.reconcileRestore(ctx, pvc, restored, restoreRequest{operation: request.Operation, selector: request.RequestedSelector})
	}
	if pvc.Annotations != nil && strings.TrimSpace(pvc.Annotations[restoreRequestIDAnnotation]) != "" && !hasRestoreTrigger {
		return fmt.Errorf("PVC %s has %s without a restore trigger or pending request", pvc.Name, restoreRequestIDAnnotation)
	}
	if state.Identity().Operation == pipeline.OperationBootstrapProbe {
		return o.reconcileBootstrapProbe(ctx, pvc, state)
	}
	if hasRestoreTrigger {
		return o.reconcileRestore(ctx, pvc, state, restoreRequest{
			operation: pipeline.OperationRestore,
			selector:  pvc.Annotations[restoreTriggerAnnotation],
		})
	}
	if o.config.RestoreOnly {
		return o.reconcileBootstrapProbe(ctx, pvc, state)
	}
	return o.reconcileBackup(ctx, pvc, state)
}

func (o *Orchestrator) reconcileRepositoryHelper(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) error {
	stage := state.RepositoryStage()
	jobName := state.Artifacts().RepositoryJob
	if state.ActiveRunner() {
		jobSucceeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, jobName)
		if err != nil {
			return err
		}
		state = state.RunnerCompleted(jobSucceeded)
	}

	result, err := o.readRunnerResult(ctx, pvc.Namespace, jobName, "repository-state", stage)
	if err != nil {
		return err
	}
	if state.Outcome() != pipeline.OutcomeSucceeded || result.Outcome == pipeline.OutcomeNeedsAttention || result.Outcome == pipeline.OutcomeFailed {
		detail := strings.TrimSpace(result.Detail)
		if detail == "" {
			detail = fmt.Sprintf("repository-state runner returned outcome %q", result.Outcome)
		}
		return fmt.Errorf("repository-state Job %s for PVC %s needs attention: %s", jobName, pvc.Name, detail)
	}

	o.logger.Info(
		"repository-state Job completed; preserving terminal evidence for the next durable lifecycle phase",
		"namespace", pvc.Namespace,
		"pvc", pvc.Name,
		"pipelineID", state.Identity().PipelineID,
		"stage", stage,
		"job", jobName,
		"repositoryStatus", result.RepositoryStatus,
	)
	return nil
}

func (o *Orchestrator) reconcileFinalizedCleanup(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) error {
	status := state.FinalizationStatus()
	if state.PreserveEvidence() {
		o.logger.Warn(
			"preserving durably recorded pipeline evidence until explicit managed cleanup",
			"namespace", pvc.Namespace,
			"pvc", pvc.Name,
			"pipelineID", state.Identity().PipelineID,
		)
		return fmt.Errorf("pipeline %s for PVC %s has durable status %s; evidence is preserved for explicit managed cleanup", state.Identity().PipelineID, pvc.Name, status)
	}

	o.logger.Info(
		"resuming cleanup for durably finalized pipeline",
		"namespace", pvc.Namespace,
		"pvc", pvc.Name,
		"pipelineID", state.Identity().PipelineID,
		"operation", state.Identity().Operation,
		"status", status,
	)
	var err error
	switch {
	case state.Identity().Operation == pipeline.OperationBackup:
		err = o.cleanupCompletedResources(ctx, pvc.Namespace, state, cleanupOptions{})
	case pipeline.IsRestoreOperation(state.Identity().Operation):
		if state.Artifacts().RepositoryRestoreResolveJob != "" {
			err = o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageRepositoryRestoreResolve, state.Artifacts().RepositoryRestoreResolveJob)
		}
		if err == nil && state.Artifacts().RepositoryRestoreValidateJob != "" {
			err = o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageRepositoryRestoreValidate, state.Artifacts().RepositoryRestoreValidateJob)
		}
		if err == nil && state.Artifacts().RestoreJob != "" {
			err = o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageRestore, state.Artifacts().RestoreJob)
		}
	case state.Identity().Operation == pipeline.OperationBootstrapProbe:
		err = o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageBootstrapProbe, state.Artifacts().BootstrapProbeJob)
	default:
		return fmt.Errorf("cleanup-only pipeline %s has unsupported operation %q", state.Identity().PipelineID, state.Identity().Operation)
	}
	if err != nil {
		return fmt.Errorf("resume cleanup for finalized pipeline %s: %w", state.Identity().PipelineID, err)
	}

	switch status {
	case pipeline.FinalizationFailed, pipeline.FinalizationSafetyLockRejected:
		return fmt.Errorf("pipeline %s for PVC %s was durably finalized with status %s; remaining evidence was cleaned", state.Identity().PipelineID, pvc.Name, status)
	default:
		return nil
	}
}

func (o *Orchestrator) reconcileBootstrapProbe(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) error {
	if state.Phase() == pipeline.PhaseReady && state.Identity().PipelineID == "" {
		var err error
		state, err = o.newPipelineState(pvc.Name, pipeline.OperationBootstrapProbe)
		if err != nil {
			return fmt.Errorf("create bootstrap probe pipeline identity for PVC %s: %w", pvc.Name, err)
		}
	}

	if state.Phase() == pipeline.PhaseReady {
		jobName := o.resourceName("bootstrap-probe", state.Identity())
		if err := o.runBootstrapProbeJob(ctx, pvc, state.Identity(), jobName); err != nil {
			return err
		}
		state = state.BootstrapProbeJobCreated(jobName)
	}

	if state.Phase() == pipeline.PhaseBootstrapProbeActive {
		jobSucceeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, state.Artifacts().BootstrapProbeJob)
		if err != nil {
			return err
		}
		state = state.RunnerCompleted(jobSucceeded)
	}

	if state.Phase() != pipeline.PhaseBootstrapProbeCompleted {
		return fmt.Errorf("bootstrap probe for PVC %s is in unsupported phase %q", pvc.Name, state.Phase())
	}

	result, resultErr := o.readRunnerResult(ctx, pvc.Namespace, state.Artifacts().BootstrapProbeJob, "restic-probe", pipeline.StageBootstrapProbe)
	if resultErr != nil {
		return resultErr
	}

	status := attemptFailed
	switch result.ProbeStatus {
	case restic.BootstrapProbeRepositoryMissing:
		status = attemptRepositoryMissing
	case restic.BootstrapProbeEligible:
		status = attemptBootstrapRequired
	case restic.BootstrapProbeSafetyLockRejected:
		status = attemptSafetyLockRejected
	case restic.BootstrapProbeFailed, restic.BootstrapProbeUnknown:
		status = attemptFailed
	default:
		return fmt.Errorf("bootstrap probe Job %s returned unsupported status %q", state.Artifacts().BootstrapProbeJob, result.ProbeStatus)
	}
	failureDetail := ""
	if result.ProbeStatus == restic.BootstrapProbeFailed || result.ProbeStatus == restic.BootstrapProbeUnknown {
		failureDetail = o.describeJobFailure(ctx, pvc.Namespace, state.Artifacts().BootstrapProbeJob)
	}
	if err := o.persistBootstrapProbeAttempt(ctx, pvc, state, status); err != nil {
		return fmt.Errorf("persist bootstrap probe attempt before cleanup: %w", err)
	}
	if err := o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageBootstrapProbe, state.Artifacts().BootstrapProbeJob); err != nil {
		return fmt.Errorf("clean up bootstrap probe Job %s: %w", state.Artifacts().BootstrapProbeJob, err)
	}
	if selector := strings.TrimSpace(pvc.Annotations[restoreTriggerAnnotation]); selector != "" {
		restoreState, err := o.newPipelineState(pvc.Name, pipeline.OperationRestore)
		if err != nil {
			return fmt.Errorf("create explicit restore pipeline identity for PVC %s: %w", pvc.Name, err)
		}
		return o.reconcileRestore(ctx, pvc, restoreState, restoreRequest{operation: pipeline.OperationRestore, selector: selector})
	}

	switch result.ProbeStatus {
	case restic.BootstrapProbeRepositoryMissing:
		o.logger.Info("restore-only bootstrap skipped because the Restic repository is missing", "namespace", pvc.Namespace, "pvc", pvc.Name)
		return nil
	case restic.BootstrapProbeEligible:
		restoreState, err := o.newPipelineState(pvc.Name, pipeline.OperationBootstrapRestore)
		if err != nil {
			return fmt.Errorf("create bootstrap restore pipeline identity for PVC %s: %w", pvc.Name, err)
		}
		return o.reconcileRestore(ctx, pvc, restoreState, restoreRequest{operation: pipeline.OperationBootstrapRestore, selector: "latest"})
	case restic.BootstrapProbeSafetyLockRejected:
		return fmt.Errorf("safety lock: Restic repository exists and target PVC %s/%s is not empty; refusing bootstrap restore", pvc.Namespace, pvc.Name)
	default:
		return fmt.Errorf("bootstrap eligibility probe Job %s failed for PVC %s: %s", state.Artifacts().BootstrapProbeJob, pvc.Name, failureDetail)
	}
}

func (o *Orchestrator) reconcileBackup(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) error {
	if state.Phase() == pipeline.PhaseNeedsAttention {
		return fmt.Errorf("pipeline for PVC %s needs attention: %s", pvc.Name, strings.Join(state.Reasons(), "; "))
	}
	if state.Phase() == pipeline.PhaseSkipped {
		o.logger.Info("skipping PVC already completed in this orchestrator run", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", o.config.CurrentJobName)
		return nil
	}
	if state.Phase() == pipeline.PhaseReady && state.Identity().PipelineID == "" {
		var err error
		state, err = o.newPipelineState(pvc.Name, pipeline.OperationBackup)
		if err != nil {
			return fmt.Errorf("create backup pipeline identity for PVC %s: %w", pvc.Name, err)
		}
	}

	settings, err := o.settingsFromPVC(pvc)
	if err != nil {
		return fmt.Errorf("parse annotations for %s: %w", pvc.Name, err)
	}
	state, repositoryInspection, err := o.reconcileBackupRepository(ctx, pvc, state)
	if err != nil {
		return err
	}
	state = state.RepositoryReadyForData()
	if repositoryInspection.RepositoryStatus == repositorystate.StatusCommitted {
		backupMismatches := validateCommittedHistoryAgreement(pvc, repositoryInspection, o.config.RepositoryScope)
		restoreMismatches := validateSuccessfulRestoreBaseline(pvc, repositoryInspection, o.config.RepositoryScope)
		if len(backupMismatches) != 0 && len(restoreMismatches) != 0 {
			// A recreated PVC has no durable Kubernetes finalization at all. The
			// repository proof may select recovery data, but the target probe still
			// owns the empty/non-empty safety decision before a bootstrap request.
			if durableFinalizationRecord(pvc) == nil {
				if state.Artifacts().RepositoryInspectJob != "" {
					if err := o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageRepositoryInspect, state.Artifacts().RepositoryInspectJob); err != nil {
						return fmt.Errorf("clean repository inspection before bootstrap recovery handoff: %w", err)
					}
				}
				bootstrap, err := o.newPipelineState(pvc.Name, pipeline.OperationBootstrapProbe)
				if err != nil {
					return fmt.Errorf("create bootstrap probe identity for PVC %s: %w", pvc.Name, err)
				}
				return o.reconcileBootstrapProbe(ctx, pvc, bootstrap)
			}
			if err := o.persistBackupAttempt(ctx, pvc, state, repositoryInspection, attemptNeedsAttention, false); err != nil {
				return fmt.Errorf("persist repository/PVC history contradiction: %w", err)
			}
			return fmt.Errorf("NeedsAttention: repository HEAD has neither matching accepted history nor restore baseline for PVC %s/%s: accepted=%s; restore=%s", pvc.Namespace, pvc.Name, strings.Join(backupMismatches, "; "), strings.Join(restoreMismatches, "; "))
		}
		retentionRequest, retentionIdentity, started, retentionErr := o.automaticRetentionRequest(pvc, repositoryInspection, settings)
		if retentionErr != nil {
			return retentionErr
		}
		if started {
			if state.Artifacts().RepositoryInspectJob != "" {
				if err := o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageRepositoryInspect, state.Artifacts().RepositoryInspectJob); err != nil {
					return fmt.Errorf("clean repository inspection before retention handoff: %w", err)
				}
			}
			return o.reconcileRetentionRequest(ctx, pvc, retentionRequest, retentionIdentity)
		}
	}

	if state.Phase() == pipeline.PhaseReady {
		snapshotName := o.resourceName("backup-snap", state.Identity())
		if err := o.createSnapshot(ctx, pvc, settings, state.Identity(), snapshotName); err != nil {
			return err
		}
		state = state.SnapshotCreated(snapshotName)
	}

	if state.Phase() == pipeline.PhaseSnapshotReady {
		if err := o.waitForSnapshotReady(ctx, pvc.Namespace, state.Artifacts().Snapshot); err != nil {
			return err
		}
		cloneName := o.resourceName("backup-clone", state.Identity())
		if err := o.createClonePVC(ctx, pvc, state.Identity(), state.Artifacts().Snapshot, cloneName); err != nil {
			return err
		}
		state = state.CloneCreated(cloneName)
	}

	if state.Phase() == pipeline.PhaseCloneReady {
		if err := o.waitForPVCBound(ctx, pvc.Namespace, state.Artifacts().ClonePVC); err != nil {
			return err
		}
		backupJobName := o.resourceName("backup-job", state.Identity())
		if err := o.runResticJob(ctx, pvc, state.Identity(), state.Artifacts().Snapshot, state.Artifacts().ClonePVC, backupJobName); err != nil {
			return err
		}
		state = state.BackupJobCreated(backupJobName)
	}

	if state.Phase() == pipeline.PhaseBackupJobActive {
		jobSucceeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, state.Artifacts().BackupJob)
		if err != nil {
			return err
		}
		state = state.RunnerCompleted(jobSucceeded)
	}

	if state.Phase() == pipeline.PhaseBackupJobCompleted {
		runnerResult, resultErr := o.readRunnerResult(ctx, pvc.Namespace, state.Artifacts().BackupJob, "restic", pipeline.StageBackup)
		if resultErr != nil {
			return resultErr
		}
		if state.Outcome() != pipeline.OutcomeSucceeded {
			failureDetail := o.describeJobFailure(ctx, pvc.Namespace, state.Artifacts().BackupJob)
			o.logger.Error("backup Job failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", state.Artifacts().BackupJob, "detail", failureDetail)
			if err := o.persistBackupAttempt(ctx, pvc, state, runnerResult, attemptFailed, false); err != nil {
				return fmt.Errorf("persist backup failure before cleanup: %w", err)
			}
			if err := o.cleanupCompletedResources(ctx, pvc.Namespace, state, cleanupOptions{}); err != nil {
				return err
			}
			return fmt.Errorf("backup job %s failed for PVC %s: %s", state.Artifacts().BackupJob, pvc.Name, failureDetail)
		}
		if !o.config.DryRun {
			if err := validateCandidateIdentity(runnerResult, pvc, state.Identity(), o.config.RepositoryScope); err != nil {
				return fmt.Errorf("validate candidate backup result: %w", err)
			}
		}

		verifyDue, err := o.verificationDue(pvc)
		if err != nil {
			return err
		}

		if verifyDue {
			verificationPVCName := o.resourceName("verify-restore", state.Identity())
			if err := o.createVerificationRestorePVC(ctx, pvc, state.Identity(), state.Artifacts().Snapshot, state.Artifacts().ClonePVC, runnerResult.SnapshotID, verificationPVCName); err != nil {
				return err
			}
			state = state.VerificationPVCCreated(verificationPVCName, runnerResult.SnapshotID)
		} else {
			return o.reconcileRepositoryCommit(ctx, pvc, state, repositoryInspection, runnerResult, "")
		}
	}

	if state.Phase() == pipeline.PhaseVerificationVolumeReady || state.Phase() == pipeline.PhaseVerificationJobActive || state.Phase() == pipeline.PhaseVerificationJobCompleted {
		backupResult, resultErr := o.readRunnerResult(ctx, pvc.Namespace, state.Artifacts().BackupJob, "restic", pipeline.StageBackup)
		if resultErr != nil {
			return resultErr
		}
		if backupResult.Outcome != pipeline.OutcomeSucceeded || backupResult.SnapshotID != state.Artifacts().ResticSnapshotID {
			return fmt.Errorf("verification pipeline references Restic snapshot %q, but backup Job %s produced %q", state.Artifacts().ResticSnapshotID, state.Artifacts().BackupJob, backupResult.SnapshotID)
		}
		if !o.config.DryRun {
			if err := validateCandidateIdentity(backupResult, pvc, state.Identity(), o.config.RepositoryScope); err != nil {
				return fmt.Errorf("validate candidate backup result: %w", err)
			}
		}
	}

	if state.Phase() == pipeline.PhaseVerificationVolumeReady {
		if err := o.waitForPVCBound(ctx, pvc.Namespace, state.Artifacts().VerificationPVC); err != nil {
			return err
		}
		verificationJobName := o.resourceName("verify-job", state.Identity())
		if err := o.runRestoreVerificationJob(ctx, pvc, state.Identity(), state.Artifacts().Snapshot, state.Artifacts().ClonePVC, state.Artifacts().ResticSnapshotID, state.Artifacts().VerificationPVC, verificationJobName); err != nil {
			return err
		}
		state = state.VerificationJobCreated(verificationJobName)
	}

	if state.Phase() == pipeline.PhaseVerificationJobActive {
		jobSucceeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, state.Artifacts().VerificationJob)
		if err != nil {
			return err
		}
		state = state.RunnerCompleted(jobSucceeded)
	}

	if state.Phase() == pipeline.PhaseVerificationJobCompleted {
		verificationResult, resultErr := o.readRunnerResult(ctx, pvc.Namespace, state.Artifacts().VerificationJob, "verify-restore", pipeline.StageVerification)
		if resultErr != nil {
			return resultErr
		}
		if state.Outcome() == pipeline.OutcomeSucceeded && verificationResult.SnapshotID != state.Artifacts().ResticSnapshotID {
			return fmt.Errorf("verification Job %s restored Restic snapshot %q, expected %q", state.Artifacts().VerificationJob, verificationResult.SnapshotID, state.Artifacts().ResticSnapshotID)
		}
		if state.Outcome() == pipeline.OutcomeSucceeded {
			if !o.config.DryRun {
				if err := validateCandidateIdentity(verificationResult, pvc, state.Identity(), o.config.RepositoryScope); err != nil {
					return fmt.Errorf("validate verification result identity: %w", err)
				}
			}
			backupResult, err := o.readRunnerResult(ctx, pvc.Namespace, state.Artifacts().BackupJob, "restic", pipeline.StageBackup)
			if err != nil {
				return err
			}
			return o.reconcileRepositoryCommit(ctx, pvc, state, repositoryInspection, backupResult, verificationResult.CompletedAt)
		} else if err := o.persistBackupAttempt(ctx, pvc, state, verificationResult, attemptVerificationFailed, false); err != nil {
			return fmt.Errorf("persist verification failure before cleanup: %w", err)
		}
		failureDetail := ""
		if state.Outcome() != pipeline.OutcomeSucceeded {
			failureDetail = o.describeJobFailure(ctx, pvc.Namespace, state.Artifacts().VerificationJob)
			o.logger.Error(
				"restore verification failed",
				"namespace", pvc.Namespace,
				"pvc", pvc.Name,
				"verificationJob", state.Artifacts().VerificationJob,
				"verificationRestorePVC", state.Artifacts().VerificationPVC,
				"clonePVC", state.Artifacts().ClonePVC,
				"snapshot", state.Artifacts().Snapshot,
				"detail", failureDetail,
			)
		}
		if err := o.cleanupCompletedResources(ctx, pvc.Namespace, state, cleanupOptions{
			PreserveVerificationArtifacts: state.Outcome() != pipeline.OutcomeSucceeded,
		}); err != nil {
			return err
		}
		if state.Outcome() != pipeline.OutcomeSucceeded {
			return fmt.Errorf("restore verification job %s failed for PVC %s: %s", state.Artifacts().VerificationJob, pvc.Name, failureDetail)
		}
	}

	if state.Phase() == pipeline.PhaseRepositoryCommitActive || state.Phase() == pipeline.PhaseRepositoryCommitCompleted {
		candidate, err := o.readRunnerResult(ctx, pvc.Namespace, state.Artifacts().BackupJob, "restic", pipeline.StageBackup)
		if err != nil {
			return err
		}
		request, err := repositorystate.ParseRequest([]byte(state.Artifacts().RepositoryCommitRequest))
		if err != nil {
			return fmt.Errorf("parse repository commit request for resumption: %w", err)
		}
		if request.Commit == nil {
			return fmt.Errorf("repository commit request for resumption is missing commit")
		}
		verificationCompletedAt := ""
		if request.Commit.Verification.Status == repository.VerificationSucceeded && request.Commit.Verification.CompletedAt != nil {
			verificationCompletedAt = string(*request.Commit.Verification.CompletedAt)
		}
		return o.reconcileRepositoryCommit(ctx, pvc, state, repositoryInspection, candidate, verificationCompletedAt)
	}

	return nil
}
