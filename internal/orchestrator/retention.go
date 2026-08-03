package orchestrator

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
)

func (o *Orchestrator) runExplicitRetentionMaintenance(ctx context.Context) error {
	namespace, name, err := config.ParseRetentionMaintenanceTarget(o.config.RunRetentionMaintenance)
	if err != nil {
		return err
	}
	pvc, err := o.kubeClient.GetPVC(ctx, namespace, name)
	if err != nil {
		return fmt.Errorf("get explicit retention target PVC %s/%s: %w", namespace, name, err)
	}
	state, err := o.detectPipelineState(ctx, pvc)
	if err != nil {
		return err
	}
	if state.Phase() == pipeline.PhaseNeedsAttention {
		return fmt.Errorf("explicit retention target needs attention: %s", strings.Join(state.Reasons(), "; "))
	}
	if state.Identity().PipelineID != "" {
		if state.RepositoryStage() != pipeline.StageRetention {
			return fmt.Errorf("PVC %s/%s has non-retention pipeline %s in phase %s", namespace, name, state.Identity().PipelineID, state.Phase())
		}
		if err := o.reconcileRetentionJob(ctx, pvc, state); err != nil {
			return err
		}
		return nil
	}
	if err := o.ensureExplicitRetentionPrerequisites(ctx, namespace); err != nil {
		return err
	}
	settings, err := o.settingsFromPVC(pvc)
	if err != nil {
		return err
	}
	inspectState, err := o.newPipelineState(pvc.Name, pipeline.OperationRetentionMaintenance)
	if err != nil {
		return err
	}
	inspectIdentity := inspectState.Identity()
	inspectRequest := o.repositoryRequest(inspectIdentity, namespace, repositorystate.OperationInspect)
	inspectData, err := repositorystate.MarshalRequest(inspectRequest)
	if err != nil {
		return err
	}
	inspectJob := o.resourceName("repository-inspect", inspectIdentity)
	if err := o.runRepositoryStateJob(ctx, pvc, inspectIdentity, inspectRequest, "", inspectJob); err != nil {
		return err
	}
	if o.config.DryRun {
		return nil
	}
	inspectState = inspectState.RepositoryJobCreated(pipeline.StageRepositoryInspect, inspectJob, string(inspectData))
	inspectSucceeded, err := o.observeRunnerCompletion(ctx, namespace, inspectJob)
	if err != nil {
		return err
	}
	inspectState = inspectState.RunnerCompleted(inspectSucceeded)
	inspection, err := o.readRunnerResult(ctx, namespace, inspectJob, "repository-state", pipeline.StageRepositoryInspect)
	if err != nil {
		return err
	}
	if inspection.RepositoryStatus != repositorystate.StatusCommitted || inspection.Outcome != pipeline.OutcomeSucceeded {
		return fmt.Errorf("explicit retention repository inspection needs attention: status=%s detail=%s", inspection.RepositoryStatus, inspection.Detail)
	}
	if err := o.deleteRunnerBounded(ctx, namespace, inspectState, pipeline.StageRepositoryInspect, inspectJob); err != nil {
		return fmt.Errorf("delete completed explicit retention inspection Job: %w", err)
	}
	if inspection.MaintenanceState != "" {
		request, identity, needed, decisionErr := o.automaticRetentionRequest(pvc, inspection, settings)
		if decisionErr != nil {
			return decisionErr
		}
		if needed {
			return o.reconcileRetentionRequest(ctx, pvc, request, identity)
		}
	}
	discoveryState, err := o.newPipelineState(pvc.Name, pipeline.OperationRetentionMaintenance)
	if err != nil {
		return err
	}
	discoveryIdentity := discoveryState.Identity()
	discoveryRequest := o.repositoryRequest(discoveryIdentity, namespace, repositorystate.OperationRetentionDiscover)
	discoveryData, err := repositorystate.MarshalRequest(discoveryRequest)
	if err != nil {
		return err
	}
	discoveryJob := o.resourceName("retention-discover", discoveryIdentity)
	if err := o.runRepositoryStateJob(ctx, pvc, discoveryIdentity, discoveryRequest, "", discoveryJob); err != nil {
		return err
	}
	if o.config.DryRun {
		return nil
	}
	discoveryState = discoveryState.RepositoryJobCreated(pipeline.StageRetention, discoveryJob, string(discoveryData))
	succeeded, err := o.observeRunnerCompletion(ctx, namespace, discoveryJob)
	if err != nil {
		return err
	}
	discoveryState = discoveryState.RunnerCompleted(succeeded)
	result, err := o.readRunnerResult(ctx, namespace, discoveryJob, "repository-state", pipeline.StageRetention)
	if err != nil {
		return err
	}
	if result.RepositoryStatus != repositorystate.StatusCommitted || result.Outcome != pipeline.OutcomeSucceeded {
		return fmt.Errorf("explicit retention discovery needs attention: status=%s detail=%s", result.RepositoryStatus, result.Detail)
	}
	if err := o.deleteRunnerBounded(ctx, namespace, discoveryState, pipeline.StageRetention, discoveryJob); err != nil {
		return fmt.Errorf("delete completed explicit retention discovery Job: %w", err)
	}

	maintenanceID := discoveryIdentity.PipelineID
	attempt := 1
	startedAt := o.now().UTC().Format(time.RFC3339Nano)
	policy := repository.RetentionPolicy{KeepDaily: settings.KeepDaily, KeepWeekly: settings.KeepWeekly}
	var priorHash *string
	switch result.MaintenanceState {
	case "":
	case repositorystate.MaintenanceIntentOnly:
		maintenanceID, attempt, startedAt = string(result.MaintenanceID), result.MaintenanceAttempt, result.RetentionStartedAt
		if result.RetentionPolicy == nil {
			return fmt.Errorf("actionable retention intent is missing policy")
		}
		policy = *result.RetentionPolicy
		if attempt == 2 {
			hash := result.PriorAttemptResultSHA256
			priorHash = &hash
		}
	case repositorystate.MaintenanceTerminalFailed:
		if result.MaintenanceAttempt != 1 || result.RetentionPolicy == nil {
			return fmt.Errorf("explicit retention discovery returned non-actionable failed ledger")
		}
		maintenanceID, attempt, policy = string(result.MaintenanceID), 2, *result.RetentionPolicy
		hash := result.RetentionResultSHA256
		priorHash = &hash
	default:
		return fmt.Errorf("explicit retention discovery returned unsupported action state %q", result.MaintenanceState)
	}
	request, identity, err := o.newRetentionRequest(pvc, result, maintenanceID, attempt, startedAt, policy, priorHash)
	if err != nil {
		return err
	}
	return o.reconcileRetentionRequest(ctx, pvc, request, identity)
}

func (o *Orchestrator) ensureExplicitRetentionPrerequisites(ctx context.Context, namespace string) error {
	var password string
	if !o.config.DryRun {
		loaded, err := o.loadResticPassword(ctx)
		if err != nil {
			return err
		}
		password = loaded
	}
	if err := o.ensureRunnerCredentialsForNamespaces(ctx, []string{namespace}, password); err != nil {
		return fmt.Errorf("ensure explicit retention credentials: %w", err)
	}
	if err := o.ensureNFSVolumesForNamespaces(ctx, []string{namespace}); err != nil {
		return fmt.Errorf("ensure explicit retention NFS storage: %w", err)
	}
	return nil
}

var retentionProjectionKeys = []string{
	lastRetentionMaintenanceIDAnnotation,
	lastRetentionCommitAnnotation,
	lastRetentionAttemptAnnotation,
	lastRetentionStartedAtAnnotation,
	lastRetentionCompletedAtAnnotation,
	lastRetentionStatusAnnotation,
	lastRetentionIntentSHA256Annotation,
	lastRetentionErrorAnnotation,
}

type retentionProjection struct {
	MaintenanceID string
	CommitID      string
	Attempt       int
	StartedAt     string
	CompletedAt   string
	Status        repository.RetentionResultStatus
	IntentSHA256  string
	Error         string
}

func retentionProjectionFromPVC(pvc *corev1.PersistentVolumeClaim) (*retentionProjection, []string) {
	if pvc == nil || pvc.Annotations == nil {
		return nil, nil
	}
	hasAny := false
	for _, key := range retentionProjectionKeys {
		if _, found := pvc.Annotations[key]; found {
			hasAny = true
			break
		}
	}
	if !hasAny {
		return nil, nil
	}
	projection := &retentionProjection{
		MaintenanceID: strings.TrimSpace(pvc.Annotations[lastRetentionMaintenanceIDAnnotation]),
		CommitID:      strings.TrimSpace(pvc.Annotations[lastRetentionCommitAnnotation]),
		StartedAt:     strings.TrimSpace(pvc.Annotations[lastRetentionStartedAtAnnotation]),
		CompletedAt:   strings.TrimSpace(pvc.Annotations[lastRetentionCompletedAtAnnotation]),
		Status:        repository.RetentionResultStatus(strings.TrimSpace(pvc.Annotations[lastRetentionStatusAnnotation])),
		IntentSHA256:  strings.TrimSpace(pvc.Annotations[lastRetentionIntentSHA256Annotation]),
		Error:         pvc.Annotations[lastRetentionErrorAnnotation],
	}
	var issues []string
	attempt, err := strconv.Atoi(strings.TrimSpace(pvc.Annotations[lastRetentionAttemptAnnotation]))
	if err != nil || repository.ValidateRetentionAttempt(attempt) != nil {
		issues = append(issues, fmt.Sprintf("%s is invalid", lastRetentionAttemptAnnotation))
	} else {
		projection.Attempt = attempt
	}
	if err := repository.MaintenanceID(projection.MaintenanceID).Validate(); err != nil {
		issues = append(issues, fmt.Sprintf("%s is invalid: %v", lastRetentionMaintenanceIDAnnotation, err))
	}
	if err := repository.ValidateCommitID(projection.CommitID); err != nil {
		issues = append(issues, fmt.Sprintf("%s is invalid: %v", lastRetentionCommitAnnotation, err))
	}
	if err := repository.Timestamp(projection.StartedAt).Validate(); err != nil {
		issues = append(issues, fmt.Sprintf("%s is invalid: %v", lastRetentionStartedAtAnnotation, err))
	}
	if err := repository.Timestamp(projection.CompletedAt).Validate(); err != nil {
		issues = append(issues, fmt.Sprintf("%s is invalid: %v", lastRetentionCompletedAtAnnotation, err))
	}
	if !isLowerHex64(projection.IntentSHA256) {
		issues = append(issues, fmt.Sprintf("%s is invalid", lastRetentionIntentSHA256Annotation))
	}
	switch projection.Status {
	case repository.RetentionSucceeded:
		if _, found := pvc.Annotations[lastRetentionErrorAnnotation]; found {
			issues = append(issues, "succeeded retention projection contains an error")
		}
	case repository.RetentionFailed:
		if strings.TrimSpace(projection.Error) == "" {
			issues = append(issues, "failed retention projection is missing its error")
		}
	default:
		issues = append(issues, fmt.Sprintf("%s is invalid", lastRetentionStatusAnnotation))
	}
	return projection, issues
}

func isLowerHex64(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, character := range value {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func projectionMatchesResult(projection *retentionProjection, result restic.RunnerResult) bool {
	if projection == nil {
		return false
	}
	return projection.MaintenanceID == string(result.MaintenanceID) && projection.CommitID == result.CommitID &&
		projection.Attempt == result.MaintenanceAttempt && projection.StartedAt == result.RetentionStartedAt &&
		projection.CompletedAt == result.RetentionCompletedAt && projection.Status == result.RetentionStatus &&
		projection.IntentSHA256 == result.IntentSHA256 && projection.Error == result.RetentionError
}

func (o *Orchestrator) persistRetentionResult(ctx context.Context, pvc *corev1.PersistentVolumeClaim, result restic.RunnerResult) (*corev1.PersistentVolumeClaim, error) {
	if o.config.DryRun {
		return pvc, nil
	}
	if result.RepositoryStatus != repositorystate.StatusRetentionSucceeded && result.RepositoryStatus != repositorystate.StatusRetentionFailed {
		return nil, fmt.Errorf("refuse to project non-terminal retention status %q", result.RepositoryStatus)
	}
	if result.RetentionPolicy == nil {
		return nil, fmt.Errorf("terminal retention result is missing its resolved policy")
	}
	if err := repository.Timestamp(result.RetentionStartedAt).Validate(); err != nil {
		return nil, fmt.Errorf("terminal retention result has invalid start time: %w", err)
	}
	current, err := o.kubeClient.GetPVC(ctx, pvc.Namespace, pvc.Name)
	if err != nil {
		return nil, err
	}
	existing, issues := retentionProjectionFromPVC(current)
	if len(issues) != 0 {
		return nil, fmt.Errorf("retention projection needs attention: %s", strings.Join(issues, "; "))
	}
	if projectionMatchesResult(existing, result) {
		return current, nil
	}
	if existing != nil {
		sameAction := existing.MaintenanceID == string(result.MaintenanceID)
		if sameAction {
			if existing.CommitID != result.CommitID || existing.Status != repository.RetentionFailed || existing.Attempt != 1 || result.MaintenanceAttempt != 2 {
				return nil, fmt.Errorf("retention projection for action %s contradicts terminal result ordering", result.MaintenanceID)
			}
		} else if result.MaintenanceAttempt != 1 {
			return nil, fmt.Errorf("new retention action %s cannot replace prior projection at attempt %d", result.MaintenanceID, result.MaintenanceAttempt)
		}
	}
	set := map[string]string{
		lastRetentionMaintenanceIDAnnotation: string(result.MaintenanceID),
		lastRetentionCommitAnnotation:        result.CommitID,
		lastRetentionAttemptAnnotation:       strconv.Itoa(result.MaintenanceAttempt),
		lastRetentionStartedAtAnnotation:     result.RetentionStartedAt,
		lastRetentionCompletedAtAnnotation:   result.RetentionCompletedAt,
		lastRetentionStatusAnnotation:        string(result.RetentionStatus),
		lastRetentionIntentSHA256Annotation:  result.IntentSHA256,
	}
	remove := []string(nil)
	if result.RetentionStatus == repository.RetentionFailed {
		set[lastRetentionErrorAnnotation] = result.RetentionError
	} else {
		remove = append(remove, lastRetentionErrorAnnotation)
	}
	expected := make(map[string]*string, len(retentionProjectionKeys))
	for _, key := range retentionProjectionKeys {
		if value, found := current.Annotations[key]; found {
			copy := value
			expected[key] = &copy
		} else {
			expected[key] = nil
		}
	}
	updated, err := o.kubeClient.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, expected, set, remove...)
	if err != nil {
		return nil, err
	}
	readback, readbackIssues := retentionProjectionFromPVC(updated)
	if len(readbackIssues) != 0 || !projectionMatchesResult(readback, result) {
		return nil, fmt.Errorf("retention projection readback contradicts terminal result")
	}
	return updated, nil
}

func (o *Orchestrator) newRetentionRequest(pvc *corev1.PersistentVolumeClaim, inspect restic.RunnerResult, maintenanceID string, attempt int, startedAt string, policy repository.RetentionPolicy, priorHash *string) (repositorystate.Request, pipeline.Identity, error) {
	identity := pipeline.Identity{PipelineID: maintenanceID, SourcePVC: pvc.Name, Operation: pipeline.OperationBackup}
	if o.config.RunRetentionMaintenance != "" {
		identity.Operation = pipeline.OperationRetentionMaintenance
	}
	state, err := pipeline.Ready(identity)
	if err != nil {
		return repositorystate.Request{}, pipeline.Identity{}, err
	}
	_ = state
	input := repositorystate.RetentionInput{
		MaintenanceID: repository.MaintenanceID(maintenanceID), Attempt: attempt,
		StartedAt: repository.Timestamp(startedAt), RepositoryID: inspect.RepositoryID,
		HEADGeneration: inspect.HEADGeneration, CommitID: inspect.CommitID, CommitSHA256: inspect.CommitSHA256,
		SnapshotID: inspect.SnapshotID, Policy: policy, PriorAttemptResultSHA256: priorHash,
	}
	request := o.repositoryRequest(identity, pvc.Namespace, repositorystate.OperationRetention)
	request.Retention = &input
	if err := request.Validate(); err != nil {
		return repositorystate.Request{}, pipeline.Identity{}, err
	}
	return request, identity, nil
}

func (o *Orchestrator) reconcileRetentionRequest(ctx context.Context, pvc *corev1.PersistentVolumeClaim, request repositorystate.Request, identity pipeline.Identity) error {
	state, err := pipeline.Ready(identity)
	if err != nil {
		return err
	}
	requestData, err := repositorystate.MarshalRequest(request)
	if err != nil {
		return err
	}
	jobName := o.resourceName("retention", identity)
	if err := o.runRepositoryStateJob(ctx, pvc, identity, request, request.Retention.SnapshotID, jobName); err != nil {
		return err
	}
	if o.config.DryRun {
		return nil
	}
	state = state.RepositoryJobCreated(pipeline.StageRetention, jobName, string(requestData))
	succeeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, jobName)
	if err != nil {
		return err
	}
	state = state.RunnerCompleted(succeeded)
	return o.finalizeRetentionJob(ctx, pvc, state)
}

func (o *Orchestrator) reconcileRetentionJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) error {
	if state.ActiveRunner() {
		succeeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, state.Artifacts().RepositoryJob)
		if err != nil {
			return err
		}
		state = state.RunnerCompleted(succeeded)
	}
	return o.finalizeRetentionJob(ctx, pvc, state)
}

func (o *Orchestrator) finalizeRetentionJob(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) error {
	jobName := state.Artifacts().RepositoryJob
	result, err := o.readRunnerResult(ctx, pvc.Namespace, jobName, "repository-state", pipeline.StageRetention)
	if err != nil {
		return err
	}
	if result.RepositoryStatus != repositorystate.StatusRetentionSucceeded && result.RepositoryStatus != repositorystate.StatusRetentionFailed {
		return fmt.Errorf("retention Job %s needs attention: status=%s detail=%s", jobName, result.RepositoryStatus, result.Detail)
	}
	updated, err := o.persistRetentionResult(ctx, pvc, result)
	if err != nil {
		return fmt.Errorf("project terminal retention result before cleanup: %w", err)
	}
	if err := o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageRetention, jobName); err != nil {
		return fmt.Errorf("delete projected retention Job %s: %w", jobName, err)
	}
	*pvc = *updated
	if result.RetentionStatus == repository.RetentionFailed {
		return fmt.Errorf("retention action %s attempt %d failed: %s", result.MaintenanceID, result.MaintenanceAttempt, result.RetentionError)
	}
	return nil
}

func (o *Orchestrator) reconcileAutomaticRetention(ctx context.Context, pvc *corev1.PersistentVolumeClaim, inspect restic.RunnerResult, settings PVCSettings) (bool, error) {
	request, identity, needed, err := o.automaticRetentionRequest(pvc, inspect, settings)
	if err != nil || !needed {
		return needed, err
	}
	return true, o.reconcileRetentionRequest(ctx, pvc, request, identity)
}

func (o *Orchestrator) automaticRetentionRequest(pvc *corev1.PersistentVolumeClaim, inspect restic.RunnerResult, settings PVCSettings) (repositorystate.Request, pipeline.Identity, bool, error) {
	if inspect.RepositoryStatus != repositorystate.StatusCommitted {
		return repositorystate.Request{}, pipeline.Identity{}, false, nil
	}
	projection, issues := retentionProjectionFromPVC(pvc)
	if len(issues) != 0 {
		return repositorystate.Request{}, pipeline.Identity{}, false, fmt.Errorf("retention projection needs attention: %s", strings.Join(issues, "; "))
	}
	policy := repository.RetentionPolicy{KeepDaily: settings.KeepDaily, KeepWeekly: settings.KeepWeekly}
	maintenanceID := inspect.CommitID
	attempt := 1
	startedAt := o.now().UTC().Format(time.RFC3339Nano)
	var priorHash *string

	switch inspect.MaintenanceState {
	case "":
		if projection != nil && projection.MaintenanceID == maintenanceID {
			return repositorystate.Request{}, pipeline.Identity{}, false, fmt.Errorf("PVC projects automatic retention %s but its repository ledger is absent", maintenanceID)
		}
	case repositorystate.MaintenanceIntentOnly:
		if projection != nil && projection.MaintenanceID == maintenanceID {
			return repositorystate.Request{}, pipeline.Identity{}, false, fmt.Errorf("PVC terminal projection for %s contradicts its incomplete repository ledger", maintenanceID)
		}
		attempt, startedAt = inspect.MaintenanceAttempt, inspect.RetentionStartedAt
		if inspect.RetentionPolicy == nil {
			return repositorystate.Request{}, pipeline.Identity{}, false, fmt.Errorf("incomplete retention ledger is missing policy")
		}
		policy = *inspect.RetentionPolicy
		if attempt == 2 {
			hash := inspect.PriorAttemptResultSHA256
			priorHash = &hash
		}
	case repositorystate.MaintenanceTerminalSucceeded, repositorystate.MaintenanceTerminalFailed:
		if inspect.RetentionPolicy == nil {
			return repositorystate.Request{}, pipeline.Identity{}, false, fmt.Errorf("terminal retention ledger is missing policy")
		}
		policy = *inspect.RetentionPolicy
		if projection == nil {
			attempt, startedAt = inspect.MaintenanceAttempt, inspect.RetentionStartedAt
			if attempt == 2 {
				hash := inspect.PriorAttemptResultSHA256
				priorHash = &hash
			}
			break
		}
		if projection.MaintenanceID != maintenanceID {
			if inspect.MaintenanceState == repositorystate.MaintenanceTerminalSucceeded || inspect.MaintenanceAttempt == 2 {
				return repositorystate.Request{}, pipeline.Identity{}, false, nil
			}
			return repositorystate.Request{}, pipeline.Identity{}, false, fmt.Errorf("failed automatic retention %s attempt 1 is superseded by projection %s", maintenanceID, projection.MaintenanceID)
		}
		if projection.CommitID != inspect.CommitID || projection.Attempt != inspect.MaintenanceAttempt ||
			projection.Status != inspect.RetentionStatus || projection.IntentSHA256 != inspect.IntentSHA256 || projection.CompletedAt != inspect.RetentionCompletedAt ||
			projection.StartedAt != inspect.RetentionStartedAt || projection.Error != inspect.RetentionError {
			return repositorystate.Request{}, pipeline.Identity{}, false, fmt.Errorf("PVC projection for automatic retention %s contradicts its terminal repository ledger", maintenanceID)
		}
		if inspect.MaintenanceState == repositorystate.MaintenanceTerminalSucceeded || inspect.MaintenanceAttempt == 2 {
			return repositorystate.Request{}, pipeline.Identity{}, false, nil
		}
		attempt = 2
		hash := inspect.RetentionResultSHA256
		priorHash = &hash
	default:
		return repositorystate.Request{}, pipeline.Identity{}, false, fmt.Errorf("unsupported automatic retention ledger state %q", inspect.MaintenanceState)
	}
	request, identity, err := o.newRetentionRequest(pvc, inspect, maintenanceID, attempt, startedAt, policy, priorHash)
	if err != nil {
		return repositorystate.Request{}, pipeline.Identity{}, false, err
	}
	return request, identity, true, nil
}
