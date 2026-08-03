package orchestrator

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	corev1 "k8s.io/api/core/v1"
)

func restoreSelector(raw string) (repositorystate.RestoreSelectorKind, string, error) {
	raw = strings.TrimSpace(raw)
	if err := config.ValidateRestoreSelector(raw); err != nil {
		return "", "", err
	}
	if raw == "latest" {
		return repositorystate.RestoreSelectorHEAD, raw, nil
	}
	return repositorystate.RestoreSelectorExplicitSnapshot, raw, nil
}

func annotationExpectation(annotations map[string]string, key string) *string {
	if annotations == nil {
		return nil
	}
	if value, found := annotations[key]; found {
		return &value
	}
	return nil
}

func (o *Orchestrator) validatePendingRestoreRequest(pvc *corev1.PersistentVolumeClaim, identity pipeline.Identity, request repositorystate.RestoreRequest) error {
	if pvc == nil {
		return fmt.Errorf("restore request requires a source PVC")
	}
	if request.RequestID != identity.PipelineID || request.Operation != identity.Operation {
		return fmt.Errorf("pending restore request disagrees with restore pipeline identity")
	}
	wantSource := repository.Source{Scope: repository.Scope(o.config.RepositoryScope), Namespace: pvc.Namespace, PVC: pvc.Name}
	if request.Source() != wantSource {
		return fmt.Errorf("pending restore request source %s/%s in scope %q does not match target PVC %s/%s in scope %q",
			request.Namespace, request.PVC, request.RepositoryScope, pvc.Namespace, pvc.Name, o.config.RepositoryScope)
	}
	if got := strings.TrimSpace(pvc.Annotations[restoreRequestIDAnnotation]); got != request.RequestID {
		return fmt.Errorf("%s is %q, expected pending request ID %q", restoreRequestIDAnnotation, got, request.RequestID)
	}
	trigger := strings.TrimSpace(pvc.Annotations[restoreTriggerAnnotation])
	if request.Operation == pipeline.OperationRestore {
		if trigger != request.RequestedSelector {
			return fmt.Errorf("pending explicit restore request selector %q disagrees with trigger %q", request.RequestedSelector, trigger)
		}
	} else if trigger != "" {
		return fmt.Errorf("pending bootstrap restore request conflicts with explicit restore trigger %q", trigger)
	}
	return nil
}

func exactFailedRestoreProjection(pvc *corev1.PersistentVolumeClaim, request repositorystate.RestoreRequest) (map[string]*string, error) {
	if pvc == nil || pvc.Annotations == nil {
		return nil, fmt.Errorf("failed restore has no durable projection")
	}
	a := pvc.Annotations
	want := map[string]string{
		lastAttemptStatusAnnotation: attemptFailed, lastAttemptOperationAnnotation: string(request.Operation), lastAttemptPipelineAnnotation: request.RequestID,
		lastRestoreRequestIDAnnotation: request.RequestID, lastRestoreOperationAnnotation: string(request.Operation),
		lastRestoreSelectionKindAnnotation: string(request.SelectorKind), lastRestoreRepositoryScopeAnnotation: string(request.RepositoryScope),
		lastRestoreRepositoryIDAnnotation: request.RepositoryID, lastRestoreHEADGenerationAnnotation: strconv.FormatUint(request.HEADGeneration, 10),
		lastRestoreCommitAnnotation: request.CommitID, lastRestoreCommitSHA256Annotation: request.CommitSHA256,
		lastRestoreHEADSnapshotAnnotation: request.HEADSnapshotID, lastRestoreSnapshotAnnotation: request.SnapshotID,
		lastRestoreStatusAnnotation: attemptFailed,
	}
	expected := make(map[string]*string, len(want)+4)
	for key, value := range want {
		if a[key] != value {
			return nil, fmt.Errorf("failed restore projection %s is %q, expected %q", key, a[key], value)
		}
		valueCopy := value
		expected[key] = &valueCopy
	}
	if a[lastAttemptAtAnnotation] == "" || a[lastAttemptAtAnnotation] != a[lastRestoreTimestampAnnotation] {
		return nil, fmt.Errorf("failed restore projection timestamps are missing or contradictory")
	}
	if err := repository.Timestamp(a[lastAttemptAtAnnotation]).Validate(); err != nil {
		return nil, fmt.Errorf("failed restore projection timestamp is invalid: %w", err)
	}
	if err := repository.ValidateBoundedError("restore error", a[lastRestoreErrorAnnotation]); err != nil {
		return nil, err
	}
	for _, key := range []string{lastAttemptAtAnnotation, lastRestoreTimestampAnnotation, lastRestoreErrorAnnotation} {
		value := a[key]
		expected[key] = &value
	}
	return expected, nil
}

type restoreSelectionOutcome struct {
	status repositorystate.Status
	noOp   bool
	detail string
}

func (e *restoreSelectionOutcome) Error() string {
	if strings.TrimSpace(e.detail) == "" {
		return fmt.Sprintf("restore selection produced %s", e.status)
	}
	return fmt.Sprintf("restore selection produced %s: %s", e.status, strings.TrimSpace(e.detail))
}

// resolveRestoreRequest turns a user selector into one exact repository proof
// and publishes that canonical proof before any target-mounted runner starts.
func (o *Orchestrator) resolveRestoreRequest(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, selector string) (repositorystate.RestoreRequest, error) {
	kind, requested, err := restoreSelector(selector)
	if err != nil {
		return repositorystate.RestoreRequest{}, fmt.Errorf("invalid %s: %w", restoreTriggerAnnotation, err)
	}
	identity := state.Identity()
	if identity.PipelineID == "" {
		return repositorystate.RestoreRequest{}, fmt.Errorf("restore request requires a pipeline request ID")
	}
	if existing := strings.TrimSpace(pvc.Annotations[restoreRequestAnnotation]); existing != "" {
		request, parseErr := repositorystate.ParseRestoreRequest([]byte(existing))
		if parseErr != nil {
			return repositorystate.RestoreRequest{}, fmt.Errorf("pending restore request needs attention: %w", parseErr)
		}
		if request.RequestedSelector != requested || request.SelectorKind != kind {
			return repositorystate.RestoreRequest{}, fmt.Errorf("pending restore request disagrees with restore trigger or pipeline identity")
		}
		if err := o.validatePendingRestoreRequest(pvc, identity, request); err != nil {
			return repositorystate.RestoreRequest{}, err
		}
		return request, nil
	}
	if err := o.kubeClient.AssertPVCNotMountedByActivePod(ctx, pvc.Namespace, pvc.Name); err != nil {
		return repositorystate.RestoreRequest{}, fmt.Errorf("restore target-use safety check before request publication: %w", err)
	}
	request := o.repositoryRequest(identity, pvc.Namespace, repositorystate.OperationRestoreResolve)
	request.Restore = &repositorystate.RestoreInput{Operation: identity.Operation, SelectorKind: kind, RequestedSelector: requested}
	requestData, err := repositorystate.MarshalRequest(request)
	if err != nil {
		return repositorystate.RestoreRequest{}, err
	}
	jobName := o.resourceName("repository-restore-resolve", identity)
	if err := o.runRepositoryStateJob(ctx, pvc, identity, request, "", jobName); err != nil {
		return repositorystate.RestoreRequest{}, err
	}
	if o.config.DryRun {
		headSnapshot := strings.Repeat("0", repository.FullResticIDLength)
		selectedSnapshot := headSnapshot
		if kind == repositorystate.RestoreSelectorExplicitSnapshot {
			selectedSnapshot = requested + strings.Repeat("0", repository.FullResticIDLength-len(requested))
		}
		return repositorystate.RestoreRequest{
			Version: repositorystate.RestoreRequestVersion, RequestID: identity.PipelineID, Operation: identity.Operation,
			SelectorKind: kind, RequestedSelector: requested, RepositoryScope: repository.Scope(o.config.RepositoryScope),
			Namespace: pvc.Namespace, PVC: pvc.Name, RepositoryID: strings.Repeat("0", repository.FullResticIDLength),
			HEADGeneration: 1, CommitID: identity.PipelineID, CommitSHA256: strings.Repeat("0", 64),
			HEADSnapshotID: headSnapshot, SnapshotID: selectedSnapshot,
		}, nil
	}
	resolverState := state.RepositoryJobCreated(pipeline.StageRepositoryRestoreResolve, jobName, string(requestData))
	succeeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, jobName)
	if err != nil {
		return repositorystate.RestoreRequest{}, err
	}
	resolverState = resolverState.RunnerCompleted(succeeded)
	result, err := o.readRunnerResult(ctx, pvc.Namespace, jobName, "repository-state", pipeline.StageRepositoryRestoreResolve)
	if err != nil {
		return repositorystate.RestoreRequest{}, err
	}
	if result.RepositoryStatus != repositorystate.StatusRestoreResolved || result.Outcome != pipeline.OutcomeSucceeded {
		status := attemptNeedsAttention
		selection := &restoreSelectionOutcome{status: result.RepositoryStatus, detail: result.Detail}
		switch result.RepositoryStatus {
		case repositorystate.StatusRepositoryMissing:
			status, selection.noOp = attemptRepositoryMissing, true
		case repositorystate.StatusRepositoryStateMissing:
			status = attemptRepositoryStateMissing
		case repositorystate.StatusRestoreSnapshotMissing, repositorystate.StatusRestoreSelectorAmbiguous, repositorystate.StatusContradictory:
			status = attemptNeedsAttention
		default:
			return repositorystate.RestoreRequest{}, fmt.Errorf("restore selection returned unsupported status %q", result.RepositoryStatus)
		}
		if err := o.persistRestoreSelectionAttempt(ctx, pvc, identity, status); err != nil {
			return repositorystate.RestoreRequest{}, err
		}
		if selection.noOp {
			if err := o.deleteRunnerBounded(ctx, pvc.Namespace, resolverState, pipeline.StageRepositoryRestoreResolve, jobName); err != nil {
				return repositorystate.RestoreRequest{}, fmt.Errorf("clean up no-op restore resolver: %w", err)
			}
		}
		return repositorystate.RestoreRequest{}, selection
	}
	if result.RepositoryScope != o.config.RepositoryScope || result.Namespace != pvc.Namespace || result.PVC != pvc.Name ||
		result.RestoreSelectorKind != kind || result.RequestedSelector != requested {
		return repositorystate.RestoreRequest{}, fmt.Errorf("resolved restore proof disagrees with requested source or selector")
	}
	durable := repositorystate.RestoreRequest{Version: repositorystate.RestoreRequestVersion, RequestID: identity.PipelineID, Operation: identity.Operation,
		SelectorKind: kind, RequestedSelector: requested, RepositoryScope: repository.Scope(o.config.RepositoryScope), Namespace: pvc.Namespace, PVC: pvc.Name,
		RepositoryID: result.RepositoryID, HEADGeneration: result.HEADGeneration, CommitID: result.CommitID, CommitSHA256: result.CommitSHA256,
		HEADSnapshotID: result.HEADSnapshotID, SnapshotID: result.SnapshotID}
	data, err := repositorystate.MarshalRestoreRequest(durable)
	if err != nil {
		return repositorystate.RestoreRequest{}, err
	}
	expected := map[string]*string{restoreRequestAnnotation: nil, restoreRequestIDAnnotation: annotationExpectation(pvc.Annotations, restoreRequestIDAnnotation)}
	if identity.Operation == pipeline.OperationRestore {
		expected[restoreTriggerAnnotation] = annotationExpectation(pvc.Annotations, restoreTriggerAnnotation)
	}
	set := map[string]string{restoreRequestAnnotation: string(data), restoreRequestIDAnnotation: identity.PipelineID}
	if _, err := o.kubeClient.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, expected, set); err != nil {
		return repositorystate.RestoreRequest{}, fmt.Errorf("publish canonical restore request: %w", err)
	}
	if err := o.deleteRunnerBounded(ctx, pvc.Namespace, resolverState, pipeline.StageRepositoryRestoreResolve, jobName); err != nil {
		return repositorystate.RestoreRequest{}, fmt.Errorf("clean up resolved restore helper: %w", err)
	}
	return durable, nil
}

func (o *Orchestrator) validateRestoreRequest(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State, durable repositorystate.RestoreRequest) (restic.RunnerResult, error) {
	data, err := repositorystate.MarshalRestoreRequest(durable)
	if err != nil {
		return restic.RunnerResult{}, err
	}
	request := o.repositoryRequest(state.Identity(), pvc.Namespace, repositorystate.OperationRestoreValidate)
	request.Restore = &repositorystate.RestoreInput{Operation: durable.Operation, SelectorKind: durable.SelectorKind, RequestedSelector: durable.RequestedSelector, CanonicalRequest: ptr(string(data))}
	jobName := o.resourceName("repository-restore-validate", state.Identity())
	if err := o.runRepositoryStateJob(ctx, pvc, state.Identity(), request, durable.SnapshotID, jobName); err != nil {
		return restic.RunnerResult{}, err
	}
	if _, err := o.observeRunnerCompletion(ctx, pvc.Namespace, jobName); err != nil {
		return restic.RunnerResult{}, err
	}
	result, err := o.readRunnerResult(ctx, pvc.Namespace, jobName, "repository-state", pipeline.StageRepositoryRestoreValidate)
	if err != nil {
		return restic.RunnerResult{}, err
	}
	if result.RepositoryStatus != repositorystate.StatusRestoreValidated || result.Outcome != pipeline.OutcomeSucceeded {
		return result, fmt.Errorf("restore validation did not preserve the original repository proof: %s: %s", result.RepositoryStatus, strings.TrimSpace(result.Detail))
	}
	if err := validateRestoreProofResult(result, durable); err != nil {
		return result, err
	}
	return result, nil
}

func validateRestoreProofResult(result restic.RunnerResult, durable repositorystate.RestoreRequest) error {
	if result.RepositoryScope != string(durable.RepositoryScope) || result.Namespace != durable.Namespace || result.PVC != durable.PVC ||
		result.RepositoryID != durable.RepositoryID || result.HEADGeneration != durable.HEADGeneration || result.CommitID != durable.CommitID ||
		result.CommitSHA256 != durable.CommitSHA256 || result.HEADSnapshotID != durable.HEADSnapshotID || result.SnapshotID != durable.SnapshotID ||
		result.RestoreSelectorKind != durable.SelectorKind || result.RequestedSelector != durable.RequestedSelector {
		return fmt.Errorf("restore validation result disagrees with the canonical durable request")
	}
	return nil
}

func (o *Orchestrator) reconcileRestoreValidation(ctx context.Context, pvc *corev1.PersistentVolumeClaim, state pipeline.State) error {
	jobName := state.Artifacts().RepositoryRestoreValidateJob
	if state.ActiveRunner() {
		succeeded, err := o.observeRunnerCompletion(ctx, pvc.Namespace, jobName)
		if err != nil {
			return err
		}
		state = state.RunnerCompleted(succeeded)
	}
	result, err := o.readRunnerResult(ctx, pvc.Namespace, jobName, "repository-state", pipeline.StageRepositoryRestoreValidate)
	if err != nil {
		return err
	}
	if result.RepositoryStatus != repositorystate.StatusRestoreValidated || result.Outcome != pipeline.OutcomeSucceeded {
		detail := fmt.Sprintf("restore validation did not preserve the original repository proof: %s: %s", result.RepositoryStatus, strings.TrimSpace(result.Detail))
		if err := o.persistRestoreFailure(ctx, pvc, state, result, detail); err != nil {
			return fmt.Errorf("persist restore validation failure: %w", err)
		}
		return fmt.Errorf("%s; preserving possibly partial restore evidence", detail)
	}
	durable, err := repositorystate.ParseRestoreRequest([]byte(pvc.Annotations[restoreRequestAnnotation]))
	if err != nil {
		return fmt.Errorf("parse pending restore request before finalization: %w", err)
	}
	if err := validateRestoreProofResult(result, durable); err != nil {
		return err
	}
	if err := o.persistValidatedRestoreAttempt(ctx, pvc, state, durable); err != nil {
		return err
	}
	if err := o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageRepositoryRestoreValidate, jobName); err != nil {
		return fmt.Errorf("clean up restore validation Job: %w", err)
	}
	if err := o.deleteRunnerBounded(ctx, pvc.Namespace, state, pipeline.StageRestore, state.Artifacts().RestoreJob); err != nil {
		return fmt.Errorf("clean up completed restore Job: %w", err)
	}
	return nil
}

func ptr(value string) *string { return &value }
