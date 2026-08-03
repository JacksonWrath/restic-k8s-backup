package repositorystate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

type Config struct {
	MountRoot string
	Request   Request
	JobName   string
	JobUID    string
	Now       func() time.Time
	Restic    Restic
	Fault     FaultInjector
}

type Engine struct {
	config Config
	paths  repository.Paths
	files  fileStore
}

func New(config Config) (*Engine, error) {
	if err := config.Request.Validate(); err != nil {
		return nil, err
	}
	if config.JobName == "" {
		return nil, fmt.Errorf("repository-state Job name is required")
	}
	if config.JobUID == "" {
		return nil, fmt.Errorf("repository-state Job UID is required")
	}
	pipelineID := config.Request.PipelineID
	jobIdentity := repository.WriterLock{
		Version: repository.RecordVersion, RepositoryScope: config.Request.RepositoryScope,
		Namespace: config.Request.Namespace, PVC: config.Request.PVC,
		Operation: repository.LockInitialize, PipelineID: &pipelineID,
		JobNamespace: config.Request.Namespace, JobName: config.JobName, JobUID: config.JobUID,
		AcquiredAt: repository.Timestamp("1970-01-01T00:00:00Z"),
	}
	if err := jobIdentity.Validate(); err != nil {
		return nil, fmt.Errorf("invalid repository-state Job identity: %w", err)
	}
	if config.Restic == nil {
		config.Restic = ExecRestic{}
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	paths, err := repository.Resolve(config.MountRoot, config.Request.Source(), config.Request.Layout)
	if err != nil {
		return nil, err
	}
	if err := repository.ValidateNoSymlinks(paths); err != nil {
		return nil, err
	}
	return &Engine{config: config, paths: paths, files: fileStore{mountRoot: config.MountRoot}}, nil
}

func (e *Engine) Run(ctx context.Context) (Result, error) {
	var result Result
	var err error
	switch e.config.Request.Operation {
	case OperationInspect:
		result, err = e.inspect(ctx)
	case OperationInitialize:
		result, err = e.initialize(ctx)
	case OperationCommit:
		result, err = e.commit(ctx)
	case OperationRetention:
		result, err = e.retention(ctx)
	case OperationRetentionDiscover:
		result, err = e.retentionDiscover(ctx)
	case OperationRestoreResolve:
		result, err = e.restoreResolve(ctx)
	case OperationRestoreValidate:
		result, err = e.restoreValidate(ctx)
	default:
		err = fmt.Errorf("unsupported repository-state operation %q", e.config.Request.Operation)
	}
	if err != nil {
		status := StatusContradictory
		if e.config.Request.Operation == OperationRetention || e.config.Request.Operation == OperationRetentionDiscover {
			status = StatusRetentionContradictory
		}
		return Result{
			Version: ResultVersion, Stage: e.config.Request.Operation.Stage(),
			Outcome: pipeline.OutcomeNeedsAttention, RepositoryStatus: status,
			RepositoryScope: e.config.Request.RepositoryScope, Namespace: e.config.Request.Namespace, PVC: e.config.Request.PVC,
			Detail: boundedDetail(err.Error()),
		}, err
	}
	result.RepositoryScope = e.config.Request.RepositoryScope
	result.Namespace = e.config.Request.Namespace
	result.PVC = e.config.Request.PVC
	return result, nil
}

func (e *Engine) restoreResolve(ctx context.Context) (Result, error) {
	stage := e.config.Request.Operation.Stage()
	state, err := e.inspectState(ctx)
	if err != nil {
		return Result{}, err
	}
	switch state.status {
	case StatusRepositoryMissing, StatusInitialized:
		return Result{Version: ResultVersion, Stage: stage, Outcome: pipeline.OutcomeNoOp, RepositoryStatus: StatusRepositoryMissing}, nil
	case StatusRepositoryStateMissing:
		return Result{Version: ResultVersion, Stage: stage, Outcome: pipeline.OutcomeNeedsAttention, RepositoryStatus: StatusRepositoryStateMissing}, nil
	case StatusCommitted:
	default:
		return Result{}, fmt.Errorf("unsupported restore repository status %q", state.status)
	}

	restore := e.config.Request.Restore
	selectedID := state.head.SnapshotID
	if restore.SelectorKind == RestoreSelectorExplicitSnapshot {
		tags, err := repository.SnapshotSourceTags(e.config.Request.Source())
		if err != nil {
			return Result{}, err
		}
		snapshots, err := e.config.Restic.SnapshotsByTags(ctx, e.paths.Repository, tags)
		if err != nil {
			return Result{}, fmt.Errorf("list complete typed restore snapshot set: %w", err)
		}
		matches := make([]string, 0, 1)
		seen := make(map[string]struct{}, len(snapshots))
		for _, snapshot := range snapshots {
			if err := repository.ValidateFullResticID("restore candidate snapshot ID", snapshot.ID); err != nil {
				return Result{}, err
			}
			if _, found := seen[snapshot.ID]; found {
				return Result{}, fmt.Errorf("typed restore snapshot listing contains duplicate full ID %q", snapshot.ID)
			}
			seen[snapshot.ID] = struct{}{}
			if err := repository.ValidateRetentionSnapshotTags(snapshot.Tags, e.config.Request.Source()); err != nil {
				return Result{}, fmt.Errorf("restore candidate snapshot %s has invalid typed identity: %w", snapshot.ID, err)
			}
			if strings.HasPrefix(snapshot.ID, restore.RequestedSelector) {
				matches = append(matches, snapshot.ID)
			}
		}
		switch len(matches) {
		case 0:
			return restoreSelectionAttention(stage, StatusRestoreSnapshotMissing, *restore, "no typed source snapshot matches the requested hexadecimal selector"), nil
		case 1:
			selectedID = matches[0]
		default:
			return restoreSelectionAttention(stage, StatusRestoreSelectorAmbiguous, *restore, "multiple typed source snapshots match the requested hexadecimal selector"), nil
		}
	}

	result := Result{Version: ResultVersion, Stage: stage, Outcome: pipeline.OutcomeSucceeded, RepositoryStatus: StatusRestoreResolved}
	addRestoreProof(&result, state, selectedID, *restore)
	return result, nil
}

func (e *Engine) restoreValidate(ctx context.Context) (Result, error) {
	stage := e.config.Request.Operation.Stage()
	restore := e.config.Request.Restore
	durable, err := ParseRestoreRequest([]byte(*restore.CanonicalRequest))
	if err != nil {
		return Result{}, err
	}
	state, err := e.inspectState(ctx)
	if err != nil {
		return restoreSelectionAttention(stage, StatusRestoreValidationFailed, *restore, err.Error()), nil
	}
	switch state.status {
	case StatusRepositoryMissing, StatusInitialized:
		return Result{Version: ResultVersion, Stage: stage, Outcome: pipeline.OutcomeNoOp, RepositoryStatus: StatusRepositoryMissing}, nil
	case StatusRepositoryStateMissing:
		return Result{Version: ResultVersion, Stage: stage, Outcome: pipeline.OutcomeNeedsAttention, RepositoryStatus: StatusRepositoryStateMissing}, nil
	case StatusCommitted:
	default:
		return Result{}, fmt.Errorf("unsupported restore validation repository status %q", state.status)
	}

	var mismatches []string
	compare := func(name, got, want string) {
		if got != want {
			mismatches = append(mismatches, fmt.Sprintf("%s changed from %q to %q", name, want, got))
		}
	}
	compare("repository ID", state.repositoryID, durable.RepositoryID)
	if state.head.Generation != durable.HEADGeneration {
		mismatches = append(mismatches, fmt.Sprintf("HEAD generation changed from %d to %d", durable.HEADGeneration, state.head.Generation))
	}
	compare("HEAD commit", state.head.CommitID, durable.CommitID)
	compare("HEAD commit SHA-256", state.head.CommitSHA256, durable.CommitSHA256)
	compare("HEAD snapshot", state.head.SnapshotID, durable.HEADSnapshotID)
	if err := e.validateRestoreSnapshot(ctx, durable.SnapshotID); err != nil {
		mismatches = append(mismatches, err.Error())
	}
	if len(mismatches) > 0 {
		return restoreSelectionAttention(stage, StatusRestoreValidationFailed, *restore, strings.Join(mismatches, "; ")), nil
	}

	result := Result{Version: ResultVersion, Stage: stage, Outcome: pipeline.OutcomeSucceeded, RepositoryStatus: StatusRestoreValidated}
	addRestoreProof(&result, state, durable.SnapshotID, *restore)
	return result, nil
}

func (e *Engine) validateRestoreSnapshot(ctx context.Context, snapshotID string) error {
	snapshots, err := e.config.Restic.Snapshots(ctx, e.paths.Repository, snapshotID)
	if err != nil {
		return fmt.Errorf("revalidate selected restore snapshot: %w", err)
	}
	if len(snapshots) != 1 || snapshots[0].ID != snapshotID {
		return fmt.Errorf("selected restore snapshot %q is no longer exactly discoverable", snapshotID)
	}
	if err := repository.ValidateRetentionSnapshotTags(snapshots[0].Tags, e.config.Request.Source()); err != nil {
		return fmt.Errorf("selected restore snapshot %q has invalid typed identity: %w", snapshotID, err)
	}
	return nil
}

func restoreSelectionAttention(stage pipeline.Stage, status Status, restore RestoreInput, detail string) Result {
	return Result{
		Version: ResultVersion, Stage: stage, Outcome: pipeline.OutcomeNeedsAttention, RepositoryStatus: status,
		RestoreSelectorKind: restore.SelectorKind, RequestedSelector: restore.RequestedSelector,
		Detail: boundedDetail(detail),
	}
}

func addRestoreProof(result *Result, state inspectedState, selectedID string, restore RestoreInput) {
	result.RepositoryID = state.repositoryID
	result.HEADGeneration = state.head.Generation
	result.CommitID = state.head.CommitID
	result.CommitSHA256 = state.head.CommitSHA256
	result.HEADSnapshotID = state.head.SnapshotID
	result.SnapshotID = selectedID
	result.RestoreSelectorKind = restore.SelectorKind
	result.RequestedSelector = restore.RequestedSelector
}

func (e *Engine) inspect(ctx context.Context) (Result, error) {
	state, err := e.inspectState(ctx)
	if err != nil {
		return Result{}, err
	}
	result := Result{
		Version: ResultVersion, Stage: pipeline.StageRepositoryInspect,
		Outcome: pipeline.OutcomeSucceeded, RepositoryStatus: state.status,
		RepositoryID: state.repositoryID,
	}
	switch state.status {
	case StatusRepositoryMissing:
		result.Outcome = pipeline.OutcomeNoOp
	case StatusInitialized:
	case StatusCommitted:
		addCommittedProof(&result, state.head, state.commit)
		if err := e.addAutomaticMaintenanceProof(&result, state.head.CommitID); err != nil {
			return Result{}, err
		}
	case StatusRepositoryStateMissing:
		result.Outcome = pipeline.OutcomeNeedsAttention
	default:
		return Result{}, fmt.Errorf("unsupported inspected repository status %q", state.status)
	}
	return result, nil
}

func (e *Engine) addAutomaticMaintenanceProof(result *Result, commitID string) error {
	ledger, err := e.inspectRetentionLedger(repository.MaintenanceID(commitID))
	if err != nil {
		return fmt.Errorf("inspect automatic retention ledger: %w", err)
	}
	if ledger.State == MaintenanceAbsent {
		return nil
	}
	return e.addMaintenanceLedgerProof(result, ledger)
}

func (e *Engine) addMaintenanceLedgerProof(result *Result, ledger maintenanceLedger) error {
	intentHash, err := repository.HashRetentionIntent(ledger.Intent)
	if err != nil {
		return err
	}
	result.MaintenanceState = ledger.State
	result.MaintenanceID = ledger.Intent.MaintenanceID
	result.MaintenanceAttempt = ledger.Intent.Attempt
	result.RetentionStartedAt = string(ledger.Intent.StartedAt)
	policy := ledger.Intent.Policy
	result.RetentionPolicy = &policy
	result.IntentSHA256 = intentHash
	if ledger.Attempt == 2 {
		firstResultPath, _ := e.paths.RetentionResult(ledger.Intent.MaintenanceID, 1)
		data, readErr := e.files.read(firstResultPath)
		if readErr != nil {
			return readErr
		}
		prior, parseErr := repository.ParseRetentionResult(data)
		if parseErr != nil {
			return parseErr
		}
		priorHash, hashErr := repository.HashRetentionResult(prior)
		if hashErr != nil {
			return hashErr
		}
		result.PriorAttemptResultSHA256 = priorHash
	}
	if ledger.Result == nil {
		return nil
	}
	resultHash, err := repository.HashRetentionResult(*ledger.Result)
	if err != nil {
		return err
	}
	result.RetentionResultSHA256 = resultHash
	result.RetentionStatus = ledger.Result.Status
	result.RetentionCompletedAt = string(ledger.Result.CompletedAt)
	if ledger.Result.Error != nil {
		result.RetentionError = *ledger.Result.Error
	}
	return nil
}

func (e *Engine) retentionDiscover(ctx context.Context) (Result, error) {
	state, err := e.inspectState(ctx)
	if err != nil {
		return Result{}, err
	}
	if state.status != StatusCommitted {
		return Result{}, fmt.Errorf("explicit retention requires a committed repository, found %q", state.status)
	}
	ledger, found, err := e.findActionableRetentionLedger(state)
	if err != nil {
		return Result{}, err
	}
	result := Result{Version: ResultVersion, Stage: pipeline.StageRetention, Outcome: pipeline.OutcomeSucceeded, RepositoryStatus: StatusCommitted, RepositoryID: state.repositoryID}
	addCommittedProof(&result, state.head, state.commit)
	if found {
		if err := e.addMaintenanceLedgerProof(&result, ledger); err != nil {
			return Result{}, err
		}
	}
	return result, nil
}

type inspectedState struct {
	status       Status
	identity     repository.RepositoryIdentity
	head         repository.HEAD
	commit       repository.Commit
	repositoryID string
}

func (e *Engine) inspectState(ctx context.Context) (inspectedState, error) {
	identityExists, err := pathExists(e.paths.RepositoryRecord)
	if err != nil {
		return inspectedState{}, err
	}
	repositoryExists, err := pathExists(e.paths.Repository)
	if err != nil {
		return inspectedState{}, err
	}
	if !identityExists {
		if !repositoryExists {
			return inspectedState{status: StatusRepositoryMissing}, nil
		}
		return inspectedState{status: StatusRepositoryStateMissing}, nil
	}
	if !repositoryExists {
		return inspectedState{}, fmt.Errorf("repository identity exists but physical repository is missing")
	}

	identity, repositoryID, err := e.readAndValidateIdentity(ctx)
	if err != nil {
		return inspectedState{}, err
	}
	headExists, err := pathExists(e.paths.HEAD)
	if err != nil {
		return inspectedState{}, err
	}
	if !headExists {
		snapshots, err := e.config.Restic.Snapshots(ctx, e.paths.Repository, "")
		if err != nil {
			return inspectedState{}, err
		}
		if len(snapshots) != 0 {
			return inspectedState{status: StatusRepositoryStateMissing, identity: identity, repositoryID: repositoryID}, nil
		}
		return inspectedState{status: StatusInitialized, identity: identity, repositoryID: repositoryID}, nil
	}

	head, commit, err := e.readAndValidateHEAD(ctx)
	if err != nil {
		return inspectedState{}, err
	}
	return inspectedState{status: StatusCommitted, identity: identity, head: head, commit: commit, repositoryID: repositoryID}, nil
}

func (e *Engine) readAndValidateIdentity(ctx context.Context) (repository.RepositoryIdentity, string, error) {
	data, err := e.files.read(e.paths.RepositoryRecord)
	if err != nil {
		return repository.RepositoryIdentity{}, "", err
	}
	identity, err := repository.ParseRepositoryIdentity(data)
	if err != nil {
		return repository.RepositoryIdentity{}, "", err
	}
	request := e.config.Request
	if identity.RepositoryScope != request.RepositoryScope || identity.Namespace != request.Namespace || identity.PVC != request.PVC || identity.Layout != request.Layout {
		return repository.RepositoryIdentity{}, "", fmt.Errorf("repository identity does not match requested source and layout")
	}
	if err := e.files.requireRegularFile(filepath.Join(e.paths.Repository, "config")); err != nil {
		return repository.RepositoryIdentity{}, "", fmt.Errorf("validate Restic repository config: %w", err)
	}
	repositoryID, err := e.config.Restic.RepositoryID(ctx, e.paths.Repository)
	if err != nil {
		return repository.RepositoryIdentity{}, "", err
	}
	if identity.ResticRepositoryID != repositoryID {
		return repository.RepositoryIdentity{}, "", fmt.Errorf("Restic repository ID %q does not match identity record %q", repositoryID, identity.ResticRepositoryID)
	}
	return identity, repositoryID, nil
}

// inspectCommitState differs deliberately from operator-facing inspection:
// once repository identity exists, snapshots without HEAD may be exact
// uncommitted candidates. The commit operation validates the requested full
// snapshot identity itself and may publish the first HEAD for that candidate.
func (e *Engine) inspectCommitState(ctx context.Context) (inspectedState, error) {
	identity, repositoryID, err := e.readAndValidateIdentity(ctx)
	if err != nil {
		return inspectedState{}, err
	}
	headExists, err := pathExists(e.paths.HEAD)
	if err != nil {
		return inspectedState{}, err
	}
	if !headExists {
		return inspectedState{status: StatusInitialized, identity: identity, repositoryID: repositoryID}, nil
	}
	head, commit, err := e.readAndValidateHEAD(ctx)
	if err != nil {
		return inspectedState{}, err
	}
	return inspectedState{status: StatusCommitted, identity: identity, head: head, commit: commit, repositoryID: repositoryID}, nil
}

func (e *Engine) readAndValidateHEAD(ctx context.Context) (repository.HEAD, repository.Commit, error) {
	headData, err := e.files.read(e.paths.HEAD)
	if err != nil {
		return repository.HEAD{}, repository.Commit{}, err
	}
	head, err := repository.ParseHEAD(headData)
	if err != nil {
		return repository.HEAD{}, repository.Commit{}, err
	}
	if head.RepositoryScope != e.config.Request.RepositoryScope || head.Namespace != e.config.Request.Namespace || head.PVC != e.config.Request.PVC {
		return repository.HEAD{}, repository.Commit{}, fmt.Errorf("HEAD source does not match repository-state request")
	}
	commit, err := e.readCommit(head.CommitID)
	if err != nil {
		return repository.HEAD{}, repository.Commit{}, err
	}
	if err := head.VerifyCommit(commit); err != nil {
		return repository.HEAD{}, repository.Commit{}, err
	}
	if head.LatestSuccessfulVerification != nil && head.LatestSuccessfulVerification.CommitID != head.CommitID {
		verificationCommit, err := e.readCommit(head.LatestSuccessfulVerification.CommitID)
		if err != nil {
			return repository.HEAD{}, repository.Commit{}, fmt.Errorf("read latest successful verification commit: %w", err)
		}
		if err := head.VerifySuccessfulVerificationCommit(verificationCommit); err != nil {
			return repository.HEAD{}, repository.Commit{}, err
		}
	}
	if err := e.validateSnapshot(ctx, commit); err != nil {
		return repository.HEAD{}, repository.Commit{}, err
	}
	return head, commit, nil
}

func (e *Engine) readCommit(commitID string) (repository.Commit, error) {
	if err := repository.ValidateCommitID(commitID); err != nil {
		return repository.Commit{}, err
	}
	data, err := e.files.read(filepath.Join(e.paths.Commits, commitID+".json"))
	if err != nil {
		return repository.Commit{}, err
	}
	return repository.ParseCommit(data)
}

func (e *Engine) validateSnapshot(ctx context.Context, commit repository.Commit) error {
	snapshots, err := e.config.Restic.Snapshots(ctx, e.paths.Repository, commit.SnapshotID)
	if err != nil {
		return err
	}
	if len(snapshots) != 1 || snapshots[0].ID != commit.SnapshotID {
		return fmt.Errorf("expected exactly one full Restic snapshot %q, found %d", commit.SnapshotID, len(snapshots))
	}
	source := e.config.Request.Source()
	if commit.SnapshotIdentityVersion != repository.SnapshotIdentityTypedV1 || commit.BackupPipelineID == nil {
		return fmt.Errorf("commit does not contain supported typed snapshot identity")
	}
	return repository.ValidateSnapshotTags(snapshots[0].Tags, source, *commit.BackupPipelineID)
}

func (e *Engine) initialize(ctx context.Context) (Result, error) {
	if err := e.acquireLock(repository.LockInitialize); err != nil {
		return Result{}, err
	}

	intent := repository.InitializationIntent{
		Version: repository.RecordVersion, RepositoryScope: e.config.Request.RepositoryScope,
		Namespace: e.config.Request.Namespace, PVC: e.config.Request.PVC,
		Layout: repository.LayoutV2, InitializationID: e.config.Request.PipelineID,
		CreatedAt: *e.config.Request.CreatedAt,
	}
	intentData, err := repository.MarshalCanonical(intent)
	if err != nil {
		return Result{}, err
	}
	intentPath := filepath.Join(e.paths.Pending, "initialize-"+intent.InitializationID+".json")
	identityExists, err := pathExists(e.paths.RepositoryRecord)
	if err != nil {
		return Result{}, err
	}
	if identityExists {
		_, repositoryID, err := e.readAndValidateIdentity(ctx)
		if err != nil {
			return Result{}, err
		}
		if err := e.requireOnlyInitializationIntent(intentPath); err != nil {
			return Result{}, err
		}
		intentExists, err := pathExists(intentPath)
		if err != nil {
			return Result{}, err
		}
		if intentExists {
			actual, err := e.files.read(intentPath)
			if err != nil {
				return Result{}, err
			}
			if !bytes.Equal(actual, intentData) {
				return Result{}, fmt.Errorf("existing initialization intent contradicts requested canonical content")
			}
			if err := e.files.remove(intentPath); err != nil {
				return Result{}, err
			}
		}
		if err := e.releaseLock(); err != nil {
			return Result{}, err
		}
		return initializedResult(repositoryID), nil
	}
	if err := e.requireOnlyInitializationIntent(intentPath); err != nil {
		return Result{}, err
	}
	intentExists, err := pathExists(intentPath)
	if err != nil {
		return Result{}, err
	}
	if intentExists {
		actual, err := e.files.read(intentPath)
		if err != nil {
			return Result{}, err
		}
		if !bytes.Equal(actual, intentData) {
			return Result{}, fmt.Errorf("existing initialization intent contradicts requested canonical content")
		}
	} else {
		repositoryExists, err := pathExists(e.paths.Repository)
		if err != nil {
			return Result{}, err
		}
		if repositoryExists {
			return Result{}, fmt.Errorf("refuse initialization of an existing repository path without the exact initialization intent")
		}
		if err := e.publishIdempotent(intentPath, intentData); err != nil {
			return Result{}, err
		}
	}
	if err := e.files.ensureDir(e.paths.Repository); err != nil {
		return Result{}, err
	}

	configurationPath := filepath.Join(e.paths.Repository, "config")
	configurationExists, err := pathExists(configurationPath)
	if err != nil {
		return Result{}, err
	}
	if !configurationExists {
		entries, err := os.ReadDir(e.paths.Repository)
		if err != nil {
			return Result{}, fmt.Errorf("inspect repository before initialization: %w", err)
		}
		if len(entries) != 0 {
			return Result{}, fmt.Errorf("refuse initialization of non-empty directory without readable Restic config")
		}
		if err := inject(e.config.Fault, FaultBeforeInitialization); err != nil {
			return Result{}, err
		}
		if err := e.config.Restic.Initialize(ctx, e.paths.Repository); err != nil {
			return Result{}, err
		}
	}
	if err := e.files.requireRegularFile(configurationPath); err != nil {
		return Result{}, fmt.Errorf("validate initialized Restic repository config: %w", err)
	}
	repositoryID, err := e.config.Restic.RepositoryID(ctx, e.paths.Repository)
	if err != nil {
		return Result{}, err
	}
	if err := inject(e.config.Fault, FaultAfterInitialization); err != nil {
		return Result{}, err
	}
	snapshots, err := e.config.Restic.Snapshots(ctx, e.paths.Repository, "")
	if err != nil {
		return Result{}, err
	}
	if len(snapshots) != 0 {
		return Result{}, fmt.Errorf("interrupted initialization repository contains %d snapshots", len(snapshots))
	}
	identity := repository.RepositoryIdentity{
		Version: repository.RecordVersion, RepositoryScope: e.config.Request.RepositoryScope,
		Namespace: e.config.Request.Namespace, PVC: e.config.Request.PVC,
		Layout: repository.LayoutV2, ResticRepositoryID: repositoryID,
		CreatedAt: *e.config.Request.CreatedAt,
	}
	identityData, err := repository.MarshalCanonical(identity)
	if err != nil {
		return Result{}, err
	}
	if err := e.publishIdempotent(e.paths.RepositoryRecord, identityData); err != nil {
		return Result{}, err
	}
	if err := inject(e.config.Fault, FaultAfterIdentityPublish); err != nil {
		return Result{}, err
	}
	if err := e.files.remove(intentPath); err != nil {
		return Result{}, err
	}
	if err := e.releaseLock(); err != nil {
		return Result{}, err
	}
	return initializedResult(repositoryID), nil
}

func initializedResult(repositoryID string) Result {
	return Result{
		Version: ResultVersion, Stage: pipeline.StageRepositoryInit,
		Outcome: pipeline.OutcomeSucceeded, RepositoryStatus: StatusInitialized,
		RepositoryID: repositoryID,
	}
}

func (e *Engine) commit(ctx context.Context) (Result, error) {
	state, err := e.inspectCommitState(ctx)
	if err != nil {
		return Result{}, err
	}
	if state.status != StatusInitialized && state.status != StatusCommitted {
		return Result{}, fmt.Errorf("commit requires initialized or committed repository, found %q", state.status)
	}
	requestCommit := *e.config.Request.Commit
	if err := e.acquireLock(repository.LockCommit); err != nil {
		return Result{}, err
	}
	state, err = e.inspectCommitState(ctx)
	if err != nil {
		return Result{}, err
	}
	if state.status == StatusCommitted && state.head.CommitID == requestCommit.CommitID {
		if !equalRecord(state.commit, requestCommit) {
			return Result{}, fmt.Errorf("HEAD commit ID matches request but canonical commit content differs")
		}
		if err := e.releaseLock(); err != nil {
			return Result{}, err
		}
		return committedResult(state.repositoryID, state.head, state.commit), nil
	}
	if err := matchExpectedHEAD(state, *e.config.Request.ExpectedHEAD); err != nil {
		return Result{}, err
	}
	if err := e.validateSnapshot(ctx, requestCommit); err != nil {
		return Result{}, err
	}
	commitData, err := repository.MarshalCanonical(requestCommit)
	if err != nil {
		return Result{}, err
	}
	if err := inject(e.config.Fault, FaultBeforeCommitPublish); err != nil {
		return Result{}, err
	}
	commitPath := filepath.Join(e.paths.Commits, requestCommit.CommitID+".json")
	if err := e.publishIdempotent(commitPath, commitData); err != nil {
		return Result{}, err
	}
	if err := inject(e.config.Fault, FaultAfterCommitPublish); err != nil {
		return Result{}, err
	}
	hash, err := repository.HashCommit(requestCommit)
	if err != nil {
		return Result{}, err
	}
	head := repository.HEAD{
		Version: repository.RecordVersion, RepositoryScope: requestCommit.RepositoryScope,
		Namespace: requestCommit.Namespace, PVC: requestCommit.PVC,
		Generation: e.config.Request.ExpectedHEAD.Generation + 1,
		CommitID:   requestCommit.CommitID, SnapshotID: requestCommit.SnapshotID,
		CommitSHA256: hash,
	}
	if requestCommit.Verification.Status == repository.VerificationSucceeded {
		head.LatestSuccessfulVerification = &repository.SuccessfulVerification{CommitID: requestCommit.CommitID, CompletedAt: *requestCommit.Verification.CompletedAt}
	} else if state.status == StatusCommitted {
		head.LatestSuccessfulVerification = state.head.LatestSuccessfulVerification
	}
	var previous *repository.HEAD
	if state.status == StatusCommitted {
		previous = &state.head
	}
	if err := head.VerifySuccessor(previous); err != nil {
		return Result{}, err
	}
	if err := head.VerifyCommit(requestCommit); err != nil {
		return Result{}, err
	}
	headData, err := repository.MarshalCanonical(head)
	if err != nil {
		return Result{}, err
	}
	if err := inject(e.config.Fault, FaultBeforeHEADRename); err != nil {
		return Result{}, err
	}
	if err := e.files.replace(e.paths.HEAD, headData); err != nil {
		return Result{}, err
	}
	if err := inject(e.config.Fault, FaultAfterHEADRename); err != nil {
		return Result{}, err
	}
	if err := inject(e.config.Fault, FaultDuringReadback); err != nil {
		return Result{}, err
	}
	_, readRepositoryID, err := e.readAndValidateIdentity(ctx)
	if err != nil {
		return Result{}, err
	}
	readHEAD, readCommit, err := e.readAndValidateHEAD(ctx)
	if err != nil {
		return Result{}, err
	}
	if readRepositoryID != state.repositoryID || !equalRecord(readHEAD, head) || !equalRecord(readCommit, requestCommit) {
		return Result{}, fmt.Errorf("repository commit readback differs from published canonical state")
	}
	if err := e.releaseLock(); err != nil {
		return Result{}, err
	}
	return committedResult(state.repositoryID, head, requestCommit), nil
}

func committedResult(repositoryID string, head repository.HEAD, commit repository.Commit) Result {
	result := Result{
		Version: ResultVersion, Stage: pipeline.StageRepositoryCommit,
		Outcome: pipeline.OutcomeSucceeded, RepositoryStatus: StatusCommitted,
		RepositoryID: repositoryID,
	}
	addCommittedProof(&result, head, commit)
	return result
}

func addCommittedProof(result *Result, head repository.HEAD, commit repository.Commit) {
	result.CommitID = head.CommitID
	result.SnapshotID = head.SnapshotID
	result.HEADGeneration = head.Generation
	result.CommitSHA256 = head.CommitSHA256
	if commit.BackupPipelineID != nil {
		result.BackupPipelineID = *commit.BackupPipelineID
	}
	result.AcceptanceMode = commit.AcceptanceMode
	result.SnapshotIdentityVersion = commit.SnapshotIdentityVersion
	result.VerificationStatus = commit.Verification.Status
	if commit.Verification.CompletedAt != nil {
		result.VerificationCompletedAt = string(*commit.Verification.CompletedAt)
	}
	if head.LatestSuccessfulVerification != nil {
		result.LatestSuccessfulVerificationCommitID = head.LatestSuccessfulVerification.CommitID
		result.LatestSuccessfulVerificationCompletedAt = string(head.LatestSuccessfulVerification.CompletedAt)
	}
}

func matchExpectedHEAD(state inspectedState, expected ExpectedHEAD) error {
	if state.status == StatusInitialized {
		if expected.Generation != 0 {
			return fmt.Errorf("expected HEAD generation %d but repository has no HEAD", expected.Generation)
		}
		return nil
	}
	if state.status != StatusCommitted {
		return fmt.Errorf("cannot compare expected HEAD against repository status %q", state.status)
	}
	if expected.Generation != state.head.Generation || expected.CommitID == nil || expected.CommitSHA256 == nil || *expected.CommitID != state.head.CommitID || *expected.CommitSHA256 != state.head.CommitSHA256 {
		return fmt.Errorf("current HEAD does not match expected generation, commit, and canonical hash")
	}
	return nil
}

func (e *Engine) retention(ctx context.Context) (Result, error) {
	request := e.config.Request.Retention
	state, err := e.inspectState(ctx)
	if err != nil {
		return Result{}, err
	}
	if err := matchRetentionProof(state, *request); err != nil {
		return Result{}, err
	}
	ledger, err := e.inspectRetentionLedger(request.MaintenanceID)
	if err != nil {
		return Result{}, err
	}
	if result, handled, err := e.retentionLedgerResult(ledger, *request, state); handled || err != nil {
		return result, err
	}

	var intent repository.RetentionIntent
	if ledger.State == MaintenanceIntentOnly {
		intent = ledger.Intent
		if err := e.acquireLock(repository.LockRetention); err != nil {
			return Result{}, err
		}
		state, err = e.inspectState(ctx)
		if err != nil {
			return Result{}, err
		}
		if err := matchRetentionProof(state, *request); err != nil {
			return Result{}, fmt.Errorf("HEAD changed before retention resumption: %w", err)
		}
	} else {
		filter, filterErr := repository.NewRetentionSnapshotFilter(e.config.Request.Source())
		if filterErr != nil {
			return Result{}, filterErr
		}
		groups, planErr := e.config.Restic.RetentionPlan(ctx, e.paths.Repository, request.Policy, filter.Tags)
		if planErr != nil {
			return retentionAttention(StatusRetentionPlanRejected, request, planErr), nil
		}
		considered, kept, removed, normalizeErr := normalizeRetentionPlan(groups, e.config.Request.Source(), state.head.SnapshotID)
		if normalizeErr != nil {
			return retentionAttention(StatusRetentionPlanRejected, request, normalizeErr), nil
		}
		filteredSnapshots, listErr := e.config.Restic.SnapshotsByTags(ctx, e.paths.Repository, filter.Tags)
		if listErr != nil {
			return retentionAttention(StatusRetentionPlanRejected, request, fmt.Errorf("list complete typed retention set: %w", listErr)), nil
		}
		if completeErr := validateCompleteRetentionSet(filteredSnapshots, considered, e.config.Request.Source()); completeErr != nil {
			return retentionAttention(StatusRetentionPlanRejected, request, completeErr), nil
		}
		if err := e.acquireLock(repository.LockRetention); err != nil {
			return Result{}, err
		}
		state, err = e.inspectState(ctx)
		if err != nil {
			return Result{}, err
		}
		if err := matchRetentionProof(state, *request); err != nil {
			return Result{}, fmt.Errorf("HEAD changed before retention intent publication: %w", err)
		}
		intent = repository.RetentionIntent{
			Version: repository.RecordVersion, RepositoryScope: e.config.Request.RepositoryScope,
			Namespace: e.config.Request.Namespace, PVC: e.config.Request.PVC,
			MaintenanceID: request.MaintenanceID, Attempt: request.Attempt, RepositoryID: request.RepositoryID,
			HEADGeneration: request.HEADGeneration, CommitID: request.CommitID, CommitSHA256: request.CommitSHA256,
			SnapshotID: request.SnapshotID, Policy: request.Policy, SnapshotFilter: filter,
			ConsideredSnapshotIDs: considered, KeptSnapshotIDs: kept, RemovedSnapshotIDs: removed, StartedAt: request.StartedAt,
		}
		if err := e.publishRetentionIntent(intent); err != nil {
			return Result{}, err
		}
	}

	return e.executeRetentionIntent(ctx, intent, state)
}

func validateCompleteRetentionSet(snapshots []Snapshot, considered []string, source repository.Source) error {
	actual := make([]string, 0, len(snapshots))
	seen := make(map[string]struct{}, len(snapshots))
	for _, snapshot := range snapshots {
		if err := repository.ValidateFullResticID("filtered retention snapshot ID", snapshot.ID); err != nil {
			return err
		}
		if _, duplicate := seen[snapshot.ID]; duplicate {
			return fmt.Errorf("complete typed snapshot listing contains duplicate %q", snapshot.ID)
		}
		if err := repository.ValidateRetentionSnapshotTags(snapshot.Tags, source); err != nil {
			return fmt.Errorf("filtered retention snapshot %q has unexpected typed identity: %w", snapshot.ID, err)
		}
		seen[snapshot.ID] = struct{}{}
		actual = append(actual, snapshot.ID)
	}
	sort.Strings(actual)
	if !equalStrings(actual, considered) {
		return fmt.Errorf("retention dry-run does not exactly account for the complete typed snapshot set")
	}
	return nil
}

// executeRetentionIntent is the only destructive retention boundary. The
// caller holds the repository metadata writer lock from before intent
// publication (or from before resuming an intent-only ledger) until the
// terminal result is durably published and read back.
func (e *Engine) executeRetentionIntent(ctx context.Context, intent repository.RetentionIntent, acceptedState inspectedState) (Result, error) {
	remaining := make([]string, 0, len(intent.RemovedSnapshotIDs))
	for _, snapshotID := range intent.RemovedSnapshotIDs {
		snapshots, err := e.config.Restic.Snapshots(ctx, e.paths.Repository, snapshotID)
		if err != nil {
			return e.finishRetentionFailure(ctx, intent, acceptedState, fmt.Errorf("inspect authorized removal snapshot %s: %w", snapshotID, err))
		}
		if len(snapshots) == 0 {
			continue
		}
		if len(snapshots) != 1 || snapshots[0].ID != snapshotID {
			return e.finishRetentionFailure(ctx, intent, acceptedState, fmt.Errorf("authorized removal snapshot %s resolved to %d contradictory records", snapshotID, len(snapshots)))
		}
		if err := repository.ValidateRetentionSnapshotTags(snapshots[0].Tags, e.config.Request.Source()); err != nil {
			return e.finishRetentionFailure(ctx, intent, acceptedState, fmt.Errorf("authorized removal snapshot %s changed typed source identity: %w", snapshotID, err))
		}
		remaining = append(remaining, snapshotID)
	}
	if len(remaining) != 0 {
		if err := inject(e.config.Fault, FaultBeforeForget); err != nil {
			return e.finishRetentionFailure(ctx, intent, acceptedState, err)
		}
		if err := e.config.Restic.Forget(ctx, e.paths.Repository, remaining); err != nil {
			return e.finishRetentionFailure(ctx, intent, acceptedState, fmt.Errorf("forget exact authorized snapshot IDs: %w", err))
		}
		if err := inject(e.config.Fault, FaultAfterForget); err != nil {
			return e.finishRetentionFailure(ctx, intent, acceptedState, err)
		}
	}
	if err := inject(e.config.Fault, FaultBeforePrune); err != nil {
		return e.finishRetentionFailure(ctx, intent, acceptedState, err)
	}
	if err := e.config.Restic.Prune(ctx, e.paths.Repository); err != nil {
		return e.finishRetentionFailure(ctx, intent, acceptedState, fmt.Errorf("prune repository after exact retention reconciliation: %w", err))
	}
	if err := inject(e.config.Fault, FaultAfterPrune); err != nil {
		return e.finishRetentionFailure(ctx, intent, acceptedState, err)
	}

	state, err := e.inspectState(ctx)
	if err != nil {
		return e.finishRetentionFailure(ctx, intent, acceptedState, fmt.Errorf("validate repository after retention: %w", err))
	}
	if err := matchIntentProof(state, intent); err != nil {
		return e.finishRetentionFailure(ctx, intent, acceptedState, fmt.Errorf("validate exact HEAD after retention: %w", err))
	}
	rediscovered := true
	generation, commitHash, snapshotID := state.head.Generation, state.head.CommitSHA256, state.head.SnapshotID
	result := repository.RetentionResult{
		Version: repository.RecordVersion, RepositoryScope: intent.RepositoryScope, Namespace: intent.Namespace, PVC: intent.PVC,
		MaintenanceID: intent.MaintenanceID, Attempt: intent.Attempt, CommitID: intent.CommitID,
		Status: repository.RetentionSucceeded, IntentSHA256: mustRetentionIntentHash(intent), CompletedAt: e.retentionCompletedAt(intent),
		Error: nil, RepositoryID: state.repositoryID, PostHEADGeneration: &generation, PostCommitSHA256: &commitHash,
		PostSnapshotID: &snapshotID, HEADSnapshotRediscovered: &rediscovered,
	}
	if err := e.publishRetentionResult(result); err != nil {
		return Result{}, err
	}
	if err := e.releaseLock(); err != nil {
		return Result{}, err
	}
	return retentionTerminalResult(intent, result, state), nil
}

func (e *Engine) finishRetentionFailure(ctx context.Context, intent repository.RetentionIntent, acceptedState inspectedState, cause error) (Result, error) {
	errorText := printableMaintenanceError(cause)
	result := repository.RetentionResult{
		Version: repository.RecordVersion, RepositoryScope: intent.RepositoryScope, Namespace: intent.Namespace, PVC: intent.PVC,
		MaintenanceID: intent.MaintenanceID, Attempt: intent.Attempt, CommitID: intent.CommitID,
		Status: repository.RetentionFailed, IntentSHA256: mustRetentionIntentHash(intent), CompletedAt: e.retentionCompletedAt(intent),
		Error: &errorText, RepositoryID: intent.RepositoryID,
	}
	state, inspectErr := e.inspectState(ctx)
	if inspectErr == nil && state.status == StatusCommitted {
		generation, commitHash, snapshotID := state.head.Generation, state.head.CommitSHA256, state.head.SnapshotID
		rediscovered := state.repositoryID == intent.RepositoryID && generation == intent.HEADGeneration && commitHash == intent.CommitSHA256 && snapshotID == intent.SnapshotID
		result.RepositoryID = state.repositoryID
		result.PostHEADGeneration, result.PostCommitSHA256, result.PostSnapshotID = &generation, &commitHash, &snapshotID
		result.HEADSnapshotRediscovered = &rediscovered
	}
	if err := e.publishRetentionResult(result); err != nil {
		return Result{}, err
	}
	if err := e.releaseLock(); err != nil {
		return Result{}, err
	}
	return retentionTerminalResult(intent, result, acceptedState), nil
}

func (e *Engine) retentionCompletedAt(intent repository.RetentionIntent) repository.Timestamp {
	completed := e.config.Now().UTC()
	started, _ := time.Parse(time.RFC3339Nano, string(intent.StartedAt))
	if completed.Before(started) {
		completed = started
	}
	return repository.Timestamp(completed.Format(time.RFC3339Nano))
}

func matchIntentProof(state inspectedState, intent repository.RetentionIntent) error {
	return matchRetentionProof(state, RetentionInput{
		RepositoryID: intent.RepositoryID, HEADGeneration: intent.HEADGeneration,
		CommitID: intent.CommitID, CommitSHA256: intent.CommitSHA256, SnapshotID: intent.SnapshotID,
	})
}

func mustRetentionIntentHash(intent repository.RetentionIntent) string {
	hash, _ := repository.HashRetentionIntent(intent)
	return hash
}

func printableMaintenanceError(err error) string {
	value := strings.TrimSpace(err.Error())
	var builder strings.Builder
	for _, character := range value {
		if character >= 0x20 && character <= 0x7e {
			builder.WriteRune(character)
		} else {
			builder.WriteByte(' ')
		}
	}
	value = strings.TrimSpace(builder.String())
	if value == "" {
		value = "retention execution failed"
	}
	if len(value) > repository.MaxMaintenanceError {
		value = value[:repository.MaxMaintenanceError]
	}
	return value
}

func retentionTerminalResult(intent repository.RetentionIntent, terminal repository.RetentionResult, state inspectedState) Result {
	result := Result{
		Version: ResultVersion, Stage: pipeline.StageRetention, RepositoryID: terminal.RepositoryID,
		CommitID: intent.CommitID, SnapshotID: intent.SnapshotID, HEADGeneration: intent.HEADGeneration,
		CommitSHA256: intent.CommitSHA256, MaintenanceID: intent.MaintenanceID, MaintenanceAttempt: intent.Attempt,
		RetentionStartedAt: string(intent.StartedAt), IntentSHA256: terminal.IntentSHA256,
		RetentionStatus: terminal.Status, RetentionCompletedAt: string(terminal.CompletedAt),
		HEADSnapshotRediscovered: terminal.HEADSnapshotRediscovered,
	}
	policy := intent.Policy
	result.RetentionPolicy = &policy
	if terminal.Error != nil {
		result.RetentionError = *terminal.Error
	}
	if terminal.PostHEADGeneration != nil {
		result.PostHEADGeneration = *terminal.PostHEADGeneration
		result.PostCommitSHA256 = *terminal.PostCommitSHA256
		result.PostSnapshotID = *terminal.PostSnapshotID
	}
	if terminal.Status == repository.RetentionSucceeded {
		result.Outcome, result.RepositoryStatus = pipeline.OutcomeSucceeded, StatusRetentionSucceeded
	} else {
		result.Outcome, result.RepositoryStatus = pipeline.OutcomeFailed, StatusRetentionFailed
	}
	if state.status == StatusCommitted {
		addCommittedProof(&result, state.head, state.commit)
	}
	return result
}

func matchRetentionProof(state inspectedState, request RetentionInput) error {
	if state.status != StatusCommitted {
		return fmt.Errorf("retention requires a committed repository, found %q", state.status)
	}
	if state.repositoryID != request.RepositoryID || state.head.Generation != request.HEADGeneration || state.head.CommitID != request.CommitID || state.head.CommitSHA256 != request.CommitSHA256 || state.head.SnapshotID != request.SnapshotID {
		return fmt.Errorf("retention request does not match exact repository and HEAD proof")
	}
	return nil
}

func (e *Engine) retentionLedgerResult(ledger maintenanceLedger, request RetentionInput, state inspectedState) (Result, bool, error) {
	if request.Attempt == 2 {
		if ledger.State == MaintenanceTerminalFailed && ledger.Attempt == 1 {
			if err := matchRetryRequest(ledger.Intent, request); err != nil {
				return Result{}, true, err
			}
			hash, err := repository.HashRetentionResult(*ledger.Result)
			if err != nil {
				return Result{}, true, err
			}
			if request.PriorAttemptResultSHA256 == nil || hash != *request.PriorAttemptResultSHA256 {
				return Result{}, true, fmt.Errorf("retention attempt 2 prior result hash does not match ledger")
			}
			return Result{}, false, nil
		}
		if ledger.Attempt < 2 {
			return Result{}, true, fmt.Errorf("retention attempt 2 requires terminal failed attempt 1")
		}
	}
	if ledger.State == MaintenanceAbsent {
		if request.Attempt == 2 {
			return Result{}, true, fmt.Errorf("retention attempt 2 cannot skip attempt 1")
		}
		return Result{}, false, nil
	}
	if ledger.Attempt != request.Attempt {
		return Result{}, true, fmt.Errorf("retention request attempt %d contradicts ledger attempt %d", request.Attempt, ledger.Attempt)
	}
	if err := matchIntentRequest(ledger.Intent, request); err != nil {
		return Result{}, true, err
	}
	if ledger.State == MaintenanceIntentOnly {
		return Result{}, false, nil
	}
	if ledger.Result == nil {
		return Result{}, true, fmt.Errorf("terminal retention ledger is missing result")
	}
	return retentionTerminalResult(ledger.Intent, *ledger.Result, state), true, nil
}

func matchRetryRequest(first repository.RetentionIntent, request RetentionInput) error {
	if first.MaintenanceID != request.MaintenanceID || first.RepositoryID != request.RepositoryID || first.HEADGeneration != request.HEADGeneration ||
		first.CommitID != request.CommitID || first.CommitSHA256 != request.CommitSHA256 || first.SnapshotID != request.SnapshotID || first.Policy != request.Policy {
		return fmt.Errorf("retention attempt 2 changes maintenance source, accepted HEAD, or policy")
	}
	return nil
}

func matchIntentRequest(intent repository.RetentionIntent, request RetentionInput) error {
	if intent.MaintenanceID != request.MaintenanceID || intent.Attempt != request.Attempt || intent.StartedAt != request.StartedAt ||
		intent.RepositoryID != request.RepositoryID || intent.HEADGeneration != request.HEADGeneration || intent.CommitID != request.CommitID ||
		intent.CommitSHA256 != request.CommitSHA256 || intent.SnapshotID != request.SnapshotID || intent.Policy != request.Policy {
		return fmt.Errorf("retention request contradicts immutable intent")
	}
	return nil
}

func retentionAttention(status Status, request *RetentionInput, err error) Result {
	return Result{
		Version: ResultVersion, Stage: pipeline.StageRetention, Outcome: pipeline.OutcomeNeedsAttention,
		RepositoryStatus: status, RepositoryID: request.RepositoryID, CommitID: request.CommitID,
		SnapshotID: request.SnapshotID, HEADGeneration: request.HEADGeneration, CommitSHA256: request.CommitSHA256,
		MaintenanceID: request.MaintenanceID, MaintenanceAttempt: request.Attempt, Detail: boundedDetail(err.Error()),
	}
}

func normalizeRetentionPlan(groups []RetentionGroup, source repository.Source, headSnapshotID string) ([]string, []string, []string, error) {
	if len(groups) != 1 {
		return nil, nil, nil, fmt.Errorf("retention dry-run must return exactly one ungrouped result, found %d", len(groups))
	}
	group := groups[0]
	if group.Host != "" || len(group.Paths) != 0 || len(group.Tags) != 0 {
		return nil, nil, nil, fmt.Errorf("retention dry-run returned an unexpected grouped result")
	}
	seen := make(map[string]struct{})
	kept := make([]string, 0, len(group.Keep))
	removed := make([]string, 0, len(group.Remove))
	consume := func(snapshot Snapshot, target *[]string) error {
		if err := repository.ValidateFullResticID("retention plan snapshot ID", snapshot.ID); err != nil {
			return err
		}
		if _, duplicate := seen[snapshot.ID]; duplicate {
			return fmt.Errorf("retention dry-run contains duplicate snapshot %q", snapshot.ID)
		}
		if err := repository.ValidateRetentionSnapshotTags(snapshot.Tags, source); err != nil {
			return fmt.Errorf("retention snapshot %q has unexpected typed identity: %w", snapshot.ID, err)
		}
		seen[snapshot.ID] = struct{}{}
		*target = append(*target, snapshot.ID)
		return nil
	}
	for _, snapshot := range group.Keep {
		if err := consume(snapshot, &kept); err != nil {
			return nil, nil, nil, err
		}
	}
	for _, snapshot := range group.Remove {
		if err := consume(snapshot, &removed); err != nil {
			return nil, nil, nil, err
		}
	}
	if _, ok := seen[headSnapshotID]; !ok {
		return nil, nil, nil, fmt.Errorf("retention dry-run does not account for exact HEAD snapshot")
	}
	for _, id := range removed {
		if id == headSnapshotID {
			return nil, nil, nil, fmt.Errorf("retention dry-run removes exact HEAD snapshot")
		}
	}
	sort.Strings(kept)
	sort.Strings(removed)
	considered := append(append(make([]string, 0, len(seen)), kept...), removed...)
	sort.Strings(considered)
	return considered, kept, removed, nil
}

func (e *Engine) publishIdempotent(path string, expected []byte) error {
	err := e.files.createOnly(path, expected)
	if err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	actual, err := e.files.read(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(actual, expected) {
		return fmt.Errorf("existing create-only record %q contradicts requested canonical content", path)
	}
	return nil
}

func (e *Engine) requireOnlyInitializationIntent(expectedPath string) error {
	if err := e.files.ensureDir(e.paths.Pending); err != nil {
		return err
	}
	entries, err := os.ReadDir(e.paths.Pending)
	if err != nil {
		return fmt.Errorf("list initialization intents: %w", err)
	}
	for _, entry := range entries {
		if filepath.Join(e.paths.Pending, entry.Name()) != expectedPath {
			return fmt.Errorf("conflicting initialization intent %q exists", entry.Name())
		}
	}
	return nil
}

func (e *Engine) acquireLock(operation repository.LockOperation) error {
	if err := e.files.ensureDir(e.paths.Metadata); err != nil {
		return err
	}
	if err := os.Mkdir(e.paths.WriterLock, 0o700); err != nil {
		if os.IsExist(err) {
			lockPath := filepath.Join(e.paths.WriterLock, "lock.json")
			data, readErr := e.files.read(lockPath)
			if readErr != nil {
				return fmt.Errorf("repository writer lock exists but is unreadable: %w", readErr)
			}
			lock, parseErr := repository.ParseWriterLock(data)
			if parseErr != nil {
				return fmt.Errorf("repository writer lock exists but is invalid: %w", parseErr)
			}
			return fmt.Errorf("repository writer lock is held by Job %s/%s UID %s since %s", lock.JobNamespace, lock.JobName, lock.JobUID, lock.AcquiredAt)
		}
		return fmt.Errorf("acquire repository writer lock: %w", err)
	}
	if err := syncDirectory(e.paths.Metadata); err != nil {
		return err
	}
	acquiredAt := repository.Timestamp(e.config.Now().UTC().Format(time.RFC3339Nano))
	lock := repository.WriterLock{
		Version: repository.RecordVersion, RepositoryScope: e.config.Request.RepositoryScope,
		Namespace: e.config.Request.Namespace, PVC: e.config.Request.PVC,
		Operation: operation, PipelineID: &e.config.Request.PipelineID,
		JobNamespace: e.config.Request.Namespace, JobName: e.config.JobName,
		JobUID: e.config.JobUID, AcquiredAt: acquiredAt,
	}
	data, err := repository.MarshalCanonical(lock)
	if err != nil {
		return err
	}
	if err := e.files.createOnly(filepath.Join(e.paths.WriterLock, "lock.json"), data); err != nil {
		return err
	}
	return nil
}

func (e *Engine) releaseLock() error {
	if err := inject(e.config.Fault, FaultDuringLockCleanup); err != nil {
		return err
	}
	lockPath := filepath.Join(e.paths.WriterLock, "lock.json")
	if err := e.files.remove(lockPath); err != nil {
		return err
	}
	entries, err := os.ReadDir(e.paths.WriterLock)
	if err != nil {
		return fmt.Errorf("inspect writer lock before release: %w", err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		sort.Strings(names)
		return fmt.Errorf("refuse release of writer lock with unexpected entries: %s", strings.Join(names, ", "))
	}
	if err := os.Remove(e.paths.WriterLock); err != nil {
		return fmt.Errorf("remove writer lock directory: %w", err)
	}
	return syncDirectory(e.paths.Metadata)
}

func boundedDetail(detail string) string {
	detail = strings.TrimSpace(detail)
	if len(detail) > repository.MaxMaintenanceError {
		return detail[:repository.MaxMaintenanceError]
	}
	return detail
}

func equalRecord(left, right repository.Record) bool {
	leftData, leftErr := repository.MarshalCanonical(left)
	rightData, rightErr := repository.MarshalCanonical(right)
	return leftErr == nil && rightErr == nil && bytes.Equal(leftData, rightData)
}
