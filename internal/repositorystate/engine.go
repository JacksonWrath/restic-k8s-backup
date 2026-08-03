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
	default:
		err = fmt.Errorf("unsupported repository-state operation %q", e.config.Request.Operation)
	}
	if err != nil {
		return Result{
			Version: ResultVersion, Stage: e.config.Request.Operation.Stage(),
			Outcome: pipeline.OutcomeNeedsAttention, RepositoryStatus: StatusContradictory,
			RepositoryScope: e.config.Request.RepositoryScope, Namespace: e.config.Request.Namespace, PVC: e.config.Request.PVC,
			Detail: boundedDetail(err.Error()),
		}, err
	}
	result.RepositoryScope = e.config.Request.RepositoryScope
	result.Namespace = e.config.Request.Namespace
	result.PVC = e.config.Request.PVC
	return result, nil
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
	case StatusLegacyRegistrationRequired, StatusRepositoryStateMissing:
		result.Outcome = pipeline.OutcomeNeedsAttention
	default:
		return Result{}, fmt.Errorf("unsupported inspected repository status %q", state.status)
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
		if e.config.Request.Layout == repository.LayoutLegacyV1 {
			return inspectedState{status: StatusLegacyRegistrationRequired}, nil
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
	switch commit.SnapshotIdentityVersion {
	case repository.SnapshotIdentityTypedV1:
		if commit.BackupPipelineID == nil {
			return fmt.Errorf("typed snapshot commit is missing backup pipeline ID")
		}
		return repository.ValidateSnapshotTags(snapshots[0].Tags, source, *commit.BackupPipelineID)
	case repository.SnapshotIdentityLegacyV1:
		return repository.ValidateLegacySnapshotTags(snapshots[0].Tags, source)
	default:
		return fmt.Errorf("unsupported snapshot identity version %q", commit.SnapshotIdentityVersion)
	}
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
	state, err := e.inspectState(ctx)
	if err != nil {
		return Result{}, err
	}
	if state.status != StatusCommitted || state.head.CommitID != e.config.Request.Retention.CommitID {
		return Result{}, fmt.Errorf("retention request must name the exact current HEAD commit")
	}
	if err := e.acquireLock(repository.LockRetention); err != nil {
		return Result{}, err
	}
	state, err = e.inspectState(ctx)
	if err != nil {
		return Result{}, err
	}
	if state.status != StatusCommitted || state.head.CommitID != e.config.Request.Retention.CommitID {
		return Result{}, fmt.Errorf("HEAD changed before retention planning")
	}
	record := repository.RetentionMaintenance{
		Version: repository.RecordVersion, RepositoryScope: e.config.Request.RepositoryScope,
		Namespace: e.config.Request.Namespace, PVC: e.config.Request.PVC,
		CommitID: e.config.Request.Retention.CommitID, Attempt: e.config.Request.Retention.Attempt,
		Status: repository.MaintenancePlanned, StartedAt: e.config.Request.Retention.StartedAt,
	}
	data, err := repository.MarshalCanonical(record)
	if err != nil {
		return Result{}, err
	}
	path := filepath.Join(e.paths.Maintenance, "retention-"+record.CommitID+".json")
	if err := e.publishIdempotent(path, data); err != nil {
		return Result{}, err
	}
	if err := e.releaseLock(); err != nil {
		return Result{}, err
	}
	result := Result{
		Version: ResultVersion, Stage: pipeline.StageRetention,
		Outcome: pipeline.OutcomeSucceeded, RepositoryStatus: StatusRetentionPlanned,
		RepositoryID: state.repositoryID, CommitID: state.head.CommitID,
		SnapshotID: state.head.SnapshotID, HEADGeneration: state.head.Generation,
		CommitSHA256: state.head.CommitSHA256, MaintenanceStatus: string(repository.MaintenancePlanned),
	}
	addCommittedProof(&result, state.head, state.commit)
	return result, nil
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
