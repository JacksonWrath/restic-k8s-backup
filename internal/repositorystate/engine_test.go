package repositorystate

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

const (
	testRepositoryID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testSnapshotOne  = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testSnapshotTwo  = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	testPipelineOne  = "20260802t120000.000000000z-0123456789abcdef"
	testPipelineTwo  = "20260802t130000.000000000z-fedcba9876543210"
	testJobUID       = "01234567-89ab-cdef-0123-456789abcdef"
)

type fakeRestic struct {
	repositoryID string
	initialized  bool
	snapshots    map[string]Snapshot
}

func (f *fakeRestic) Initialize(_ context.Context, repositoryPath string) error {
	f.initialized = true
	return os.WriteFile(filepath.Join(repositoryPath, "config"), []byte("fake-restic-config"), 0o600)
}

func (f *fakeRestic) RepositoryID(_ context.Context, _ string) (string, error) {
	if !f.initialized {
		return "", errors.New("repository is not initialized")
	}
	return f.repositoryID, nil
}

func (f *fakeRestic) Snapshots(_ context.Context, _ string, snapshotID string) ([]Snapshot, error) {
	if snapshotID != "" {
		snapshot, found := f.snapshots[snapshotID]
		if !found {
			return nil, nil
		}
		return []Snapshot{snapshot}, nil
	}
	result := make([]Snapshot, 0, len(f.snapshots))
	for _, snapshot := range f.snapshots {
		result = append(result, snapshot)
	}
	return result, nil
}

func TestInitializationCrashBoundariesResumeOnlyAfterExplicitLockRepair(t *testing.T) {
	for _, point := range []FaultPoint{FaultBeforeInitialization, FaultAfterInitialization, FaultAfterIdentityPublish} {
		t.Run(string(point), func(t *testing.T) {
			mountRoot := t.TempDir()
			restic := &fakeRestic{repositoryID: testRepositoryID, snapshots: make(map[string]Snapshot)}
			request := initializeRequest(testPipelineOne)
			engine := mustEngine(t, mountRoot, restic, request, failAt(point))

			if _, err := engine.Run(context.Background()); err == nil {
				t.Fatalf("Run() succeeded at injected fault %q", point)
			}
			paths := mustPaths(t, mountRoot)
			assertPathExists(t, filepath.Join(paths.WriterLock, "lock.json"), true)
			assertPathExists(t, filepath.Join(paths.Pending, "initialize-"+testPipelineOne+".json"), true)
			assertPathExists(t, paths.RepositoryRecord, point == FaultAfterIdentityPublish)
			assertPathExists(t, filepath.Join(paths.Repository, "config"), point != FaultBeforeInitialization)

			if _, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background()); err == nil {
				t.Fatal("retry ignored unresolved writer lock")
			}
			repairWriterLock(t, paths)
			result, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background())
			if err != nil {
				t.Fatalf("Run() after explicit lock repair: %v", err)
			}
			if result.RepositoryStatus != StatusInitialized || result.RepositoryID != testRepositoryID {
				t.Fatalf("result = %#v, want initialized repository", result)
			}
			assertPathExists(t, filepath.Join(paths.Pending, "initialize-"+testPipelineOne+".json"), false)
			assertPathExists(t, paths.WriterLock, false)
		})
	}
}

func TestInitializationRejectsPreexistingPathWithoutIntent(t *testing.T) {
	mountRoot := t.TempDir()
	paths := mustPaths(t, mountRoot)
	if err := os.MkdirAll(paths.Repository, 0o700); err != nil {
		t.Fatal(err)
	}
	restic := &fakeRestic{repositoryID: testRepositoryID, snapshots: make(map[string]Snapshot)}
	if _, err := mustEngine(t, mountRoot, restic, initializeRequest(testPipelineOne), nil).Run(context.Background()); err == nil {
		t.Fatal("initialization adopted a preexisting path without a durable intent")
	}
	assertPathExists(t, filepath.Join(paths.Pending, "initialize-"+testPipelineOne+".json"), false)
	assertPathExists(t, filepath.Join(paths.WriterLock, "lock.json"), true)
}

func TestCommitCrashBoundariesSelectOldOrNewHEAD(t *testing.T) {
	tests := []struct {
		point      FaultPoint
		wantCommit string
		wantOrphan bool
	}{
		{point: FaultBeforeCommitPublish, wantCommit: testPipelineOne},
		{point: FaultAfterCommitPublish, wantCommit: testPipelineOne, wantOrphan: true},
		{point: FaultBeforeHEADRename, wantCommit: testPipelineOne, wantOrphan: true},
		{point: FaultAfterHEADRename, wantCommit: testPipelineTwo, wantOrphan: true},
		{point: FaultDuringReadback, wantCommit: testPipelineTwo, wantOrphan: true},
		{point: FaultDuringLockCleanup, wantCommit: testPipelineTwo, wantOrphan: true},
	}
	for _, test := range tests {
		t.Run(string(test.point), func(t *testing.T) {
			mountRoot, restic, oldHEAD := initializedCommittedFixture(t)
			request := commitRequest(testPipelineTwo, testSnapshotTwo, ExpectedHEAD{
				Generation: oldHEAD.Generation, CommitID: &oldHEAD.CommitID, CommitSHA256: &oldHEAD.CommitSHA256,
			})
			if _, err := mustEngine(t, mountRoot, restic, request, failAt(test.point)).Run(context.Background()); err == nil {
				t.Fatalf("Run() succeeded at injected fault %q", test.point)
			}

			paths := mustPaths(t, mountRoot)
			head := readHEAD(t, paths.HEAD)
			if head.CommitID != test.wantCommit {
				t.Fatalf("HEAD commit = %q, want %q", head.CommitID, test.wantCommit)
			}
			assertPathExists(t, filepath.Join(paths.Commits, testPipelineTwo+".json"), test.wantOrphan)
			assertPathExists(t, filepath.Join(paths.WriterLock, "lock.json"), true)

			if _, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background()); err == nil {
				t.Fatal("retry ignored unresolved writer lock")
			}
			repairWriterLock(t, paths)
			result, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background())
			if err != nil {
				t.Fatalf("idempotent retry after explicit lock repair: %v", err)
			}
			if result.CommitID != testPipelineTwo || readHEAD(t, paths.HEAD).CommitID != testPipelineTwo {
				t.Fatalf("retry did not select exact requested commit: %#v", result)
			}
		})
	}
}

func TestCommitIsIdempotentAndRejectsContradictions(t *testing.T) {
	mountRoot, restic, oldHEAD := initializedCommittedFixture(t)
	request := commitRequest(testPipelineTwo, testSnapshotTwo, ExpectedHEAD{
		Generation: oldHEAD.Generation, CommitID: &oldHEAD.CommitID, CommitSHA256: &oldHEAD.CommitSHA256,
	})
	first, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background())
	if err != nil {
		t.Fatalf("first commit: %v", err)
	}
	second, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background())
	if err != nil {
		t.Fatalf("identical commit retry: %v", err)
	}
	if first.CommitSHA256 != second.CommitSHA256 || first.HEADGeneration != second.HEADGeneration {
		t.Fatalf("idempotent results differ: first=%#v second=%#v", first, second)
	}

	contradictory := request
	changed := *request.Commit
	changed.AcceptedAt = repository.Timestamp("2026-08-02T13:09:00Z")
	contradictory.Commit = &changed
	if _, err := mustEngine(t, mountRoot, restic, contradictory, nil).Run(context.Background()); err == nil {
		t.Fatal("same commit ID with contradictory content was accepted")
	}

	paths := mustPaths(t, mountRoot)
	assertPathExists(t, filepath.Join(paths.WriterLock, "lock.json"), true)
}

func TestCommitRejectsSnapshotWithContradictoryTypedTags(t *testing.T) {
	mountRoot, restic, oldHEAD := initializedCommittedFixture(t)
	restic.snapshots[testSnapshotTwo] = Snapshot{ID: testSnapshotTwo, Tags: []string{
		repository.SnapshotIdentityTag, "scope:homelab-primary", "namespace:apps", "pvc:other", "pipeline:" + testPipelineTwo,
	}}
	request := commitRequest(testPipelineTwo, testSnapshotTwo, ExpectedHEAD{
		Generation: oldHEAD.Generation, CommitID: &oldHEAD.CommitID, CommitSHA256: &oldHEAD.CommitSHA256,
	})
	if _, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background()); err == nil {
		t.Fatal("commit accepted contradictory snapshot tags")
	}
	if readHEAD(t, mustPaths(t, mountRoot).HEAD).CommitID != testPipelineOne {
		t.Fatal("rejected snapshot changed HEAD")
	}
}

func TestInspectAndRetentionPublishStructuredDurableState(t *testing.T) {
	mountRoot := t.TempDir()
	restic := &fakeRestic{repositoryID: testRepositoryID, snapshots: make(map[string]Snapshot)}
	inspect := initializeRequest(testPipelineOne)
	inspect.Operation, inspect.CreatedAt = OperationInspect, nil
	result, err := mustEngine(t, mountRoot, restic, inspect, nil).Run(context.Background())
	if err != nil || result.RepositoryStatus != StatusRepositoryMissing {
		t.Fatalf("inspect missing result=%#v err=%v", result, err)
	}

	mountRoot, restic, head := initializedCommittedFixture(t)
	result, err = mustEngine(t, mountRoot, restic, inspect, nil).Run(context.Background())
	if err != nil || result.RepositoryStatus != StatusCommitted || result.CommitID != head.CommitID || result.CommitSHA256 != head.CommitSHA256 {
		t.Fatalf("inspect committed result=%#v err=%v", result, err)
	}

	startedAt := repository.Timestamp("2026-08-02T14:00:00Z")
	retention := Request{
		Version: RequestVersion, Operation: OperationRetention, RepositoryScope: testSource().Scope,
		Namespace: testSource().Namespace, PVC: testSource().PVC, Layout: repository.LayoutV2,
		PipelineID: testPipelineTwo,
		Retention:  &RetentionInput{CommitID: head.CommitID, Attempt: 1, StartedAt: startedAt},
	}
	first, err := mustEngine(t, mountRoot, restic, retention, nil).Run(context.Background())
	if err != nil || first.RepositoryStatus != StatusRetentionPlanned || first.MaintenanceStatus != string(repository.MaintenancePlanned) {
		t.Fatalf("retention result=%#v err=%v", first, err)
	}
	second, err := mustEngine(t, mountRoot, restic, retention, nil).Run(context.Background())
	if err != nil || first.CommitSHA256 != second.CommitSHA256 {
		t.Fatalf("idempotent retention result=%#v err=%v", second, err)
	}
	paths := mustPaths(t, mountRoot)
	data, err := os.ReadFile(filepath.Join(paths.Maintenance, "retention-"+head.CommitID+".json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.ParseRetentionMaintenance(data); err != nil {
		t.Fatalf("published maintenance record: %v", err)
	}
}

func TestCommittedResultsCarryCanonicalCommitAndHEADVerificationProof(t *testing.T) {
	mountRoot := t.TempDir()
	restic := &fakeRestic{repositoryID: testRepositoryID, snapshots: make(map[string]Snapshot)}
	if _, err := mustEngine(t, mountRoot, restic, initializeRequest(testPipelineOne), nil).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	tags, err := repository.SnapshotTags(testSource(), testPipelineOne)
	if err != nil {
		t.Fatal(err)
	}
	restic.snapshots[testSnapshotOne] = Snapshot{ID: testSnapshotOne, Tags: tags}
	verifiedAt := repository.Timestamp("2026-08-02T13:07:00Z")
	first := commitRequest(testPipelineOne, testSnapshotOne, ExpectedHEAD{})
	first.Commit.Verification = repository.CommitVerification{Status: repository.VerificationSucceeded, CompletedAt: &verifiedAt}
	firstResult, err := mustEngine(t, mountRoot, restic, first, nil).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if firstResult.BackupPipelineID != testPipelineOne || firstResult.AcceptanceMode != repository.AcceptancePipelinePolicy ||
		firstResult.SnapshotIdentityVersion != repository.SnapshotIdentityTypedV1 || firstResult.VerificationStatus != repository.VerificationSucceeded ||
		firstResult.VerificationCompletedAt != string(verifiedAt) || firstResult.LatestSuccessfulVerificationCommitID != testPipelineOne ||
		firstResult.LatestSuccessfulVerificationCompletedAt != string(verifiedAt) {
		t.Fatalf("verified commit result omitted canonical proof: %#v", firstResult)
	}

	tags, err = repository.SnapshotTags(testSource(), testPipelineTwo)
	if err != nil {
		t.Fatal(err)
	}
	restic.snapshots[testSnapshotTwo] = Snapshot{ID: testSnapshotTwo, Tags: tags}
	head := readHEAD(t, mustPaths(t, mountRoot).HEAD)
	second := commitRequest(testPipelineTwo, testSnapshotTwo, ExpectedHEAD{Generation: head.Generation, CommitID: &head.CommitID, CommitSHA256: &head.CommitSHA256})
	second.Commit.Verification = repository.CommitVerification{Status: repository.VerificationNotRequired}
	secondResult, err := mustEngine(t, mountRoot, restic, second, nil).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if secondResult.VerificationStatus != repository.VerificationNotRequired || secondResult.VerificationCompletedAt != "" ||
		secondResult.LatestSuccessfulVerificationCommitID != testPipelineOne || secondResult.LatestSuccessfulVerificationCompletedAt != string(verifiedAt) {
		t.Fatalf("not-required commit did not carry forward validated HEAD verification: %#v", secondResult)
	}

	inspect := initializeRequest(testPipelineTwo)
	inspect.Operation, inspect.CreatedAt = OperationInspect, nil
	inspected, err := mustEngine(t, mountRoot, restic, inspect, nil).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if inspected.BackupPipelineID != secondResult.BackupPipelineID || inspected.LatestSuccessfulVerificationCommitID != testPipelineOne || inspected.LatestSuccessfulVerificationCompletedAt != string(verifiedAt) {
		t.Fatalf("inspection did not carry selected commit and HEAD proof: %#v", inspected)
	}
}

func TestNewRejectsRepositoryPathSymlink(t *testing.T) {
	mountRoot := t.TempDir()
	paths := mustPaths(t, mountRoot)
	if err := os.MkdirAll(filepath.Dir(paths.SourceRoot), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), paths.SourceRoot); err != nil {
		t.Fatal(err)
	}
	_, err := New(Config{
		MountRoot: mountRoot, Request: initializeRequest(testPipelineOne), JobName: "repository-state-job",
		JobUID: testJobUID, Restic: &fakeRestic{repositoryID: testRepositoryID},
	})
	if err == nil {
		t.Fatal("New() accepted a symlink in the repository path")
	}
}

func initializedCommittedFixture(t *testing.T) (string, *fakeRestic, repository.HEAD) {
	t.Helper()
	mountRoot := t.TempDir()
	restic := &fakeRestic{repositoryID: testRepositoryID, snapshots: make(map[string]Snapshot)}
	if _, err := mustEngine(t, mountRoot, restic, initializeRequest(testPipelineOne), nil).Run(context.Background()); err != nil {
		t.Fatalf("initialize fixture: %v", err)
	}
	tags, err := repository.SnapshotTags(testSource(), testPipelineOne)
	if err != nil {
		t.Fatal(err)
	}
	restic.snapshots[testSnapshotOne] = Snapshot{ID: testSnapshotOne, Tags: tags}
	first := commitRequest(testPipelineOne, testSnapshotOne, ExpectedHEAD{Generation: 0})
	if _, err := mustEngine(t, mountRoot, restic, first, nil).Run(context.Background()); err != nil {
		t.Fatalf("commit fixture: %v", err)
	}
	tags, err = repository.SnapshotTags(testSource(), testPipelineTwo)
	if err != nil {
		t.Fatal(err)
	}
	restic.snapshots[testSnapshotTwo] = Snapshot{ID: testSnapshotTwo, Tags: tags}
	return mountRoot, restic, readHEAD(t, mustPaths(t, mountRoot).HEAD)
}

func initializeRequest(pipelineID string) Request {
	createdAt := repository.Timestamp("2026-08-02T12:00:00Z")
	return Request{
		Version: RequestVersion, Operation: OperationInitialize, RepositoryScope: testSource().Scope,
		Namespace: testSource().Namespace, PVC: testSource().PVC, Layout: repository.LayoutV2,
		PipelineID: pipelineID, CreatedAt: &createdAt,
	}
}

func commitRequest(pipelineID, snapshotID string, expected ExpectedHEAD) Request {
	backupCompletedAt := repository.Timestamp("2026-08-02T13:05:00Z")
	verificationCompletedAt := repository.Timestamp("2026-08-02T13:07:00Z")
	acceptedAt := repository.Timestamp("2026-08-02T13:08:00Z")
	commit := repository.Commit{
		Version: repository.RecordVersion, RepositoryScope: testSource().Scope,
		Namespace: testSource().Namespace, PVC: testSource().PVC, CommitID: pipelineID,
		BackupPipelineID: &pipelineID, AcceptanceMode: repository.AcceptancePipelinePolicy,
		SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1, SnapshotID: snapshotID,
		BackupCompletedAt: backupCompletedAt, AcceptedAt: acceptedAt,
		Verification: repository.CommitVerification{Status: repository.VerificationSucceeded, CompletedAt: &verificationCompletedAt},
	}
	return Request{
		Version: RequestVersion, Operation: OperationCommit, RepositoryScope: testSource().Scope,
		Namespace: testSource().Namespace, PVC: testSource().PVC, Layout: repository.LayoutV2,
		PipelineID: pipelineID, Commit: &commit, ExpectedHEAD: &expected,
	}
}

func testSource() repository.Source {
	return repository.Source{Scope: "homelab-primary", Namespace: "apps", PVC: "postgres-data"}
}

func mustEngine(t *testing.T, mountRoot string, restic Restic, request Request, fault FaultInjector) *Engine {
	t.Helper()
	engine, err := New(Config{
		MountRoot: mountRoot, Request: request, JobName: "repository-state-job", JobUID: testJobUID,
		Now: func() time.Time { return time.Date(2026, 8, 2, 14, 0, 0, 0, time.UTC) }, Restic: restic, Fault: fault,
	})
	if err != nil {
		t.Fatalf("New(): %v", err)
	}
	return engine
}

func mustPaths(t *testing.T, mountRoot string) repository.Paths {
	t.Helper()
	paths, err := repository.Resolve(mountRoot, testSource(), repository.LayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	return paths
}

func failAt(want FaultPoint) FaultInjector {
	return func(actual FaultPoint) error {
		if actual == want {
			return errors.New("injected fault at " + string(want))
		}
		return nil
	}
}

func repairWriterLock(t *testing.T, paths repository.Paths) {
	t.Helper()
	if err := os.Remove(filepath.Join(paths.WriterLock, "lock.json")); err != nil {
		t.Fatalf("remove lock record: %v", err)
	}
	if err := os.Remove(paths.WriterLock); err != nil {
		t.Fatalf("remove lock directory: %v", err)
	}
}

func readHEAD(t *testing.T, path string) repository.HEAD {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	head, err := repository.ParseHEAD(data)
	if err != nil {
		t.Fatal(err)
	}
	return head
}

func assertPathExists(t *testing.T, path string, want bool) {
	t.Helper()
	_, err := os.Lstat(path)
	if want && err != nil {
		t.Fatalf("expected %s to exist: %v", path, err)
	}
	if !want && !os.IsNotExist(err) {
		t.Fatalf("expected %s not to exist, stat error: %v", path, err)
	}
}
