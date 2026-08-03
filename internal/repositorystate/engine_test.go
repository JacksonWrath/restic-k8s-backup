package repositorystate

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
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
	repositoryID   string
	initialized    bool
	snapshots      map[string]Snapshot
	retentionPlan  []RetentionGroup
	retentionErr   error
	retentionCalls int
	forgetCalls    [][]string
	forgetErr      error
	pruneCalls     int
	pruneErr       error
	filteredSet    bool
	filtered       []Snapshot
}

func (f *fakeRestic) Forget(_ context.Context, _ string, snapshotIDs []string) error {
	f.forgetCalls = append(f.forgetCalls, append([]string(nil), snapshotIDs...))
	if f.forgetErr != nil {
		return f.forgetErr
	}
	for _, snapshotID := range snapshotIDs {
		delete(f.snapshots, snapshotID)
	}
	return nil
}

func (f *fakeRestic) Prune(_ context.Context, _ string) error {
	f.pruneCalls++
	return f.pruneErr
}

func (f *fakeRestic) RetentionPlan(_ context.Context, _ string, _ repository.RetentionPolicy, _ []string) ([]RetentionGroup, error) {
	f.retentionCalls++
	if f.retentionErr != nil {
		return nil, f.retentionErr
	}
	return f.retentionPlan, nil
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

func (f *fakeRestic) SnapshotsByTags(_ context.Context, _ string, _ []string) ([]Snapshot, error) {
	if f.filteredSet {
		return append([]Snapshot(nil), f.filtered...), nil
	}
	result := make([]Snapshot, 0)
	for _, group := range f.retentionPlan {
		result = append(result, group.Keep...)
		result = append(result, group.Remove...)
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

	restic.retentionPlan = validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
	retention := retentionRequest(head, testPipelineTwo, 1, nil)
	first, err := mustEngine(t, mountRoot, restic, retention, nil).Run(context.Background())
	if err != nil || first.RepositoryStatus != StatusRetentionSucceeded || first.IntentSHA256 == "" || first.MaintenanceAttempt != 1 {
		t.Fatalf("retention result=%#v err=%v", first, err)
	}
	second, err := mustEngine(t, mountRoot, restic, retention, nil).Run(context.Background())
	if err != nil || first.IntentSHA256 != second.IntentSHA256 || restic.retentionCalls != 1 {
		t.Fatalf("idempotent retention result=%#v err=%v", second, err)
	}
	paths := mustPaths(t, mountRoot)
	intentPath, _ := paths.RetentionIntent(repository.MaintenanceID(testPipelineTwo), 1)
	data, err := os.ReadFile(intentPath)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := repository.ParseRetentionIntent(data)
	if err != nil {
		t.Fatalf("published maintenance intent: %v", err)
	}
	if intent.MaintenanceID != repository.MaintenanceID(testPipelineTwo) || restic.pruneCalls != 1 {
		t.Fatalf("published intent=%#v pruneCalls=%d", intent, restic.pruneCalls)
	}
}

func TestRetentionAttemptOrderingAndExplicitNewMaintenanceID(t *testing.T) {
	mountRoot, restic, head := initializedCommittedFixture(t)
	restic.retentionPlan = validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
	restic.pruneErr = errors.New("caught failure")
	firstRequest := retentionRequest(head, testPipelineTwo, 1, nil)
	engine := mustEngine(t, mountRoot, restic, firstRequest, nil)
	first, err := engine.Run(context.Background())
	if err != nil || first.RepositoryStatus != StatusRetentionFailed {
		t.Fatalf("attempt 1 result=%#v err=%v", first, err)
	}
	resultData, err := os.ReadFile(mustRetentionPath(t, mustPaths(t, mountRoot), testPipelineTwo, 1, false))
	if err != nil {
		t.Fatal(err)
	}
	failed, err := repository.ParseRetentionResult(resultData)
	if err != nil {
		t.Fatal(err)
	}
	priorHash, err := repository.HashRetentionResult(failed)
	if err != nil {
		t.Fatal(err)
	}
	wrongHash := strings.Repeat("0", 64)
	if _, err := mustEngine(t, mountRoot, restic, retentionRequest(head, testPipelineTwo, 2, &wrongHash), nil).Run(context.Background()); err == nil {
		t.Fatal("attempt 2 accepted a contradictory prior result hash")
	}
	secondRequest := retentionRequest(head, testPipelineTwo, 2, &priorHash)
	changedPolicy := secondRequest
	changedRetention := *secondRequest.Retention
	changedPolicy.Retention = &changedRetention
	changedPolicy.Retention.Policy.KeepDaily++
	if _, err := mustEngine(t, mountRoot, restic, changedPolicy, nil).Run(context.Background()); err == nil {
		t.Fatal("attempt 2 accepted a changed policy")
	}
	assertPathExists(t, mustRetentionPath(t, mustPaths(t, mountRoot), testPipelineTwo, 2, true), false)
	restic.pruneErr = nil
	second, err := mustEngine(t, mountRoot, restic, secondRequest, nil).Run(context.Background())
	if err != nil || second.RepositoryStatus != StatusRetentionSucceeded || second.MaintenanceAttempt != 2 {
		t.Fatalf("attempt 2 result=%#v err=%v", second, err)
	}
	newMaintenanceID := "20260802t150000.000000000z-1111111111111111"
	newRequest := retentionRequest(head, newMaintenanceID, 1, nil)
	newResult, err := mustEngine(t, mountRoot, restic, newRequest, nil).Run(context.Background())
	if err != nil || newResult.MaintenanceID != repository.MaintenanceID(newMaintenanceID) {
		t.Fatalf("explicit new maintenance action result=%#v err=%v", newResult, err)
	}
	if _, err := os.Stat(mustRetentionPath(t, mustPaths(t, mountRoot), testPipelineTwo, 1, false)); err != nil {
		t.Fatalf("prior audit result changed or disappeared: %v", err)
	}
}

func TestRetentionExecutesOneExactForgetThenSeparatePrune(t *testing.T) {
	mountRoot, restic, head := initializedCommittedFixture(t)
	removeTags, err := repository.SnapshotTags(testSource(), testPipelineTwo)
	if err != nil {
		t.Fatal(err)
	}
	restic.snapshots[testSnapshotTwo] = Snapshot{ID: testSnapshotTwo, Tags: removeTags}
	restic.retentionPlan = validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)

	result, err := mustEngine(t, mountRoot, restic, retentionRequest(head, testPipelineTwo, 1, nil), nil).Run(context.Background())
	if err != nil || result.RepositoryStatus != StatusRetentionSucceeded {
		t.Fatalf("retention result=%#v err=%v", result, err)
	}
	if len(restic.forgetCalls) != 1 || len(restic.forgetCalls[0]) != 1 || restic.forgetCalls[0][0] != testSnapshotTwo {
		t.Fatalf("forget calls = %#v, want one exact full-ID invocation", restic.forgetCalls)
	}
	if restic.pruneCalls != 1 {
		t.Fatalf("prune calls = %d, want 1", restic.pruneCalls)
	}
	if _, found := restic.snapshots[head.SnapshotID]; !found {
		t.Fatal("retention removed exact HEAD snapshot")
	}
}

func TestRetentionEmptyRemovalStillPrunes(t *testing.T) {
	mountRoot, restic, head := initializedCommittedFixture(t)
	keepTags, err := repository.SnapshotTags(testSource(), testPipelineOne)
	if err != nil {
		t.Fatal(err)
	}
	restic.retentionPlan = []RetentionGroup{{Keep: []Snapshot{{ID: head.SnapshotID, Tags: keepTags}}, Remove: []Snapshot{}}}

	result, err := mustEngine(t, mountRoot, restic, retentionRequest(head, testPipelineTwo, 1, nil), nil).Run(context.Background())
	if err != nil || result.RepositoryStatus != StatusRetentionSucceeded {
		t.Fatalf("retention result=%#v err=%v", result, err)
	}
	if len(restic.forgetCalls) != 0 || restic.pruneCalls != 1 {
		t.Fatalf("empty removal executed forget=%#v prune=%d", restic.forgetCalls, restic.pruneCalls)
	}
}

func TestRetentionCaughtDestructiveFailurePublishesTerminalFailure(t *testing.T) {
	mountRoot, restic, head := initializedCommittedFixture(t)
	removeTags, err := repository.SnapshotTags(testSource(), testPipelineTwo)
	if err != nil {
		t.Fatal(err)
	}
	restic.snapshots[testSnapshotTwo] = Snapshot{ID: testSnapshotTwo, Tags: removeTags}
	restic.retentionPlan = validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
	restic.forgetErr = errors.New("forget failed\nwith control")

	request := retentionRequest(head, testPipelineTwo, 1, nil)
	result, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background())
	if err != nil || result.RepositoryStatus != StatusRetentionFailed || result.RetentionError == "" {
		t.Fatalf("retention result=%#v err=%v", result, err)
	}
	if strings.ContainsAny(result.RetentionError, "\r\n\t") {
		t.Fatalf("retention error is not bounded printable text: %q", result.RetentionError)
	}
	if restic.pruneCalls != 0 {
		t.Fatalf("prune ran after forget failure: %d", restic.pruneCalls)
	}
	assertPathExists(t, mustRetentionPath(t, mustPaths(t, mountRoot), testPipelineTwo, 1, false), true)
	assertPathExists(t, mustPaths(t, mountRoot).WriterLock, false)

	replayed, replayErr := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background())
	if replayErr != nil || replayed.IntentSHA256 != result.IntentSHA256 || len(restic.forgetCalls) != 1 {
		t.Fatalf("terminal replay result=%#v err=%v forgetCalls=%#v", replayed, replayErr, restic.forgetCalls)
	}
}

func TestExplicitRetentionDiscoverySelectsExactlyOneActionableLedger(t *testing.T) {
	mountRoot, restic, head := initializedCommittedFixture(t)
	restic.retentionPlan = validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
	restic.pruneErr = errors.New("attempt one failed")
	failed, err := mustEngine(t, mountRoot, restic, retentionRequest(head, testPipelineTwo, 1, nil), nil).Run(context.Background())
	if err != nil || failed.RepositoryStatus != StatusRetentionFailed {
		t.Fatalf("failed retention result=%#v err=%v", failed, err)
	}
	discoveryID := "20260802t150000.000000000z-1111111111111111"
	discovery := initializeRequest(discoveryID)
	discovery.Operation, discovery.CreatedAt = OperationRetentionDiscover, nil
	result, err := mustEngine(t, mountRoot, restic, discovery, nil).Run(context.Background())
	if err != nil || result.RepositoryStatus != StatusCommitted || result.MaintenanceState != MaintenanceTerminalFailed {
		t.Fatalf("retention discovery result=%#v err=%v", result, err)
	}
	if result.MaintenanceID != repository.MaintenanceID(testPipelineTwo) || result.MaintenanceAttempt != 1 || result.RetentionResultSHA256 == "" {
		t.Fatalf("retention discovery lost actionable identity: %#v", result)
	}
}

func TestExplicitRetentionDiscoveryRejectsMultipleActionableLedgers(t *testing.T) {
	mountRoot, restic, head := initializedCommittedFixture(t)
	restic.retentionPlan = validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
	restic.pruneErr = errors.New("attempt one failed")
	if _, err := mustEngine(t, mountRoot, restic, retentionRequest(head, testPipelineTwo, 1, nil), nil).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	secondAction := "20260802t150000.000000000z-1111111111111111"
	if _, err := mustEngine(t, mountRoot, restic, retentionRequest(head, secondAction, 1, nil), nil).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	discovery := initializeRequest("20260802t160000.000000000z-2222222222222222")
	discovery.Operation, discovery.CreatedAt = OperationRetentionDiscover, nil
	result, err := mustEngine(t, mountRoot, restic, discovery, nil).Run(context.Background())
	if err == nil || result.RepositoryStatus != StatusRetentionContradictory || result.Outcome != "needs-attention" {
		t.Fatalf("multiple-action discovery result=%#v err=%v", result, err)
	}
}

func TestRetentionPublicationCrashBoundaries(t *testing.T) {
	for _, point := range []FaultPoint{FaultBeforeIntentPublish, FaultAfterIntentPublish, FaultDuringIntentReadback} {
		t.Run(string(point), func(t *testing.T) {
			mountRoot, restic, head := initializedCommittedFixture(t)
			restic.retentionPlan = validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
			request := retentionRequest(head, testPipelineTwo, 1, nil)
			if _, err := mustEngine(t, mountRoot, restic, request, failAt(point)).Run(context.Background()); err == nil {
				t.Fatalf("retention succeeded at injected fault %q", point)
			}
			path := mustRetentionPath(t, mustPaths(t, mountRoot), testPipelineTwo, 1, true)
			assertPathExists(t, path, point != FaultBeforeIntentPublish)
			repairWriterLock(t, mustPaths(t, mountRoot))
			resumed, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background())
			if err != nil || resumed.RepositoryStatus != StatusRetentionSucceeded {
				t.Fatalf("resume result=%#v err=%v", resumed, err)
			}
		})
	}
}

func TestRetentionRejectsUncertainPlansBeforeIntent(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*fakeRestic, repository.HEAD)
	}{
		{name: "restic error", mutate: func(restic *fakeRestic, _ repository.HEAD) { restic.retentionErr = errors.New("dry-run failed") }},
		{name: "unexpected groups", mutate: func(restic *fakeRestic, head repository.HEAD) {
			restic.retentionPlan = append(validRetentionPlan(t, head.SnapshotID, testSnapshotTwo), RetentionGroup{})
		}},
		{name: "duplicate snapshot", mutate: func(restic *fakeRestic, head repository.HEAD) {
			plan := validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
			plan[0].Remove[0] = plan[0].Keep[0]
			restic.retentionPlan = plan
		}},
		{name: "removes HEAD", mutate: func(restic *fakeRestic, head repository.HEAD) {
			restic.retentionPlan = validRetentionPlan(t, testSnapshotTwo, head.SnapshotID)
		}},
		{name: "mixed source", mutate: func(restic *fakeRestic, head repository.HEAD) {
			plan := validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
			plan[0].Remove[0].Tags[3] = "pvc:other"
			restic.retentionPlan = plan
		}},
		{name: "unaccounted typed snapshot", mutate: func(restic *fakeRestic, head repository.HEAD) {
			restic.retentionPlan = validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
			extraID := strings.Repeat("d", 64)
			extraTags, err := repository.SnapshotTags(testSource(), "20260802t150000.000000000z-1111111111111111")
			if err != nil {
				t.Fatal(err)
			}
			restic.filteredSet = true
			restic.filtered = append([]Snapshot{{ID: extraID, Tags: extraTags}}, restic.retentionPlan[0].Keep...)
			restic.filtered = append(restic.filtered, restic.retentionPlan[0].Remove...)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mountRoot, restic, head := initializedCommittedFixture(t)
			test.mutate(restic, head)
			result, err := mustEngine(t, mountRoot, restic, retentionRequest(head, testPipelineTwo, 1, nil), nil).Run(context.Background())
			if err != nil || result.RepositoryStatus != StatusRetentionPlanRejected || result.Outcome != "needs-attention" {
				t.Fatalf("rejected plan result=%#v err=%v", result, err)
			}
			assertPathExists(t, mustRetentionPath(t, mustPaths(t, mountRoot), testPipelineTwo, 1, true), false)
			assertPathExists(t, mustPaths(t, mountRoot).WriterLock, false)
		})
	}
}

func TestRetentionResultPublicationCrashBoundaries(t *testing.T) {
	for _, point := range []FaultPoint{FaultBeforeResultPublish, FaultAfterResultPublish, FaultDuringResultReadback} {
		t.Run(string(point), func(t *testing.T) {
			mountRoot, restic, head := initializedCommittedFixture(t)
			restic.retentionPlan = validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
			request := retentionRequest(head, testPipelineTwo, 1, nil)
			if _, err := mustEngine(t, mountRoot, restic, request, failAt(point)).Run(context.Background()); err == nil {
				t.Fatalf("retention succeeded at injected fault %q", point)
			}
			resultPath := mustRetentionPath(t, mustPaths(t, mountRoot), testPipelineTwo, 1, false)
			assertPathExists(t, resultPath, point != FaultBeforeResultPublish)
			if point == FaultBeforeResultPublish {
				repairWriterLock(t, mustPaths(t, mountRoot))
			}
			terminal, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background())
			if err != nil || terminal.RepositoryStatus != StatusRetentionSucceeded {
				t.Fatalf("terminal result=%#v err=%v", terminal, err)
			}
		})
	}
}

func TestRetentionLedgerRejectsUnexpectedFilesAndSymlinks(t *testing.T) {
	t.Run("unexpected file", func(t *testing.T) {
		mountRoot, restic, head := initializedCommittedFixture(t)
		restic.retentionPlan = validRetentionPlan(t, head.SnapshotID, testSnapshotTwo)
		request := retentionRequest(head, testPipelineTwo, 1, nil)
		if _, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		directory, _ := mustPaths(t, mountRoot).RetentionDirectory(repository.MaintenanceID(testPipelineTwo))
		if err := os.WriteFile(filepath.Join(directory, "unexpected.json"), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := mustEngine(t, mountRoot, restic, request, nil).Run(context.Background()); err == nil {
			t.Fatal("ledger accepted unexpected file")
		}
	})
	t.Run("symlink directory", func(t *testing.T) {
		mountRoot, restic, head := initializedCommittedFixture(t)
		paths := mustPaths(t, mountRoot)
		directory, _ := paths.RetentionDirectory(repository.MaintenanceID(testPipelineTwo))
		if err := os.MkdirAll(filepath.Dir(directory), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(t.TempDir(), directory); err != nil {
			t.Fatal(err)
		}
		if _, err := mustEngine(t, mountRoot, restic, retentionRequest(head, testPipelineTwo, 1, nil), nil).Run(context.Background()); err == nil {
			t.Fatal("ledger accepted symlink directory")
		}
	})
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

func retentionRequest(head repository.HEAD, maintenanceID string, attempt int, priorHash *string) Request {
	return Request{
		Version: RequestVersion, Operation: OperationRetention, RepositoryScope: testSource().Scope,
		Namespace: testSource().Namespace, PVC: testSource().PVC, Layout: repository.LayoutV2,
		PipelineID: maintenanceID,
		Retention: &RetentionInput{
			MaintenanceID: repository.MaintenanceID(maintenanceID), Attempt: attempt,
			StartedAt: repository.Timestamp("2026-08-02T14:00:00Z"), RepositoryID: testRepositoryID,
			HEADGeneration: head.Generation, CommitID: head.CommitID, CommitSHA256: head.CommitSHA256,
			SnapshotID: head.SnapshotID, Policy: repository.RetentionPolicy{KeepDaily: 7, KeepWeekly: 4},
			PriorAttemptResultSHA256: priorHash,
		},
	}
}

func validRetentionPlan(t *testing.T, keptID, removedID string) []RetentionGroup {
	t.Helper()
	keptPipeline := testPipelineOne
	if keptID == testSnapshotTwo {
		keptPipeline = testPipelineTwo
	}
	removedPipeline := testPipelineOne
	if removedID == testSnapshotTwo {
		removedPipeline = testPipelineTwo
	}
	keptTags, err := repository.SnapshotTags(testSource(), keptPipeline)
	if err != nil {
		t.Fatal(err)
	}
	removedTags, err := repository.SnapshotTags(testSource(), removedPipeline)
	if err != nil {
		t.Fatal(err)
	}
	return []RetentionGroup{{
		Keep:   []Snapshot{{ID: keptID, Tags: keptTags}},
		Remove: []Snapshot{{ID: removedID, Tags: removedTags}},
	}}
}

func mustRetentionPath(t *testing.T, paths repository.Paths, maintenanceID string, attempt int, intent bool) string {
	t.Helper()
	var path string
	var err error
	if intent {
		path, err = paths.RetentionIntent(repository.MaintenanceID(maintenanceID), attempt)
	} else {
		path, err = paths.RetentionResult(repository.MaintenanceID(maintenanceID), attempt)
	}
	if err != nil {
		t.Fatal(err)
	}
	return path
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
