package repositorystate

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

func TestRestoreResolveLatestReturnsExactCommittedHEAD(t *testing.T) {
	mountRoot, restic, head := initializedCommittedFixture(t)
	result, err := mustEngine(t, mountRoot, restic, restoreResolveRequest(RestoreSelectorHEAD, "latest"), nil).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.RepositoryStatus != StatusRestoreResolved || result.Outcome != pipeline.OutcomeSucceeded ||
		result.RepositoryID != testRepositoryID || result.HEADGeneration != head.Generation ||
		result.CommitID != head.CommitID || result.CommitSHA256 != head.CommitSHA256 ||
		result.HEADSnapshotID != head.SnapshotID || result.SnapshotID != head.SnapshotID ||
		result.RestoreSelectorKind != RestoreSelectorHEAD || result.RequestedSelector != "latest" {
		t.Fatalf("resolved HEAD result = %#v", result)
	}
}

func TestRestoreResolveExplicitSelectorRequiresOneTypedFullMatch(t *testing.T) {
	mountRoot, restic, _ := initializedCommittedFixture(t)
	tags, err := repository.SnapshotTags(testSource(), testPipelineTwo)
	if err != nil {
		t.Fatal(err)
	}
	restic.filteredSet = true
	restic.filtered = []Snapshot{{ID: testSnapshotTwo, Tags: tags}}

	result, err := mustEngine(t, mountRoot, restic, restoreResolveRequest(RestoreSelectorExplicitSnapshot, "cccccccc"), nil).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.RepositoryStatus != StatusRestoreResolved || result.SnapshotID != testSnapshotTwo || result.HEADSnapshotID != testSnapshotOne {
		t.Fatalf("explicit selection result = %#v", result)
	}

	missing, err := mustEngine(t, mountRoot, restic, restoreResolveRequest(RestoreSelectorExplicitSnapshot, "dddd"), nil).Run(context.Background())
	if err != nil || missing.RepositoryStatus != StatusRestoreSnapshotMissing || missing.Outcome != pipeline.OutcomeNeedsAttention || missing.SnapshotID != "" {
		t.Fatalf("missing selection result=%#v err=%v", missing, err)
	}

	secondID := strings.Repeat("c", 63) + "d"
	restic.filtered = append(restic.filtered, Snapshot{ID: secondID, Tags: tags})
	ambiguous, err := mustEngine(t, mountRoot, restic, restoreResolveRequest(RestoreSelectorExplicitSnapshot, "cccccccc"), nil).Run(context.Background())
	if err != nil || ambiguous.RepositoryStatus != StatusRestoreSelectorAmbiguous || ambiguous.Outcome != pipeline.OutcomeNeedsAttention || ambiguous.SnapshotID != "" {
		t.Fatalf("ambiguous selection result=%#v err=%v", ambiguous, err)
	}
}

func TestRestoreResolveRejectsContradictoryTypedCandidate(t *testing.T) {
	mountRoot, restic, _ := initializedCommittedFixture(t)
	restic.filteredSet = true
	restic.filtered = []Snapshot{{ID: testSnapshotTwo, Tags: []string{
		repository.SnapshotIdentityTag, "scope:other", "namespace:apps", "pvc:postgres-data", "pipeline:" + testPipelineTwo,
	}}}
	result, err := mustEngine(t, mountRoot, restic, restoreResolveRequest(RestoreSelectorExplicitSnapshot, "cccc"), nil).Run(context.Background())
	if err == nil || result.RepositoryStatus != StatusContradictory || result.Outcome != pipeline.OutcomeNeedsAttention {
		t.Fatalf("contradictory selection result=%#v err=%v", result, err)
	}
}

func TestRestoreResolveRepositoryStateMatrix(t *testing.T) {
	t.Run("absent", func(t *testing.T) {
		result, err := mustEngine(t, t.TempDir(), &fakeRestic{}, restoreResolveRequest(RestoreSelectorHEAD, "latest"), nil).Run(context.Background())
		if err != nil || result.RepositoryStatus != StatusRepositoryMissing || result.Outcome != pipeline.OutcomeNoOp {
			t.Fatalf("absent result=%#v err=%v", result, err)
		}
	})
	t.Run("initialized", func(t *testing.T) {
		mountRoot := t.TempDir()
		restic := &fakeRestic{repositoryID: testRepositoryID, snapshots: make(map[string]Snapshot)}
		if _, err := mustEngine(t, mountRoot, restic, initializeRequest(testPipelineOne), nil).Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		result, err := mustEngine(t, mountRoot, restic, restoreResolveRequest(RestoreSelectorHEAD, "latest"), nil).Run(context.Background())
		if err != nil || result.RepositoryStatus != StatusRepositoryMissing || result.Outcome != pipeline.OutcomeNoOp {
			t.Fatalf("initialized result=%#v err=%v", result, err)
		}
	})
	t.Run("incomplete", func(t *testing.T) {
		mountRoot := t.TempDir()
		paths := mustPaths(t, mountRoot)
		if err := os.MkdirAll(paths.Repository, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(paths.Repository, "config"), []byte("incomplete"), 0o600); err != nil {
			t.Fatal(err)
		}
		result, err := mustEngine(t, mountRoot, &fakeRestic{}, restoreResolveRequest(RestoreSelectorHEAD, "latest"), nil).Run(context.Background())
		if err != nil || result.RepositoryStatus != StatusRepositoryStateMissing || result.Outcome != pipeline.OutcomeNeedsAttention {
			t.Fatalf("incomplete result=%#v err=%v", result, err)
		}
	})
}

func TestRestoreValidateRequiresUnchangedProofAndSelectedSnapshot(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		mountRoot, restic, _ := initializedCommittedFixture(t)
		resolved := mustResolve(t, mountRoot, restic, RestoreSelectorHEAD, "latest")
		result, err := mustEngine(t, mountRoot, restic, restoreValidateRequest(t, resolved, pipeline.OperationRestore), nil).Run(context.Background())
		if err != nil || result.RepositoryStatus != StatusRestoreValidated || result.Outcome != pipeline.OutcomeSucceeded || result.SnapshotID != resolved.SnapshotID {
			t.Fatalf("validate result=%#v err=%v", result, err)
		}
	})

	t.Run("HEAD changed", func(t *testing.T) {
		mountRoot, restic, head := initializedCommittedFixture(t)
		resolved := mustResolve(t, mountRoot, restic, RestoreSelectorHEAD, "latest")
		commit := commitRequest(testPipelineTwo, testSnapshotTwo, ExpectedHEAD{Generation: head.Generation, CommitID: &head.CommitID, CommitSHA256: &head.CommitSHA256})
		if _, err := mustEngine(t, mountRoot, restic, commit, nil).Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		result, err := mustEngine(t, mountRoot, restic, restoreValidateRequest(t, resolved, pipeline.OperationRestore), nil).Run(context.Background())
		if err != nil || result.RepositoryStatus != StatusRestoreValidationFailed || result.Outcome != pipeline.OutcomeNeedsAttention {
			t.Fatalf("changed HEAD result=%#v err=%v", result, err)
		}
	})

	t.Run("selected snapshot disappeared", func(t *testing.T) {
		mountRoot, restic, _ := initializedCommittedFixture(t)
		tags, err := repository.SnapshotTags(testSource(), testPipelineTwo)
		if err != nil {
			t.Fatal(err)
		}
		restic.filteredSet = true
		restic.filtered = []Snapshot{{ID: testSnapshotTwo, Tags: tags}}
		resolved := mustResolve(t, mountRoot, restic, RestoreSelectorExplicitSnapshot, "cccc")
		delete(restic.snapshots, testSnapshotTwo)
		result, err := mustEngine(t, mountRoot, restic, restoreValidateRequest(t, resolved, pipeline.OperationRestore), nil).Run(context.Background())
		if err != nil || result.RepositoryStatus != StatusRestoreValidationFailed || result.Outcome != pipeline.OutcomeNeedsAttention {
			t.Fatalf("missing selected snapshot result=%#v err=%v", result, err)
		}
	})
}

func mustResolve(t *testing.T, mountRoot string, restic *fakeRestic, kind RestoreSelectorKind, selector string) Result {
	t.Helper()
	result, err := mustEngine(t, mountRoot, restic, restoreResolveRequest(kind, selector), nil).Run(context.Background())
	if err != nil || result.RepositoryStatus != StatusRestoreResolved {
		t.Fatalf("resolve result=%#v err=%v", result, err)
	}
	return result
}

func restoreValidateRequest(t *testing.T, resolved Result, operation pipeline.Operation) Request {
	t.Helper()
	durable := RestoreRequest{
		Version: RestoreRequestVersion, RequestID: testPipelineTwo, Operation: operation,
		SelectorKind: resolved.RestoreSelectorKind, RequestedSelector: resolved.RequestedSelector,
		RepositoryScope: testSource().Scope, Namespace: testSource().Namespace, PVC: testSource().PVC,
		RepositoryID: resolved.RepositoryID, HEADGeneration: resolved.HEADGeneration, CommitID: resolved.CommitID,
		CommitSHA256: resolved.CommitSHA256, HEADSnapshotID: resolved.HEADSnapshotID, SnapshotID: resolved.SnapshotID,
	}
	canonical, err := MarshalRestoreRequest(durable)
	if err != nil {
		t.Fatal(err)
	}
	canonicalString := string(canonical)
	return Request{
		Version: RequestVersion, Operation: OperationRestoreValidate, RepositoryScope: testSource().Scope,
		Namespace: testSource().Namespace, PVC: testSource().PVC, Layout: repository.LayoutV2,
		PipelineID: durable.RequestID,
		Restore:    &RestoreInput{Operation: durable.Operation, SelectorKind: durable.SelectorKind, RequestedSelector: durable.RequestedSelector, CanonicalRequest: &canonicalString},
	}
}
