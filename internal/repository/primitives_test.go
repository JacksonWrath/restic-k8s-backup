package repository

import (
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

const primitiveRunID = "20260804t120000.000000000z-0123456789abcdef"

var primitiveRef = RepositoryRef{ClusterName: "homelab", Namespace: "apps", PVC: "postgres-data"}

func TestRepositoryRootUsesDirectCanonicalPVCLayout(t *testing.T) {
	t.Parallel()

	root, err := primitiveRef.Root("/mnt/restic")
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join("/mnt/restic", "homelab", "apps", "postgres-data"); root != want {
		t.Fatalf("repository root = %q, want %q", root, want)
	}

	left, err := (RepositoryRef{ClusterName: "homelab", Namespace: "a-b", PVC: "c"}).Root("/mnt/restic")
	if err != nil {
		t.Fatal(err)
	}
	right, err := (RepositoryRef{ClusterName: "homelab", Namespace: "a", PVC: "b-c"}).Root("/mnt/restic")
	if err != nil {
		t.Fatal(err)
	}
	if left == right {
		t.Fatalf("repository roots collided at %q", left)
	}
}

func TestRepositoryRootRejectsTraversalAndNonCanonicalComponents(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name string
		root string
		ref  RepositoryRef
	}{
		{name: "relative root", root: "repository", ref: primitiveRef},
		{name: "unclean root", root: "/mnt/restic/../escape", ref: primitiveRef},
		{name: "cluster traversal", root: "/mnt/restic", ref: RepositoryRef{ClusterName: "..", Namespace: "apps", PVC: "data"}},
		{name: "namespace traversal", root: "/mnt/restic", ref: RepositoryRef{ClusterName: "homelab", Namespace: "../apps", PVC: "data"}},
		{name: "PVC traversal", root: "/mnt/restic", ref: RepositoryRef{ClusterName: "homelab", Namespace: "apps", PVC: "data/.."}},
		{name: "uppercase", root: "/mnt/restic", ref: RepositoryRef{ClusterName: "HomeLab", Namespace: "apps", PVC: "data"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := test.ref.Root(test.root); err == nil {
				t.Fatal("Root unexpectedly succeeded")
			}
		})
	}
}

func TestSnapshotTagsRoundTripAndRejectContradictions(t *testing.T) {
	t.Parallel()

	runID := mustRunID(t, primitiveRunID)
	tags, err := BuildSnapshotTags(primitiveRef, runID, true, true)
	if err != nil {
		t.Fatal(err)
	}
	values := tags.Values()
	if want := []string{"cluster:homelab", "namespace:apps", "pvc:postgres-data", "run:" + primitiveRunID, BackupCompleteTag, VerifiedTag}; !reflect.DeepEqual(values, want) {
		t.Fatalf("tags = %#v, want %#v", values, want)
	}
	parsed, err := ParseSnapshotTags([]string{VerifiedTag, values[3], values[0], BackupCompleteTag, values[2], values[1]})
	if err != nil {
		t.Fatal(err)
	}
	if parsed != tags {
		t.Fatalf("parsed tags = %#v, want %#v", parsed, tags)
	}

	for _, values := range [][]string{
		{"cluster:homelab", "namespace:apps", "pvc:postgres-data", "run:" + primitiveRunID, "cluster:other"},
		{"cluster:homelab", "namespace:apps", "pvc:postgres-data", "run:" + primitiveRunID, "run:" + primitiveRunID},
		{"cluster:", "cluster:homelab", "namespace:apps", "pvc:postgres-data", "run:" + primitiveRunID},
		{"cluster:homelab", "namespace:", "namespace:apps", "pvc:postgres-data", "run:" + primitiveRunID},
		{"cluster:homelab", "namespace:apps", "pvc:", "pvc:postgres-data", "run:" + primitiveRunID},
		{"cluster:homelab", "namespace:apps", "pvc:postgres-data", "run:too-short"},
		{"cluster:homelab", "namespace:apps", "pvc:postgres-data", "run:" + primitiveRunID, VerifiedTag},
		{"cluster:homelab", "namespace:apps", "pvc:postgres-data", "run:" + primitiveRunID, "scope:legacy"},
	} {
		if _, err := ParseSnapshotTags(values); err == nil {
			t.Fatalf("ParseSnapshotTags(%#v) unexpectedly succeeded", values)
		}
	}
}

func TestSnapshotSelectionUsesExactRunAndCurrentTagReplacementID(t *testing.T) {
	t.Parallel()
	runID := mustRunID(t, primitiveRunID)
	completed, err := BuildSnapshotTags(primitiveRef, runID, true, false)
	if err != nil {
		t.Fatal(err)
	}
	currentID := strings.Repeat("b", run.FullSnapshotIDLength)
	snapshot := Snapshot{ID: currentID, Time: time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC), Tags: completed.Values()}
	found, err := FindSnapshotByRun([]Snapshot{snapshot}, primitiveRef, runID)
	if err != nil {
		t.Fatal(err)
	}
	if found.ID != currentID {
		t.Fatalf("run lookup ID = %q, want tag-replacement ID %q", found.ID, currentID)
	}

	duplicate := snapshot
	duplicate.ID = strings.Repeat("c", run.FullSnapshotIDLength)
	if _, err := FindSnapshotByRun([]Snapshot{snapshot, duplicate}, primitiveRef, runID); !errors.Is(err, ErrAmbiguousSnapshot) {
		t.Fatalf("duplicate run lookup error = %v, want ErrAmbiguousSnapshot", err)
	}
}

func TestNewestCompleteAndAbandonedCandidateSelection(t *testing.T) {
	t.Parallel()
	firstRun := mustRunID(t, primitiveRunID)
	secondRun := mustRunID(t, "20260804t130000.000000000z-fedcba9876543210")
	thirdRun := mustRunID(t, "20260804t140000.000000000z-1111111111111111")
	complete, _ := BuildSnapshotTags(primitiveRef, firstRun, true, false)
	oldComplete := Snapshot{ID: strings.Repeat("a", run.FullSnapshotIDLength), Time: time.Date(2026, 8, 4, 11, 0, 0, 0, time.UTC), Tags: complete.Values()}
	newComplete := oldComplete
	newComplete.ID = strings.Repeat("b", run.FullSnapshotIDLength)
	newComplete.Time = time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	incompleteOld, _ := BuildSnapshotTags(primitiveRef, secondRun, false, false)
	incompleteActive, _ := BuildSnapshotTags(primitiveRef, thirdRun, false, false)
	candidate := Snapshot{ID: strings.Repeat("c", run.FullSnapshotIDLength), Time: time.Date(2026, 8, 4, 12, 30, 0, 0, time.UTC), Tags: incompleteOld.Values()}
	active := Snapshot{ID: strings.Repeat("d", run.FullSnapshotIDLength), Time: time.Date(2026, 8, 4, 12, 31, 0, 0, time.UTC), Tags: incompleteActive.Values()}
	snapshots := []Snapshot{oldComplete, candidate, active, newComplete}

	newest, err := NewestCompleteSnapshot(snapshots, primitiveRef)
	if err != nil {
		t.Fatal(err)
	}
	if newest.ID != newComplete.ID {
		t.Fatalf("newest complete = %q, want %q", newest.ID, newComplete.ID)
	}
	candidates, err := AbandonedCandidates(snapshots, primitiveRef, map[run.ID]struct{}{thirdRun: {}})
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].ID != candidate.ID {
		t.Fatalf("abandoned candidates = %#v, want only %q", candidates, candidate.ID)
	}
}

func TestNewestCompleteSnapshotOnlyRejectsMaximumTimeTie(t *testing.T) {
	t.Parallel()
	runID := mustRunID(t, primitiveRunID)
	complete, err := BuildSnapshotTags(primitiveRef, runID, true, false)
	if err != nil {
		t.Fatal(err)
	}
	oldTime := time.Date(2026, 8, 4, 11, 0, 0, 0, time.UTC)
	newTime := oldTime.Add(time.Hour)
	olderFirst := Snapshot{ID: strings.Repeat("a", run.FullSnapshotIDLength), Time: oldTime, Tags: complete.Values()}
	olderSecond := Snapshot{ID: strings.Repeat("b", run.FullSnapshotIDLength), Time: oldTime, Tags: complete.Values()}
	newest := Snapshot{ID: strings.Repeat("c", run.FullSnapshotIDLength), Time: newTime, Tags: complete.Values()}

	found, err := NewestCompleteSnapshot([]Snapshot{olderFirst, olderSecond, newest}, primitiveRef)
	if err != nil {
		t.Fatalf("older tie with unique newest = %v", err)
	}
	if found.ID != newest.ID {
		t.Fatalf("newest complete = %q, want %q", found.ID, newest.ID)
	}

	newestTie := newest
	newestTie.ID = strings.Repeat("d", run.FullSnapshotIDLength)
	if _, err := NewestCompleteSnapshot([]Snapshot{olderFirst, newest, newestTie}, primitiveRef); !errors.Is(err, ErrAmbiguousSnapshot) {
		t.Fatalf("newest tie error = %v, want ErrAmbiguousSnapshot", err)
	}
}

func TestValidateProjectOwnedSnapshotAndRetentionArguments(t *testing.T) {
	t.Parallel()
	runID := mustRunID(t, primitiveRunID)
	tags, err := BuildSnapshotTags(primitiveRef, runID, true, false)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := Snapshot{ID: strings.Repeat("a", run.FullSnapshotIDLength), Time: time.Now().UTC(), Tags: tags.Values()}
	if _, err := ValidateProjectOwnedSnapshot(snapshot, primitiveRef); err != nil {
		t.Fatal(err)
	}
	wrong := primitiveRef
	wrong.PVC = "other"
	if _, err := ValidateProjectOwnedSnapshot(snapshot, wrong); err == nil {
		t.Fatal("ValidateProjectOwnedSnapshot accepted another PVC")
	}

	policy, err := run.NewRetentionPolicy(7, 4)
	if err != nil {
		t.Fatal(err)
	}
	args, err := RetentionArguments(policy)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"--tag", BackupCompleteTag, "--group-by", "paths", "--keep-daily", "7", "--keep-weekly", "4"}; !reflect.DeepEqual(args, want) {
		t.Fatalf("retention args = %#v, want %#v", args, want)
	}
	if _, err := RetentionArguments(run.RetentionPolicy{}); err == nil {
		t.Fatal("RetentionArguments accepted unresolved policy")
	}
}

func mustRunID(t *testing.T, value string) run.ID {
	t.Helper()
	id, err := run.ParseID(value)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
