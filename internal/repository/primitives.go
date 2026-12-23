package repository

import (
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

const (
	clusterTagPrefix   = "cluster:"
	namespaceTagPrefix = "namespace:"
	pvcTagPrefix       = "pvc:"
	runTagPrefix       = "run:"

	BackupCompleteTag = "backup-complete"
	VerifiedTag       = "verified"
)

var (
	// ErrSnapshotNotFound means no project-owned snapshot has the requested
	// exact run identity.
	ErrSnapshotNotFound = errors.New("snapshot not found")
	// ErrAmbiguousSnapshot means more than one snapshot has an identity that
	// must be unique. Callers must not select one arbitrarily.
	ErrAmbiguousSnapshot = errors.New("ambiguous snapshot")
)

// RepositoryRef identifies one PVC's Restic repository. Its components are
// Kubernetes-compatible names, which makes them safe path components.
type RepositoryRef struct {
	ClusterName string
	Namespace   string
	PVC         string
}

// NewRepositoryRef validates the three components that make up the direct
// <cluster-name>/<namespace>/<pvc>/ repository layout.
func NewRepositoryRef(clusterName, namespace, pvc string) (RepositoryRef, error) {
	ref := RepositoryRef{ClusterName: clusterName, Namespace: namespace, PVC: pvc}
	if err := ref.Validate(); err != nil {
		return RepositoryRef{}, err
	}
	return ref, nil
}

func (ref RepositoryRef) Validate() error {
	if err := validateDNSLabel("cluster name", ref.ClusterName, MaxScopeLength); err != nil {
		return err
	}
	if err := validateDNSLabel("namespace", ref.Namespace, MaxNamespaceLength); err != nil {
		return err
	}
	if err := validateDNSSubdomain("PVC", ref.PVC, MaxPVCNameLength); err != nil {
		return err
	}
	return nil
}

// Root returns this PVC's canonical repository root below mountRoot. The
// caller supplies the NFS-backed PVC mount; no extra layout prefix is inserted.
func (ref RepositoryRef) Root(mountRoot string) (string, error) {
	if err := ref.Validate(); err != nil {
		return "", err
	}
	if mountRoot == "" || !filepath.IsAbs(mountRoot) || filepath.Clean(mountRoot) != mountRoot || strings.ContainsRune(mountRoot, '\x00') {
		return "", fmt.Errorf("mount root must be a non-empty canonical absolute path")
	}
	root := filepath.Join(mountRoot, ref.ClusterName, ref.Namespace, ref.PVC)
	relative, err := filepath.Rel(mountRoot, root)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("repository root %q escapes mount root %q", root, mountRoot)
	}
	return root, nil
}

// SnapshotTagSet is the complete frozen application tag vocabulary for a
// Restic snapshot. Values returns tags in the stable order used for creation.
type SnapshotTagSet struct {
	RepositoryRef
	RunID          run.ID
	BackupComplete bool
	Verified       bool
}

// BuildSnapshotTags constructs the exact application tag set. A verified
// snapshot is necessarily complete.
func BuildSnapshotTags(ref RepositoryRef, runID run.ID, backupComplete, verified bool) (SnapshotTagSet, error) {
	tags := SnapshotTagSet{RepositoryRef: ref, RunID: runID, BackupComplete: backupComplete, Verified: verified}
	if err := tags.Validate(); err != nil {
		return SnapshotTagSet{}, err
	}
	return tags, nil
}

func (tags SnapshotTagSet) Validate() error {
	if err := tags.RepositoryRef.Validate(); err != nil {
		return err
	}
	if err := tags.RunID.Validate(); err != nil {
		return err
	}
	if tags.Verified && !tags.BackupComplete {
		return fmt.Errorf("%q requires %q", VerifiedTag, BackupCompleteTag)
	}
	return nil
}

func (tags SnapshotTagSet) Values() []string {
	values := []string{
		clusterTagPrefix + tags.ClusterName,
		namespaceTagPrefix + tags.Namespace,
		pvcTagPrefix + tags.PVC,
		runTagPrefix + string(tags.RunID),
	}
	if tags.BackupComplete {
		values = append(values, BackupCompleteTag)
	}
	if tags.Verified {
		values = append(values, VerifiedTag)
	}
	return values
}

// ParseSnapshotTags accepts only the frozen application tag vocabulary. It
// rejects duplicate, unknown, malformed, and contradictory tags so a caller
// never treats an ambiguous snapshot as project-owned.
func ParseSnapshotTags(values []string) (SnapshotTagSet, error) {
	var tags SnapshotTagSet
	seen := make(map[string]bool, 6)
	categories := make(map[string]bool, 4)
	for _, value := range values {
		if seen[value] {
			return SnapshotTagSet{}, fmt.Errorf("duplicate snapshot tag %q", value)
		}
		seen[value] = true

		switch {
		case strings.HasPrefix(value, clusterTagPrefix):
			if categories[clusterTagPrefix] {
				return SnapshotTagSet{}, fmt.Errorf("contradictory cluster snapshot tags")
			}
			categories[clusterTagPrefix] = true
			tags.ClusterName = strings.TrimPrefix(value, clusterTagPrefix)
		case strings.HasPrefix(value, namespaceTagPrefix):
			if categories[namespaceTagPrefix] {
				return SnapshotTagSet{}, fmt.Errorf("contradictory namespace snapshot tags")
			}
			categories[namespaceTagPrefix] = true
			tags.Namespace = strings.TrimPrefix(value, namespaceTagPrefix)
		case strings.HasPrefix(value, pvcTagPrefix):
			if categories[pvcTagPrefix] {
				return SnapshotTagSet{}, fmt.Errorf("contradictory PVC snapshot tags")
			}
			categories[pvcTagPrefix] = true
			tags.PVC = strings.TrimPrefix(value, pvcTagPrefix)
		case strings.HasPrefix(value, runTagPrefix):
			if categories[runTagPrefix] {
				return SnapshotTagSet{}, fmt.Errorf("contradictory run snapshot tags")
			}
			categories[runTagPrefix] = true
			id, err := run.ParseID(strings.TrimPrefix(value, runTagPrefix))
			if err != nil {
				return SnapshotTagSet{}, fmt.Errorf("invalid run snapshot tag: %w", err)
			}
			tags.RunID = id
		case value == BackupCompleteTag:
			tags.BackupComplete = true
		case value == VerifiedTag:
			tags.Verified = true
		default:
			return SnapshotTagSet{}, fmt.Errorf("unsupported snapshot tag %q", value)
		}
	}
	if err := tags.Validate(); err != nil {
		return SnapshotTagSet{}, err
	}
	return tags, nil
}

// Snapshot is the small Restic snapshot view used for repository selection.
// Time is Restic's snapshot time, never a Kubernetes resource timestamp.
type Snapshot struct {
	ID   string
	Time time.Time
	Tags []string
}

// ValidateProjectOwnedSnapshot verifies an exact Restic identity and that the
// snapshot belongs to the expected per-PVC repository.
func ValidateProjectOwnedSnapshot(snapshot Snapshot, ref RepositoryRef) (SnapshotTagSet, error) {
	if err := run.ValidateSnapshotID(snapshot.ID); err != nil {
		return SnapshotTagSet{}, err
	}
	if snapshot.Time.IsZero() {
		return SnapshotTagSet{}, fmt.Errorf("snapshot %q has no Restic snapshot time", snapshot.ID)
	}
	tags, err := ParseSnapshotTags(snapshot.Tags)
	if err != nil {
		return SnapshotTagSet{}, fmt.Errorf("snapshot %q tags: %w", snapshot.ID, err)
	}
	if tags.RepositoryRef != ref {
		return SnapshotTagSet{}, fmt.Errorf("snapshot %q belongs to %s/%s/%s, expected %s/%s/%s", snapshot.ID, tags.ClusterName, tags.Namespace, tags.PVC, ref.ClusterName, ref.Namespace, ref.PVC)
	}
	return tags, nil
}

// FindSnapshotByRun finds exactly one project-owned snapshot with runID.
func FindSnapshotByRun(snapshots []Snapshot, ref RepositoryRef, runID run.ID) (Snapshot, error) {
	if err := ref.Validate(); err != nil {
		return Snapshot{}, err
	}
	if err := runID.Validate(); err != nil {
		return Snapshot{}, err
	}
	var found *Snapshot
	for i := range snapshots {
		tags, err := ValidateProjectOwnedSnapshot(snapshots[i], ref)
		if err != nil {
			return Snapshot{}, err
		}
		if tags.RunID != runID {
			continue
		}
		if found != nil {
			return Snapshot{}, fmt.Errorf("%w: run %q has snapshots %q and %q", ErrAmbiguousSnapshot, runID, found.ID, snapshots[i].ID)
		}
		copy := snapshots[i]
		copy.Tags = append([]string(nil), copy.Tags...)
		found = &copy
	}
	if found == nil {
		return Snapshot{}, fmt.Errorf("%w for run %q", ErrSnapshotNotFound, runID)
	}
	return *found, nil
}

// NewestCompleteSnapshot returns the single newest backup-complete snapshot.
// Equal Restic timestamps are ambiguous rather than resolved by an unrelated
// value such as a Kubernetes creation time or log order.
func NewestCompleteSnapshot(snapshots []Snapshot, ref RepositoryRef) (Snapshot, error) {
	if err := ref.Validate(); err != nil {
		return Snapshot{}, err
	}
	var newest *Snapshot
	var tied *Snapshot
	for i := range snapshots {
		tags, err := ValidateProjectOwnedSnapshot(snapshots[i], ref)
		if err != nil {
			return Snapshot{}, err
		}
		if !tags.BackupComplete {
			continue
		}
		if newest == nil || snapshots[i].Time.After(newest.Time) {
			copy := snapshots[i]
			copy.Tags = append([]string(nil), copy.Tags...)
			newest = &copy
			tied = nil
			continue
		}
		if snapshots[i].Time.Equal(newest.Time) {
			copy := snapshots[i]
			copy.Tags = append([]string(nil), copy.Tags...)
			tied = &copy
		}
	}
	if newest == nil {
		return Snapshot{}, ErrSnapshotNotFound
	}
	if tied != nil {
		return Snapshot{}, fmt.Errorf("%w: complete snapshots %q and %q have the same Restic time", ErrAmbiguousSnapshot, newest.ID, tied.ID)
	}
	return *newest, nil
}

// AbandonedCandidates returns exact IDs for incomplete snapshots whose run is
// not active. The worker can forget these IDs without selecting by prefix or
// timestamp.
func AbandonedCandidates(snapshots []Snapshot, ref RepositoryRef, activeRuns map[run.ID]struct{}) ([]Snapshot, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	for id := range activeRuns {
		if err := id.Validate(); err != nil {
			return nil, err
		}
	}
	candidates := make([]Snapshot, 0)
	for _, snapshot := range snapshots {
		tags, err := ValidateProjectOwnedSnapshot(snapshot, ref)
		if err != nil {
			return nil, err
		}
		if tags.BackupComplete {
			continue
		}
		if _, active := activeRuns[tags.RunID]; active {
			continue
		}
		snapshot.Tags = append([]string(nil), snapshot.Tags...)
		candidates = append(candidates, snapshot)
	}
	return candidates, nil
}

// RetentionArguments constructs only Restic forget arguments from an already
// resolved policy. Retention considers backup-complete snapshots and never
// creates a separate verified retention class.
func RetentionArguments(policy run.RetentionPolicy) ([]string, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	return []string{
		"--tag", BackupCompleteTag,
		// Each repository belongs to one PVC. Grouping by the ephemeral Pod
		// hostname would put every backup in a separate retention group.
		"--group-by", "paths",
		"--keep-daily", strconv.Itoa(policy.KeepDaily),
		"--keep-weekly", strconv.Itoa(policy.KeepWeekly),
	}, nil
}
