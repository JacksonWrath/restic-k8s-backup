package repositorystate

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

type Snapshot struct {
	ID       string
	Time     time.Time
	Hostname string
	Tags     []string
}

type RetentionGroup struct {
	Tags   []string
	Host   string
	Paths  []string
	Keep   []Snapshot
	Remove []Snapshot
}

type Restic interface {
	Initialize(ctx context.Context, repositoryPath string) error
	RepositoryID(ctx context.Context, repositoryPath string) (string, error)
	Snapshots(ctx context.Context, repositoryPath string, snapshotID string) ([]Snapshot, error)
	SnapshotsByTags(ctx context.Context, repositoryPath string, tags []string) ([]Snapshot, error)
	RetentionPlan(ctx context.Context, repositoryPath string, policy repository.RetentionPolicy, tags []string) ([]RetentionGroup, error)
	Forget(ctx context.Context, repositoryPath string, snapshotIDs []string) error
	Prune(ctx context.Context, repositoryPath string) error
}

// Forget removes only the exact, already-authorized full snapshot IDs. Policy
// flags and --prune are deliberately unavailable at this boundary.
func (r ExecRestic) Forget(ctx context.Context, repositoryPath string, snapshotIDs []string) error {
	if len(snapshotIDs) == 0 {
		return fmt.Errorf("exact retention forget requires at least one snapshot ID")
	}
	arguments := []string{"forget"}
	for _, snapshotID := range snapshotIDs {
		if err := repository.ValidateFullResticID("retention removal snapshot ID", snapshotID); err != nil {
			return err
		}
		arguments = append(arguments, snapshotID)
	}
	_, err := r.run(ctx, repositoryPath, arguments...)
	return err
}

// Prune is a distinct command so exact deletion authorization can never be
// widened by combining policy evaluation, forget, and prune in one call.
func (r ExecRestic) Prune(ctx context.Context, repositoryPath string) error {
	_, err := r.run(ctx, repositoryPath, "prune")
	return err
}

func (r ExecRestic) RetentionPlan(ctx context.Context, repositoryPath string, policy repository.RetentionPolicy, tags []string) ([]RetentionGroup, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	if len(tags) == 0 {
		return nil, fmt.Errorf("retention planning requires a non-empty conjunctive tag filter")
	}
	arguments := []string{"forget", "--dry-run", "--json", "--group-by", "", "--tag", strings.Join(tags, ",")}
	if policy.KeepDaily > 0 {
		arguments = append(arguments, "--keep-daily", fmt.Sprintf("%d", policy.KeepDaily))
	}
	if policy.KeepWeekly > 0 {
		arguments = append(arguments, "--keep-weekly", fmt.Sprintf("%d", policy.KeepWeekly))
	}
	output, err := r.run(ctx, repositoryPath, arguments...)
	if err != nil {
		return nil, err
	}
	var raw []struct {
		Tags  []string `json:"tags"`
		Host  string   `json:"host"`
		Paths []string `json:"paths"`
		Keep  []struct {
			ID   string   `json:"id"`
			Tags []string `json:"tags"`
		} `json:"keep"`
		Remove []struct {
			ID   string   `json:"id"`
			Tags []string `json:"tags"`
		} `json:"remove"`
	}
	if err := json.Unmarshal(output, &raw); err != nil {
		return nil, fmt.Errorf("decode structured Restic retention plan: %w", err)
	}
	groups := make([]RetentionGroup, 0, len(raw))
	for _, group := range raw {
		converted := RetentionGroup{Tags: append([]string(nil), group.Tags...), Host: group.Host, Paths: append([]string(nil), group.Paths...)}
		for _, snapshot := range group.Keep {
			converted.Keep = append(converted.Keep, Snapshot{ID: snapshot.ID, Tags: append([]string(nil), snapshot.Tags...)})
		}
		for _, snapshot := range group.Remove {
			converted.Remove = append(converted.Remove, Snapshot{ID: snapshot.ID, Tags: append([]string(nil), snapshot.Tags...)})
		}
		groups = append(groups, converted)
	}
	return groups, nil
}

type ExecRestic struct {
	Binary string
}

func (r ExecRestic) Initialize(ctx context.Context, repositoryPath string) error {
	_, err := r.run(ctx, repositoryPath, "init", "--json")
	return err
}

func (r ExecRestic) RepositoryID(ctx context.Context, repositoryPath string) (string, error) {
	output, err := r.run(ctx, repositoryPath, "cat", "config", "--no-lock")
	if err != nil {
		return "", err
	}
	var config struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(output, &config); err != nil {
		return "", fmt.Errorf("decode structured Restic repository config: %w", err)
	}
	if err := repository.ValidateFullResticID("Restic repository ID", config.ID); err != nil {
		return "", err
	}
	return config.ID, nil
}

func (r ExecRestic) Snapshots(ctx context.Context, repositoryPath string, snapshotID string) ([]Snapshot, error) {
	arguments := []string{"snapshots", "--json", "--no-lock"}
	if snapshotID != "" {
		arguments = append(arguments, snapshotID)
	}
	return r.snapshots(ctx, repositoryPath, arguments)
}

func (r ExecRestic) SnapshotsByTags(ctx context.Context, repositoryPath string, tags []string) ([]Snapshot, error) {
	if len(tags) == 0 {
		return nil, fmt.Errorf("typed snapshot listing requires a non-empty conjunctive tag filter")
	}
	return r.snapshots(ctx, repositoryPath, []string{"snapshots", "--json", "--no-lock", "--tag", strings.Join(tags, ",")})
}

func (r ExecRestic) snapshots(ctx context.Context, repositoryPath string, arguments []string) ([]Snapshot, error) {
	output, err := r.run(ctx, repositoryPath, arguments...)
	if err != nil {
		return nil, err
	}
	var raw []struct {
		ID       string    `json:"id"`
		Time     time.Time `json:"time"`
		Hostname string    `json:"hostname"`
		Tags     []string  `json:"tags"`
	}
	if err := json.Unmarshal(output, &raw); err != nil {
		return nil, fmt.Errorf("decode structured Restic snapshots: %w", err)
	}
	result := make([]Snapshot, 0, len(raw))
	for _, item := range raw {
		if err := repository.ValidateFullResticID("Restic snapshot ID", item.ID); err != nil {
			return nil, err
		}
		result = append(result, Snapshot{ID: item.ID, Time: item.Time.UTC(), Hostname: item.Hostname, Tags: append([]string(nil), item.Tags...)})
	}
	return result, nil
}

func (r ExecRestic) run(ctx context.Context, repositoryPath string, arguments ...string) ([]byte, error) {
	binary := r.Binary
	if binary == "" {
		binary = "restic"
	}
	commandArguments := append([]string{"-r", repositoryPath}, arguments...)
	command := exec.CommandContext(ctx, binary, commandArguments...)
	output, err := command.CombinedOutput()
	if err != nil {
		detail := strings.TrimSpace(string(output))
		if len(detail) > 2048 {
			detail = detail[:2048]
		}
		return nil, fmt.Errorf("run structured Restic command %q: %w: %s", arguments[0], err, detail)
	}
	return output, nil
}
