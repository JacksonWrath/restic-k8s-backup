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

type Restic interface {
	Initialize(ctx context.Context, repositoryPath string) error
	RepositoryID(ctx context.Context, repositoryPath string) (string, error)
	Snapshots(ctx context.Context, repositoryPath string, snapshotID string) ([]Snapshot, error)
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
