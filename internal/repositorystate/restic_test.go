package repositorystate

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

func TestExecResticReadOperationsDoNotAcquireRepositoryLocks(t *testing.T) {
	directory := t.TempDir()
	binary := filepath.Join(directory, "restic-test")
	argumentsPath := filepath.Join(directory, "arguments")
	script := `#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$RESTIC_TEST_ARGUMENTS"
case "$*" in
  *" cat config --no-lock")
    printf '{"id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}\n'
    ;;
  *" snapshots --json --no-lock"*)
    printf '[]\n'
    ;;
  *)
    exit 64
    ;;
esac
`
	if err := os.WriteFile(binary, []byte(script), 0o700); err != nil {
		t.Fatalf("write fake Restic binary: %v", err)
	}
	t.Setenv("RESTIC_TEST_ARGUMENTS", argumentsPath)

	restic := ExecRestic{Binary: binary}
	if _, err := restic.RepositoryID(context.Background(), "/repository"); err != nil {
		t.Fatalf("RepositoryID() returned error: %v", err)
	}
	if _, err := restic.Snapshots(context.Background(), "/repository", strings.Repeat("b", 64)); err != nil {
		t.Fatalf("Snapshots() returned error: %v", err)
	}
	if _, err := restic.SnapshotsByTags(context.Background(), "/repository", []string{"scope:homelab-primary", "namespace:apps"}); err != nil {
		t.Fatalf("SnapshotsByTags() returned error: %v", err)
	}

	arguments, err := os.ReadFile(argumentsPath)
	if err != nil {
		t.Fatalf("read captured Restic arguments: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(arguments)), "\n")
	want := []string{
		"-r /repository cat config --no-lock",
		"-r /repository snapshots --json --no-lock " + strings.Repeat("b", 64),
		"-r /repository snapshots --json --no-lock --tag scope:homelab-primary,namespace:apps",
	}
	if len(lines) != len(want) {
		t.Fatalf("captured arguments = %q, want %q", lines, want)
	}
	for index := range want {
		if lines[index] != want[index] {
			t.Fatalf("captured arguments[%d] = %q, want %q", index, lines[index], want[index])
		}
	}
}

func TestExecResticRetentionPlanUsesOneConjunctiveFilterAndDryRun(t *testing.T) {
	directory := t.TempDir()
	binary := filepath.Join(directory, "restic-test")
	argumentsPath := filepath.Join(directory, "arguments")
	script := `#!/bin/sh
set -eu
printf '%s\n' "$*" > "$RESTIC_TEST_ARGUMENTS"
printf '[{"tags":null,"host":"","paths":null,"keep":[{"id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","tags":["restic-k8s-backup:v1","scope:homelab-primary","namespace:apps","pvc:data","pipeline:20260802t120000.000000000z-0123456789abcdef"]}],"remove":[]}]\n'
`
	if err := os.WriteFile(binary, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RESTIC_TEST_ARGUMENTS", argumentsPath)
	source := repository.Source{Scope: "homelab-primary", Namespace: "apps", PVC: "data"}
	tags, err := repository.SnapshotSourceTags(source)
	if err != nil {
		t.Fatal(err)
	}
	groups, err := (ExecRestic{Binary: binary}).RetentionPlan(context.Background(), "/repository", repository.RetentionPolicy{KeepDaily: 7, KeepWeekly: 4}, tags)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 1 || len(groups[0].Keep) != 1 {
		t.Fatalf("parsed retention groups = %#v", groups)
	}
	arguments, err := os.ReadFile(argumentsPath)
	if err != nil {
		t.Fatal(err)
	}
	got := string(arguments)
	for _, want := range []string{
		"forget --dry-run --json --group-by  --tag restic-k8s-backup:v1,scope:homelab-primary,namespace:apps,pvc:data",
		"--keep-daily 7", "--keep-weekly 4",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("retention arguments %q do not contain %q", got, want)
		}
	}
}

func TestExecResticDestructiveRetentionUsesExactForgetAndSeparatePrune(t *testing.T) {
	directory := t.TempDir()
	binary := filepath.Join(directory, "restic-test")
	argumentsPath := filepath.Join(directory, "arguments")
	script := `#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$RESTIC_TEST_ARGUMENTS"
`
	if err := os.WriteFile(binary, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RESTIC_TEST_ARGUMENTS", argumentsPath)
	first := strings.Repeat("a", 64)
	second := strings.Repeat("b", 64)
	restic := ExecRestic{Binary: binary}
	if err := restic.Forget(context.Background(), "/repository", []string{first, second}); err != nil {
		t.Fatal(err)
	}
	if err := restic.Prune(context.Background(), "/repository"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(argumentsPath)
	if err != nil {
		t.Fatal(err)
	}
	want := "-r /repository forget " + first + " " + second + "\n-r /repository prune\n"
	if string(data) != want {
		t.Fatalf("destructive Restic commands = %q, want %q", data, want)
	}
	for _, forbidden := range []string{"--keep-daily", "--keep-weekly", "--prune", "--dry-run"} {
		if strings.Contains(string(data), forbidden) {
			t.Fatalf("destructive command contains forbidden policy/planning flag %q: %s", forbidden, data)
		}
	}
}
