package repositorystate

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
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

	arguments, err := os.ReadFile(argumentsPath)
	if err != nil {
		t.Fatalf("read captured Restic arguments: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(arguments)), "\n")
	want := []string{
		"-r /repository cat config --no-lock",
		"-r /repository snapshots --json --no-lock " + strings.Repeat("b", 64),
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
