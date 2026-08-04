package config

import (
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	"strings"
	"testing"
)

func TestFinalConfigurationDefaults(t *testing.T) {
	cfg, err := Load(finalArgs(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode != ModeNormal {
		t.Fatalf("mode=%q", cfg.Mode)
	}
}
func TestFinalConfigStrictValidation(t *testing.T) {
	for _, args := range [][]string{append(finalArgs(), "--cluster-name=Invalid"), append(finalArgs(), "--restic-image=registry.example:5000/repo"), append(finalArgs(), "--restic-image=repo:latest")} {
		if _, err := Load(args, nil); err == nil {
			t.Fatalf("invalid config accepted: %v", args)
		}
	}
	cfg := Config{DefaultKeepDaily: 7, DefaultKeepWeekly: 4}
	for _, v := range []string{"3x", "-1", "+1"} {
		if _, err := cfg.ResolveRetentionPolicy(map[string]string{run.AnnotationRetentionKeepDaily: v}); err == nil {
			t.Fatalf("retention %q accepted", v)
		}
	}
	id := strings.Repeat("a", 64)
	if _, err := RestoreSnapshotOverride(map[string]string{run.AnnotationRestoreSnapshot: id}); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreSnapshotOverride(map[string]string{run.AnnotationRestoreSnapshot: strings.ToUpper(id)}); err == nil {
		t.Fatal("uppercase ID accepted")
	}
}
func TestCleanupNeedsOnlyIdentity(t *testing.T) {
	cfg, err := Load([]string{"--cleanup-managed-resources", "--cluster-name=home"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode != ModeCleanup {
		t.Fatal(cfg.Mode)
	}
}
func finalArgs() []string {
	return []string{"--cluster-name=home", "--nfs-server=nfs", "--nfs-path=/export", "--restic-image=example/repo:v1", "--backup-interval=1h", "--prune-interval=1h", "--worker-active-deadline=1m"}
}
