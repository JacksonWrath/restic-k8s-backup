package config

import (
	"errors"
	"flag"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

func TestLoadFinalNormalConfiguration(t *testing.T) {
	cfg, err := Load(append(finalWorkerArgs(), "--namespace= apps ", "--verification-interval=24h", "--max-workers=2"), mapLookup(map[string]string{
		"POD_NAMESPACE": " controller ",
		"KUBECONFIG":    " /tmp/kubeconfig ",
	}))
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.Mode != ModeNormal || cfg.Namespace != "apps" || cfg.BackupInterval != 24*time.Hour || cfg.VerificationInterval != 24*time.Hour || cfg.PruneInterval != 7*24*time.Hour || cfg.WorkerActiveDeadline != 30*time.Minute || cfg.MaxWorkers != 2 {
		t.Fatalf("unexpected final configuration: %+v", cfg)
	}
	if cfg.ClusterName != "kubernetes" || cfg.ResticSecretNamespace != "controller" || cfg.Kubeconfig != "/tmp/kubeconfig" {
		t.Fatalf("unexpected identities or environment: %+v", cfg)
	}
	if flag.CommandLine.Lookup("backup-interval") != nil {
		t.Fatal("Load registered flags on the process-global flag set")
	}
}

func TestLoadSupportsFinalModes(t *testing.T) {
	restore, err := Load(append(finalWorkerArgs(), "--restore-only"), nil)
	if err != nil {
		t.Fatalf("restore-only Load returned error: %v", err)
	}
	if restore.Mode != ModeRestoreOnly || restore.MaxWorkers != DefaultMaxWorkers {
		t.Fatalf("restore configuration = %+v", restore)
	}

	cleanup, err := Load([]string{"--cleanup-managed-resources", "--cluster-name=home"}, mapLookup(map[string]string{"POD_NAMESPACE": " invalid_namespace "}))
	if err != nil {
		t.Fatalf("cleanup should require only its stable identity: %v", err)
	}
	if cleanup.Mode != ModeCleanup {
		t.Fatalf("cleanup Mode = %q", cleanup.Mode)
	}
}

func TestRecordBackupProblemsOptIn(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		args := finalWorkerArgs()
		if enabled {
			args = append(args, "--record-backup-problems")
		}
		cfg, err := Load(args, nil)
		if err != nil || cfg.RecordBackupProblems != enabled {
			t.Errorf("record backup problems = %t, want %t, err = %v", cfg.RecordBackupProblems, enabled, err)
		}
	}
	for _, mode := range []string{"--restore-only", "--cleanup-managed-resources"} {
		if _, err := Load(append(finalWorkerArgs(), mode, "--record-backup-problems"), nil); err == nil {
			t.Errorf("recording accepted with %s", mode)
		}
	}
}

func TestLoadRejectsInvalidFinalConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{name: "missing backup interval", args: removeFinalArg(finalWorkerArgs(), "--backup-interval="), wantErr: "--backup-interval"},
		{name: "zero backup interval", args: replaceFinalArg(finalWorkerArgs(), "--backup-interval=", "--backup-interval=0s"), wantErr: "--backup-interval"},
		{name: "negative verification interval", args: append(finalWorkerArgs(), "--verification-interval=-1s"), wantErr: "--verification-interval"},
		{name: "missing prune interval", args: removeFinalArg(finalWorkerArgs(), "--prune-interval="), wantErr: "--prune-interval"},
		{name: "zero workers", args: append(finalWorkerArgs(), "--max-workers=0"), wantErr: "--max-workers"},
		{name: "missing deadline", args: removeFinalArg(finalWorkerArgs(), "--worker-active-deadline="), wantErr: "--worker-active-deadline"},
		{name: "restore cleanup conflict", args: append(finalWorkerArgs(), "--restore-only", "--cleanup-managed-resources"), wantErr: "cannot be combined"},
		{name: "normal needs immutable image", args: removeFinalArg(finalWorkerArgs(), "--restic-image="), wantErr: "--restic-image"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := Load(test.args, nil)
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("Load error = %v, want error containing %q", err, test.wantErr)
			}
		})
	}
}

func TestLoadValidatesCombinedWorkerImage(t *testing.T) {
	for _, image := range []string{
		"example.test/backup-orchestrator:v1.2.3",
		"example.test/backup-orchestrator:1.2.3-rc.1",
		"registry.example.test:5000/backup-orchestrator@sha256:" + strings.Repeat("a", 64),
		localMinikubeImage,
	} {
		args := replaceFinalArg(finalWorkerArgs(), "--restic-image=", "--restic-image="+image)
		if _, err := Load(args, nil); err != nil {
			t.Errorf("accepted worker image %q rejected: %v", image, err)
		}
	}
	for _, image := range []string{
		"",
		"example.test/backup-orchestrator:latest",
		"example.test/backup-orchestrator:dev",
		"example.test/backup-orchestrator:v1",
		"example.test/backup-orchestrator:local",
		"homelab/other:local",
		"example.test/backup-orchestrator",
		"@sha256:" + strings.Repeat("a", 64),
		"example.test/backup-orchestrator@sha256:" + strings.Repeat("A", 64),
		"example.test/backup-orchestrator@sha256:abc",
	} {
		args := replaceFinalArg(finalWorkerArgs(), "--restic-image=", "--restic-image="+image)
		if _, err := Load(args, nil); err == nil || !strings.Contains(err.Error(), "--restic-image") {
			t.Errorf("invalid worker image %q error = %v", image, err)
		}
	}
}

func TestResolveRetentionPolicy(t *testing.T) {
	cfg := Config{DefaultKeepDaily: 7, DefaultKeepWeekly: 4}
	policy, err := cfg.ResolveRetentionPolicy(map[string]string{
		run.AnnotationRetentionKeepDaily:  "3",
		run.AnnotationRetentionKeepWeekly: "0",
	})
	if err != nil {
		t.Fatal(err)
	}
	if policy.KeepDaily != 3 || policy.KeepWeekly != 0 {
		t.Fatalf("resolved policy = %+v", policy)
	}
	for _, annotations := range []map[string]string{
		{run.AnnotationRetentionKeepDaily: "-1"},
		{run.AnnotationRetentionKeepWeekly: "many"},
		{run.AnnotationRetentionKeepDaily: "0", run.AnnotationRetentionKeepWeekly: "0"},
	} {
		if _, err := cfg.ResolveRetentionPolicy(annotations); err == nil {
			t.Errorf("ResolveRetentionPolicy(%v) unexpectedly succeeded", annotations)
		}
	}
}

func TestRestoreSnapshotOverrideRequiresExactID(t *testing.T) {
	full := strings.Repeat("a", run.FullSnapshotIDLength)
	value, err := RestoreSnapshotOverride(map[string]string{run.AnnotationRestoreSnapshot: full})
	if err != nil || value != full {
		t.Fatalf("RestoreSnapshotOverride = %q, %v", value, err)
	}
	if value, err := RestoreSnapshotOverride(nil); err != nil || value != "" {
		t.Fatalf("empty RestoreSnapshotOverride = %q, %v", value, err)
	}
	for _, invalid := range []string{"", "latest", full[:12], strings.ToUpper(full), " " + full, full + " "} {
		if _, err := RestoreSnapshotOverride(map[string]string{run.AnnotationRestoreSnapshot: invalid}); err == nil {
			t.Errorf("RestoreSnapshotOverride(%q) unexpectedly succeeded", invalid)
		}
	}
}

func TestUsageListsOnlySupportedFlags(t *testing.T) {
	usage := Usage()
	for _, obsolete := range []string{"-dry-run", "-repository-scope", "-run-retention-maintenance", "-max-concurrent-jobs", "-cleanup-timeout", "-bootstrap"} {
		if strings.Contains(usage, obsolete) {
			t.Errorf("usage rendered obsolete flag %q:\n%s", obsolete, usage)
		}
	}
	for _, final := range []string{"-backup-interval", "-verification-interval", "-prune-interval", "-max-workers", "-worker-active-deadline", "-restore-only", "-cleanup-managed-resources"} {
		if !strings.Contains(usage, final) {
			t.Errorf("usage omitted final flag %q:\n%s", final, usage)
		}
	}
}

func TestLoadRejectsInvalidLogLevelAndReturnsHelpWithoutExiting(t *testing.T) {
	for _, level := range []string{"debug", "info", "warn", "error"} {
		if _, err := Load(append(finalWorkerArgs(), "--log-level="+level), nil); err != nil {
			t.Errorf("valid log level %q rejected: %v", level, err)
		}
	}
	if _, err := Load(append(finalWorkerArgs(), "--log-level=verbose"), nil); err == nil || !strings.Contains(err.Error(), "--log-level") {
		t.Fatalf("invalid log level error = %v", err)
	}
	if _, err := Load([]string{"--help"}, nil); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("Load error = %v, want flag.ErrHelp", err)
	}
}

func finalWorkerArgs() []string {
	return []string{
		"--nfs-server=nfs.example.test",
		"--nfs-path=/exports/restic",
		"--restic-image=example.test/backup-orchestrator:v1.2.3",
		"--backup-interval=24h",
		"--prune-interval=168h",
		"--worker-active-deadline=30m",
	}
}

func removeFinalArg(args []string, prefix string) []string {
	result := make([]string, 0, len(args))
	for _, arg := range args {
		if !strings.HasPrefix(arg, prefix) {
			result = append(result, arg)
		}
	}
	return result
}

func replaceFinalArg(args []string, prefix, replacement string) []string {
	result := append([]string(nil), args...)
	for index, arg := range result {
		if strings.HasPrefix(arg, prefix) {
			result[index] = replacement
			return result
		}
	}
	return append(result, replacement)
}

func mapLookup(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}
