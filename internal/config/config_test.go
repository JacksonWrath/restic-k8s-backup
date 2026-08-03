package config

import (
	"errors"
	"flag"
	"strings"
	"testing"
	"time"
)

func TestLoadUsesArgumentsAndEnvironmentWithoutGlobalFlags(t *testing.T) {
	t.Parallel()

	env := map[string]string{
		jobNameEnv:                        " orchestrator-123 ",
		podNamespaceEnv:                   " controller ",
		kubeconfigEnv:                     " /tmp/kubeconfig ",
		restoreVerificationIntervalEnv:    "24h",
		mutateVerificationSnapshotTestEnv: "yes",
		runnerPendingTimeoutTestEnv:       "5s",
	}
	cfg, err := Load([]string{
		"--namespace= apps ",
		"--nfs-server= nfs.internal ",
		"--nfs-path= /exports/restic ",
		"--default-keep-daily=10",
		"--max-concurrent-jobs=2",
		"--repository-scope= homelab-primary ",
		"--restic-image= example.test/backup-orchestrator:v1.2.3 ",
		"--restore-only",
	}, mapLookup(env))
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}

	if cfg.Namespace != "apps" || cfg.ResticSecretNamespace != "controller" {
		t.Fatalf("unexpected namespaces: target=%q secret=%q", cfg.Namespace, cfg.ResticSecretNamespace)
	}
	if cfg.NFSServer != "nfs.internal" || cfg.NFSPath != "/exports/restic" {
		t.Fatalf("unexpected NFS configuration: server=%q path=%q", cfg.NFSServer, cfg.NFSPath)
	}
	if cfg.DefaultKeepDaily != 10 || cfg.MaxConcurrentJobs != 2 || !cfg.RestoreOnly {
		t.Fatalf("unexpected parsed flags: %+v", cfg)
	}
	if cfg.RepositoryScope != "homelab-primary" {
		t.Fatalf("RepositoryScope = %q, want homelab-primary", cfg.RepositoryScope)
	}
	if cfg.CurrentJobName != "orchestrator-123" || cfg.Kubeconfig != "/tmp/kubeconfig" {
		t.Fatalf("unexpected process environment: job=%q kubeconfig=%q", cfg.CurrentJobName, cfg.Kubeconfig)
	}
	if cfg.RestoreVerifyInterval != 24*time.Hour || !cfg.TestHooks.MutateVerificationSnapshot || cfg.TestHooks.RunnerPendingTimeout != 5*time.Second {
		t.Fatalf("unexpected verification configuration: interval=%s hooks=%+v", cfg.RestoreVerifyInterval, cfg.TestHooks)
	}
	if cfg.ResticImage != "example.test/backup-orchestrator:v1.2.3" {
		t.Fatalf("combined runner image = %q", cfg.ResticImage)
	}
	if cfg.CleanupTimeout != DefaultCleanupTimeout {
		t.Fatalf("default cleanup timeout = %s, want %s", cfg.CleanupTimeout, DefaultCleanupTimeout)
	}

	if flag.CommandLine.Lookup("namespace") != nil {
		t.Fatal("Load registered flags on the process-global flag set")
	}
}

func TestLoadSecretNamespaceFallbacks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
		env  map[string]string
		want string
	}{
		{name: "pod namespace", args: []string{"--dry-run"}, env: map[string]string{podNamespaceEnv: "controller"}, want: "controller"},
		{name: "target namespace", args: []string{"--dry-run", "--namespace=apps"}, want: "apps"},
		{name: "default", args: []string{"--dry-run"}, want: "default"},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cfg, err := Load(test.args, mapLookup(test.env))
			if err != nil {
				t.Fatalf("Load returned error: %v", err)
			}
			if cfg.ResticSecretNamespace != test.want {
				t.Fatalf("ResticSecretNamespace = %q, want %q", cfg.ResticSecretNamespace, test.want)
			}
		})
	}
}

func TestLoadRejectsInvalidInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		args    []string
		env     map[string]string
		wantErr string
	}{
		{name: "negative daily retention", args: []string{"--dry-run", "--default-keep-daily=-1"}, wantErr: "default-keep-daily"},
		{name: "negative weekly retention", args: []string{"--dry-run", "--default-keep-weekly=-1"}, wantErr: "default-keep-weekly"},
		{name: "all-zero retention policy", args: []string{"--dry-run", "--default-keep-daily=0", "--default-keep-weekly=0"}, wantErr: "cannot both be zero"},
		{name: "zero concurrency", args: []string{"--dry-run", "--max-concurrent-jobs=0"}, wantErr: "max-concurrent-jobs"},
		{name: "zero cleanup timeout", args: []string{"--dry-run", "--cleanup-timeout=0s"}, wantErr: "cleanup-timeout"},
		{name: "invalid log level", args: []string{"--dry-run", "--log-level=verbose"}, wantErr: "log-level"},
		{name: "invalid duration", args: []string{"--dry-run"}, env: map[string]string{restoreVerificationIntervalEnv: "tomorrow"}, wantErr: restoreVerificationIntervalEnv},
		{name: "negative duration", args: []string{"--dry-run"}, env: map[string]string{restoreVerificationIntervalEnv: "-1h"}, wantErr: "non-negative"},
		{name: "invalid test boolean", args: []string{"--dry-run"}, env: map[string]string{mutateVerificationSnapshotTestEnv: "sometimes"}, wantErr: mutateVerificationSnapshotTestEnv},
		{name: "invalid Pending timeout test duration", args: []string{"--dry-run"}, env: map[string]string{runnerPendingTimeoutTestEnv: "never"}, wantErr: runnerPendingTimeoutTestEnv},
		{name: "non-positive Pending timeout test duration", args: []string{"--dry-run"}, env: map[string]string{runnerPendingTimeoutTestEnv: "0s"}, wantErr: runnerPendingTimeoutTestEnv},
		{name: "positional argument", args: []string{"--dry-run", "extra"}, wantErr: "unexpected positional"},
		{name: "invalid repository scope", args: []string{"--dry-run", "--repository-scope=Not/Path/Safe"}, wantErr: "repository-scope"},
		{name: "invalid derived repository scope", args: []string{"--dry-run", "--cluster-name=Cluster Name"}, wantErr: "repository-scope"},
		{name: "malformed retention target", args: []string{"--dry-run", "--run-retention-maintenance=apps"}, wantErr: "namespace/pvc"},
		{name: "retention target namespace mismatch", args: []string{"--dry-run", "--namespace=other", "--run-retention-maintenance=apps/data"}, wantErr: "must be empty or match"},
		{name: "retention and restore modes", args: []string{"--dry-run", "--restore-only", "--run-retention-maintenance=apps/data"}, wantErr: "cannot be combined"},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := Load(test.args, mapLookup(test.env))
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("Load error = %v, want error containing %q", err, test.wantErr)
			}
		})
	}
}

func TestLoadAcceptsExplicitRetentionOnlyTarget(t *testing.T) {
	cfg, err := Load([]string{"--dry-run", "--run-retention-maintenance=apps/data"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RunRetentionMaintenance != "apps/data" {
		t.Fatalf("RunRetentionMaintenance = %q", cfg.RunRetentionMaintenance)
	}
}

func TestLoadDefaultsRepositoryScopeToValidClusterName(t *testing.T) {
	t.Parallel()

	cfg, err := Load([]string{"--dry-run", "--cluster-name=homelab-primary"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RepositoryScope != "homelab-primary" {
		t.Fatalf("RepositoryScope = %q, want cluster-name default", cfg.RepositoryScope)
	}
}

func TestLoadValidatesModeRequiredSettings(t *testing.T) {
	t.Parallel()

	if _, err := Load(nil, nil); err == nil || !strings.Contains(err.Error(), "--nfs-server is required") || !strings.Contains(err.Error(), "--nfs-path is required") || !strings.Contains(err.Error(), "--restic-image is required") {
		t.Fatalf("normal mode error = %v, want missing NFS settings", err)
	}
	if _, err := Load([]string{"--dry-run"}, nil); err != nil {
		t.Fatalf("dry-run should not require settings used only to create Jobs: %v", err)
	}
	if _, err := Load([]string{"--cleanup-managed-resources"}, nil); err != nil {
		t.Fatalf("cleanup mode should not require settings used only to create Jobs: %v", err)
	}
}

func TestLoadValidatesCombinedRunnerImage(t *testing.T) {
	t.Parallel()
	base := []string{"--nfs-server=nfs.internal", "--nfs-path=/exports/restic"}
	for _, image := range []string{
		"example.test/backup-orchestrator:v1.2.3",
		"example.test/backup-orchestrator@sha256:" + strings.Repeat("a", 64),
		"homelab/backup-orchestrator:local",
	} {
		args := append(append([]string(nil), base...), "--restic-image="+image)
		if _, err := Load(args, nil); err != nil {
			t.Errorf("immutable combined runner image %q rejected: %v", image, err)
		}
	}
	for _, image := range []string{
		"example.test/backup-orchestrator:latest",
		"example.test/backup-orchestrator:dev",
		"example.test/backup-orchestrator:local",
		"example.test/backup-orchestrator",
	} {
		args := append(append([]string(nil), base...), "--restic-image="+image)
		if _, err := Load(args, nil); err == nil || !strings.Contains(err.Error(), "--restic-image") {
			t.Errorf("floating or reserved runner image %q error = %v", image, err)
		}
	}
}

func TestLoadReturnsHelpWithoutExiting(t *testing.T) {
	t.Parallel()

	_, err := Load([]string{"--help"}, nil)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("Load error = %v, want flag.ErrHelp", err)
	}
	if usage := Usage(); !strings.Contains(usage, "-nfs-server") || !strings.Contains(usage, "-dry-run") {
		t.Fatalf("usage omitted expected flags:\n%s", usage)
	}
}

func TestValidateRestoreSelector(t *testing.T) {
	t.Parallel()

	for _, selector := range []string{"latest", "3a0c598b", "ABCDEF0123456789"} {
		if err := ValidateRestoreSelector(selector); err != nil {
			t.Errorf("ValidateRestoreSelector(%q) returned error: %v", selector, err)
		}
	}
	for _, selector := range []string{"", " latest ", "snapshot-tag", "3a0c598b; rm -rf /", strings.Repeat("a", 65)} {
		if err := ValidateRestoreSelector(selector); err == nil {
			t.Errorf("ValidateRestoreSelector(%q) unexpectedly succeeded", selector)
		}
	}
}

func mapLookup(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}
