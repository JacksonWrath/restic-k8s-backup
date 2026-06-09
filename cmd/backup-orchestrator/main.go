package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	cfg := parseFlags()
	logger := newLogger(cfg.LogLevel)

	restConfig, err := loadKubeConfig()
	if err != nil {
		logger.Error("failed to load Kubernetes configuration", "error", err)
		os.Exit(1)
	}

	k8sClient, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		logger.Error("failed to build Kubernetes client", "error", err)
		os.Exit(1)
	}

	dynamicClient, err := dynamic.NewForConfig(restConfig)
	if err != nil {
		logger.Error("failed to build dynamic Kubernetes client", "error", err)
		os.Exit(1)
	}

	orchestrator := &Orchestrator{
		k8sClient:     k8sClient,
		dynamicClient: dynamicClient,
		config:        cfg,
		logger:        logger,
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if err := orchestrator.Run(ctx); err != nil {
		logger.Error("backup run failed", "error", err)
		os.Exit(1)
	}
}

func parseFlags() BackupConfig {
	var cfg BackupConfig

	flag.StringVar(&cfg.Namespace, "namespace", "", "Namespace containing PVCs to back up. Leave empty to scan all namespaces.")
	flag.StringVar(&cfg.ResticSecretNamespace, "restic-secret-namespace", "", "Namespace containing the shared restic password Secret. Defaults to the controller namespace when available.")
	flag.StringVar(&cfg.NfsPvcName, "nfs-pvc-name", "global-nfs-pvc", "PVC name that exposes the shared NFS restic storage.")
	flag.StringVar(&cfg.DefaultSnapshotClass, "default-snapshot-class", "rook-ceph-block", "Default VolumeSnapshotClass to use when PVC annotations do not override it.")
	flag.StringVar(&cfg.ResticSecretName, "restic-secret-name", "restic-repository-password", "Precreated Secret in the orchestrator namespace containing the shared restic password.")
	flag.StringVar(&cfg.ResticSecretKey, "restic-secret-key", "password", "Key inside the precreated restic Secret that stores the password.")
	flag.StringVar(&cfg.ResticImage, "restic-image", "restic/restic:latest", "Container image used for the restic runner Job.")
	flag.StringVar(&cfg.ClusterName, "cluster-name", "kubernetes", "Value passed to restic --host for snapshots.")
	flag.IntVar(&cfg.DefaultKeepDaily, "default-keep-daily", 7, "Default keep-daily retention value.")
	flag.IntVar(&cfg.DefaultKeepWeekly, "default-keep-weekly", 4, "Default keep-weekly retention value.")
	flag.IntVar(&cfg.MaxConcurrentJobs, "max-concurrent-jobs", 3, "Maximum number of new pipelines to run concurrently.")
	flag.StringVar(&cfg.LogLevel, "log-level", "info", "Log level: debug, info, warn, error.")
	flag.BoolVar(&cfg.DryRun, "dry-run", false, "Print planned actions without creating or deleting resources.")
	flag.BoolVar(&cfg.RestoreOnly, "restore-only", false, "Skip regular backups and only process restore triggers or auto-restores.")
	flag.Parse()

	cfg.Namespace = strings.TrimSpace(cfg.Namespace)
	cfg.ResticSecretNamespace = strings.TrimSpace(cfg.ResticSecretNamespace)
	cfg.CurrentJobName = strings.TrimSpace(os.Getenv("JOB_NAME"))
	if cfg.ResticSecretNamespace == "" {
		cfg.ResticSecretNamespace = strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
	}
	if cfg.ResticSecretNamespace == "" && cfg.Namespace != "" {
		cfg.ResticSecretNamespace = cfg.Namespace
	}
	if cfg.ResticSecretNamespace == "" {
		cfg.ResticSecretNamespace = "default"
	}
	if value := strings.TrimSpace(os.Getenv("RESTORE_VERIFICATION_INTERVAL")); value != "" {
		duration, err := time.ParseDuration(value)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid RESTORE_VERIFICATION_INTERVAL %q: %v\n", value, err)
			os.Exit(2)
		}
		cfg.RestoreVerifyInterval = duration
	}
	if value := strings.TrimSpace(os.Getenv("RESTORE_VERIFICATION_TEST_MUTATE_SNAPSHOT")); value != "" {
		switch strings.ToLower(value) {
		case "1", "true", "yes", "on":
			cfg.TestMutateVerificationSnapshot = true
		case "0", "false", "no", "off":
			cfg.TestMutateVerificationSnapshot = false
		default:
			fmt.Fprintf(os.Stderr, "invalid RESTORE_VERIFICATION_TEST_MUTATE_SNAPSHOT %q\n", value)
			os.Exit(2)
		}
	}
	return cfg
}

func newLogger(level string) *slog.Logger {
	var slogLevel slog.Level
	switch strings.ToLower(level) {
	case "debug":
		slogLevel = slog.LevelDebug
	case "warn":
		slogLevel = slog.LevelWarn
	case "error":
		slogLevel = slog.LevelError
	default:
		slogLevel = slog.LevelInfo
	}

	handler := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slogLevel})
	return slog.New(handler)
}

func loadKubeConfig() (*rest.Config, error) {
	if cfg, err := rest.InClusterConfig(); err == nil {
		return cfg, nil
	}

	kubeconfig := os.Getenv("KUBECONFIG")
	if kubeconfig == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, fmt.Errorf("resolve user home: %w", err)
		}
		kubeconfig = filepath.Join(home, ".kube", "config")
	}

	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("build kubeconfig from %s: %w", kubeconfig, err)
	}
	cfg.Timeout = 30 * time.Second
	return cfg, nil
}
