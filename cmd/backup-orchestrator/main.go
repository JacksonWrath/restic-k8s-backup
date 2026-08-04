package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/orchestrator"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == restic.InspectionCommand {
		ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer cancel()
		if _, err := restic.RunInspectionFromEnvironment(ctx, os.Args[1:], os.Getenv, nil); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) == 2 && (os.Args[1] == "backup" || os.Args[1] == "restore") {
		ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer cancel()
		if err := runWorker(ctx, os.Args[1]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	cfg, err := config.Load(os.Args[1:], os.LookupEnv)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(os.Stdout, config.Usage())
			os.Exit(0)
		}
		fmt.Fprintf(os.Stderr, "configuration error: %v\n\n%s", err, config.Usage())
		os.Exit(2)
	}
	logger := newLogger(cfg.LogLevel)

	restConfig, err := loadKubeConfig(cfg.Kubeconfig)
	if err != nil {
		logger.Error("failed to load Kubernetes configuration", "error", err)
		os.Exit(1)
	}

	kubeClient, err := kube.NewForConfig(restConfig)
	if err != nil {
		logger.Error("failed to build Kubernetes client", "error", err)
		os.Exit(1)
	}

	service := orchestrator.New(kubeClient, cfg, logger)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if err := service.Run(ctx); err != nil {
		logger.Error("backup run failed", "error", err)
		os.Exit(1)
	}
}

// runWorker is the combined-image endpoint for the two S4 mutating workers.
// The orchestrator writes only validated values into this environment; no
// annotations are shell source or worker argv.
func runWorker(ctx context.Context, operation string) error {
	ref, id, policy, initialize, verify, prune, snapshot, allow, err := workerInput()
	if err != nil {
		return err
	}
	worker := restic.Worker{}
	switch operation {
	case "backup":
		_, err = worker.RunBackup(ctx, restic.BackupInput{Repository: ref, MountRoot: kube.NFSMountPath, ClonePath: kube.CloneMountPath, VerificationPath: kube.VerificationMountPath, RunID: id, ActiveRuns: map[run.ID]struct{}{}, InitializeIfMissing: initialize, VerificationDue: verify, RetentionPolicy: policy, PruneDue: prune})
	case "restore":
		_, err = worker.RunRestore(ctx, restic.RestoreInput{Repository: ref, MountRoot: kube.NFSMountPath, TargetPath: kube.RestoreMountPath, RunID: id, SnapshotID: snapshot, AllowNonEmpty: allow})
	}
	return err
}

func workerInput() (repository.RepositoryRef, run.ID, run.RetentionPolicy, bool, bool, bool, string, bool, error) {
	parts := strings.Split(os.Getenv("RESTIC_WORKER_REPOSITORY"), "/")
	if len(parts) != 3 {
		return repository.RepositoryRef{}, "", run.RetentionPolicy{}, false, false, false, "", false, fmt.Errorf("RESTIC_WORKER_REPOSITORY must use cluster/namespace/pvc")
	}
	ref, err := repository.NewRepositoryRef(parts[0], parts[1], parts[2])
	if err != nil {
		return repository.RepositoryRef{}, "", run.RetentionPolicy{}, false, false, false, "", false, err
	}
	id, err := run.ParseID(os.Getenv("RESTIC_WORKER_RUN_ID"))
	if err != nil {
		return repository.RepositoryRef{}, "", run.RetentionPolicy{}, false, false, false, "", false, err
	}
	daily, err := strconv.Atoi(os.Getenv("RESTIC_WORKER_KEEP_DAILY"))
	if err != nil {
		return repository.RepositoryRef{}, "", run.RetentionPolicy{}, false, false, false, "", false, fmt.Errorf("RESTIC_WORKER_KEEP_DAILY: %w", err)
	}
	weekly, err := strconv.Atoi(os.Getenv("RESTIC_WORKER_KEEP_WEEKLY"))
	if err != nil {
		return repository.RepositoryRef{}, "", run.RetentionPolicy{}, false, false, false, "", false, fmt.Errorf("RESTIC_WORKER_KEEP_WEEKLY: %w", err)
	}
	policy, err := run.NewRetentionPolicy(daily, weekly)
	if err != nil {
		return repository.RepositoryRef{}, "", run.RetentionPolicy{}, false, false, false, "", false, err
	}
	parse := func(name string) (bool, error) { return strconv.ParseBool(os.Getenv(name)) }
	initialize, err := parse("RESTIC_WORKER_INITIALIZE")
	if err != nil {
		return repository.RepositoryRef{}, "", run.RetentionPolicy{}, false, false, false, "", false, err
	}
	verify, err := parse("RESTIC_WORKER_VERIFY")
	if err != nil {
		return repository.RepositoryRef{}, "", run.RetentionPolicy{}, false, false, false, "", false, err
	}
	prune, err := parse("RESTIC_WORKER_PRUNE")
	if err != nil {
		return repository.RepositoryRef{}, "", run.RetentionPolicy{}, false, false, false, "", false, err
	}
	allow, err := parse("RESTIC_WORKER_ALLOW_NON_EMPTY")
	if err != nil {
		return repository.RepositoryRef{}, "", run.RetentionPolicy{}, false, false, false, "", false, err
	}
	return ref, id, policy, initialize, verify, prune, os.Getenv("RESTIC_WORKER_SNAPSHOT"), allow, nil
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

func loadKubeConfig(kubeconfig string) (*rest.Config, error) {
	if cfg, err := rest.InClusterConfig(); err == nil {
		return cfg, nil
	}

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
