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
	if len(os.Args) == 2 && (os.Args[1] == restic.InspectionCommand || os.Args[1] == "backup" || os.Args[1] == restic.VerifyRetryCommand || os.Args[1] == "restore") {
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
	logger.Info("orchestrator invocation started", "mode", cfg.Mode, "cluster", cfg.ClusterName, "namespace", cfg.Namespace, "max_workers", cfg.MaxWorkers)

	restConfig, err := loadKubeConfig(cfg.Kubeconfig)
	if err != nil {
		logger.Error("failed to load Kubernetes configuration", "error", err)
		os.Exit(1)
	}

	kubeClient, err := kube.NewForConfig(restConfig, logger)
	if err != nil {
		logger.Error("failed to build Kubernetes client", "error", err)
		os.Exit(1)
	}

	service := orchestrator.New(kubeClient, cfg, logger)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if err := service.Run(ctx); err != nil {
		reportRunFailure(logger, err)
		os.Exit(1)
	}
	logger.Info("orchestrator invocation completed", "mode", cfg.Mode, "cluster", cfg.ClusterName, "namespace", cfg.Namespace)
}

func reportRunFailure(logger *slog.Logger, err error) {
	logger.Error("orchestrator run failed", "error", err)
}

// Workers receive validated inputs through their environment. Annotations
// never become shell source or worker argv.
func runWorker(ctx context.Context, operation string) error {
	return dispatchWorker(ctx, operation, os.Getenv, productionWorkerEntrypoints())
}

type backupWorkerInput struct {
	Repository          repository.RepositoryRef
	RunID               run.ID
	RetentionPolicy     run.RetentionPolicy
	InitializeIfMissing bool
	VerificationDue     bool
	PruneDue            bool
}

func (input backupWorkerInput) workerInput() restic.BackupInput {
	return restic.BackupInput{
		Repository: input.Repository, RunID: input.RunID, MountRoot: kube.NFSMountPath,
		ClonePath: kube.CloneMountPath, VerificationPath: kube.VerificationMountPath,
		InitializeIfMissing: input.InitializeIfMissing, VerificationDue: input.VerificationDue,
		RetentionPolicy: input.RetentionPolicy, PruneDue: input.PruneDue,
	}
}

type restoreWorkerInput struct {
	Repository    repository.RepositoryRef
	RunID         run.ID
	SnapshotID    string
	AllowNonEmpty bool
}

type workerEntrypoints struct {
	inspect     func(context.Context, []string, func(string) string) error
	backup      func(context.Context, backupWorkerInput) error
	verifyRetry func(context.Context, backupWorkerInput, string, string) error
	restore     func(context.Context, restoreWorkerInput) error
}

func productionWorkerEntrypoints() workerEntrypoints {
	return workerEntrypoints{
		inspect: func(ctx context.Context, args []string, getenv func(string) string) error {
			_, err := restic.RunInspectionFromEnvironment(ctx, args, getenv, nil)
			return err
		},
		backup: func(ctx context.Context, input backupWorkerInput) error {
			_, err := (restic.Worker{}).RunBackup(ctx, input.workerInput())
			return err
		},
		verifyRetry: func(ctx context.Context, input backupWorkerInput, snapshotID, completedAt string) error {
			_, err := (restic.Worker{}).RunVerifyRetry(ctx, input.workerInput(), snapshotID, completedAt)
			return err
		},
		restore: func(ctx context.Context, input restoreWorkerInput) error {
			_, err := (restic.Worker{}).RunRestore(ctx, restic.RestoreInput{Repository: input.Repository, MountRoot: kube.NFSMountPath, TargetPath: kube.RestoreMountPath, RunID: input.RunID, SnapshotID: input.SnapshotID, AllowNonEmpty: input.AllowNonEmpty})
			return err
		},
	}
}

func dispatchWorker(ctx context.Context, operation string, getenv func(string) string, entrypoints workerEntrypoints) error {
	if getenv == nil {
		return fmt.Errorf("worker environment lookup is required")
	}
	switch operation {
	case restic.InspectionCommand:
		if entrypoints.inspect == nil {
			return fmt.Errorf("inspection worker entrypoint is required")
		}
		return entrypoints.inspect(ctx, restic.InspectionArgs(), getenv)
	case "backup":
		if entrypoints.backup == nil {
			return fmt.Errorf("backup worker entrypoint is required")
		}
		input, err := parseBackupWorkerInput(getenv)
		if err != nil {
			return err
		}
		return entrypoints.backup(ctx, input)
	case restic.VerifyRetryCommand:
		if entrypoints.verifyRetry == nil {
			return fmt.Errorf("verification retry worker entrypoint is required")
		}
		input, err := parseBackupDecisions(getenv)
		if err != nil {
			return err
		}
		if !input.VerificationDue || getenv("RESTIC_WORKER_INITIALIZE") != "" {
			return fmt.Errorf("verification retry requires RESTIC_WORKER_VERIFY=true and no RESTIC_WORKER_INITIALIZE")
		}
		snapshot := getenv("RESTIC_WORKER_SNAPSHOT")
		if err := run.ValidateSnapshotID(snapshot); err != nil {
			return fmt.Errorf("RESTIC_WORKER_SNAPSHOT: %w", err)
		}
		completed := getenv("RESTIC_WORKER_BACKUP_COMPLETED_AT")
		if _, err := run.ParseMilestoneTime(completed); err != nil {
			return fmt.Errorf("RESTIC_WORKER_BACKUP_COMPLETED_AT: %w", err)
		}
		return entrypoints.verifyRetry(ctx, input, snapshot, completed)
	case "restore":
		if entrypoints.restore == nil {
			return fmt.Errorf("restore worker entrypoint is required")
		}
		input, err := parseRestoreWorkerInput(getenv)
		if err != nil {
			return err
		}
		return entrypoints.restore(ctx, input)
	default:
		return fmt.Errorf("unsupported worker operation %q", operation)
	}
}

func parseBackupWorkerInput(getenv func(string) string) (backupWorkerInput, error) {
	input, err := parseBackupDecisions(getenv)
	if err != nil {
		return backupWorkerInput{}, err
	}
	input.InitializeIfMissing, err = parseWorkerBoolean(getenv, "RESTIC_WORKER_INITIALIZE")
	return input, err
}

func parseBackupDecisions(getenv func(string) string) (backupWorkerInput, error) {
	ref, id, err := parseWorkerIdentity(getenv)
	if err != nil {
		return backupWorkerInput{}, err
	}
	daily, err := parseWorkerInteger(getenv, "RESTIC_WORKER_KEEP_DAILY")
	if err != nil {
		return backupWorkerInput{}, err
	}
	weekly, err := parseWorkerInteger(getenv, "RESTIC_WORKER_KEEP_WEEKLY")
	if err != nil {
		return backupWorkerInput{}, err
	}
	policy, err := run.NewRetentionPolicy(daily, weekly)
	if err != nil {
		return backupWorkerInput{}, err
	}
	verify, err := parseWorkerBoolean(getenv, "RESTIC_WORKER_VERIFY")
	if err != nil {
		return backupWorkerInput{}, err
	}
	prune, err := parseWorkerBoolean(getenv, "RESTIC_WORKER_PRUNE")
	if err != nil {
		return backupWorkerInput{}, err
	}
	return backupWorkerInput{Repository: ref, RunID: id, RetentionPolicy: policy, VerificationDue: verify, PruneDue: prune}, nil
}

func parseRestoreWorkerInput(getenv func(string) string) (restoreWorkerInput, error) {
	ref, id, err := parseWorkerIdentity(getenv)
	if err != nil {
		return restoreWorkerInput{}, err
	}
	snapshot := getenv("RESTIC_WORKER_SNAPSHOT")
	if err := run.ValidateSnapshotID(snapshot); err != nil {
		return restoreWorkerInput{}, fmt.Errorf("RESTIC_WORKER_SNAPSHOT: %w", err)
	}
	allow, err := parseWorkerBoolean(getenv, "RESTIC_WORKER_ALLOW_NON_EMPTY")
	if err != nil {
		return restoreWorkerInput{}, err
	}
	return restoreWorkerInput{Repository: ref, RunID: id, SnapshotID: snapshot, AllowNonEmpty: allow}, nil
}

func parseWorkerIdentity(getenv func(string) string) (repository.RepositoryRef, run.ID, error) {
	parts := strings.Split(getenv("RESTIC_WORKER_REPOSITORY"), "/")
	if len(parts) != 3 {
		return repository.RepositoryRef{}, "", fmt.Errorf("RESTIC_WORKER_REPOSITORY must use cluster/namespace/pvc")
	}
	ref, err := repository.NewRepositoryRef(parts[0], parts[1], parts[2])
	if err != nil {
		return repository.RepositoryRef{}, "", err
	}
	id, err := run.ParseID(getenv("RESTIC_WORKER_RUN_ID"))
	if err != nil {
		return repository.RepositoryRef{}, "", err
	}
	return ref, id, nil
}

func parseWorkerInteger(getenv func(string) string, name string) (int, error) {
	value := getenv(name)
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 0 || strconv.Itoa(parsed) != value {
		return 0, fmt.Errorf("%s must be a canonical non-negative integer", name)
	}
	return parsed, nil
}

func parseWorkerBoolean(getenv func(string) string, name string) (bool, error) {
	switch getenv(name) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("%s must be exactly true or false", name)
	}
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
