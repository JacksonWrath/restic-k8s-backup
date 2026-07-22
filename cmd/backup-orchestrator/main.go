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
	"strings"
	"syscall"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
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
		k8sClient:      k8sClient,
		dynamicClient:  dynamicClient,
		config:         cfg,
		logger:         logger,
		identitySource: pipeline.NewIdentitySource(),
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if err := orchestrator.Run(ctx); err != nil {
		logger.Error("backup run failed", "error", err)
		os.Exit(1)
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
