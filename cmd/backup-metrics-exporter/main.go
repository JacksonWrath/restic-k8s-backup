package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/metrics"
	"k8s.io/client-go/rest"
)

func main() {
	policy, err := metrics.ParsePolicy(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		slog.Error("invalid exporter configuration", "error", err)
		os.Exit(2)
	}
	if err := serve(policy); err != nil {
		slog.Error("exporter failed", "error", err)
		os.Exit(1)
	}
}

func serve(policy metrics.Policy) error {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	client, err := kube.NewForConfig(cfg)
	if err != nil {
		return err
	}
	exporter := metrics.New(policy, client.ListEnabledPVCs)
	server := &http.Server{
		Addr:              ":8080",
		Handler:           exporter.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       time.Minute,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go exporter.Run(ctx)
	errs := make(chan error, 1)
	go func() { errs <- server.ListenAndServe() }()
	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
}
