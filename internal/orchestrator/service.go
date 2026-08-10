// Package orchestrator implements one finite homelab backup, restore, or cleanup invocation.
package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

const defaultPollInterval = 2 * time.Second

type Orchestrator struct {
	kube         *kube.Client
	config       config.Config
	logger       *slog.Logger
	ids          run.IDSource
	now          func() time.Time
	pollInterval time.Duration
}

func New(client *kube.Client, cfg config.Config, logger *slog.Logger) *Orchestrator {
	if logger == nil {
		logger = slog.Default()
	}
	return &Orchestrator{
		kube: client, config: cfg, logger: logger, ids: run.NewIDSource(), now: time.Now,
		pollInterval: defaultPollInterval,
	}
}

func (o *Orchestrator) Run(ctx context.Context) error {
	namespaces, err := o.namespaces(ctx)
	if err != nil {
		return err
	}
	if o.config.Mode == config.ModeCleanup {
		var all error
		for _, ns := range namespaces {
			if err := o.kube.CleanupManagedInstallation(ctx, ns, o.config.ClusterName); err != nil {
				all = errors.Join(all, fmt.Errorf("cleanup %s: %w", ns, err))
			} else {
				o.logger.Info("managed cleanup completed", "cluster", o.config.ClusterName, "namespace", ns)
			}
		}
		return all
	}
	password, err := o.kube.SecretValue(ctx, o.config.ResticSecretNamespace, o.config.ResticSecretName, o.config.ResticSecretKey)
	if err != nil {
		return err
	}

	// Inventory precedes every dispatch. Terminal inspections whose source is no
	// longer enabled are consumed first; the refreshed inventory below is also a
	// fresh capacity budget. Enabled PVCs consume their exact result while
	// reconciling that PVC.
	inv, err := o.inventory(ctx, namespaces)
	if err != nil {
		return err
	}
	var all error
	if err := o.consumeTerminalInspections(ctx, inv); err != nil {
		all = errors.Join(all, err)
	}
	uncertain := inv.uncertain
	inv, err = o.inventory(ctx, namespaces)
	if err != nil {
		return errors.Join(all, err)
	}
	inv.applyUncertain(uncertain)
	for _, ns := range namespaces {
		pvcs, err := o.kube.ListEnabledPVCs(ctx, ns)
		if err != nil {
			all = errors.Join(all, fmt.Errorf("discover enabled PVCs in %s: %w", ns, err))
			continue
		}
		if len(pvcs) == 0 {
			continue
		}
		if err := o.prepareNamespace(ctx, ns, password); err != nil {
			all = errors.Join(all, fmt.Errorf("prepare %s: %w", ns, err))
			continue
		}
		if err := o.runNamespace(ctx, ns, inv); err != nil {
			all = errors.Join(all, err)
		}
	}
	return all
}

func (o *Orchestrator) namespaces(ctx context.Context) ([]string, error) {
	if o.config.Namespace != "" {
		return []string{o.config.Namespace}, nil
	}
	return o.kube.ListNamespaces(ctx)
}

func (o *Orchestrator) prepareNamespace(ctx context.Context, ns, password string) error {
	pv, pvc, err := kube.BuildManagedNFSInfrastructure(kube.ManagedNFSInfrastructureSpec{Namespace: ns, Instance: o.config.ClusterName, Server: o.config.NFSServer, Share: joinNFS(o.config.NFSPath, o.config.NFSSubpath), CSIDriver: o.config.NFSCSIDriver})
	if err != nil {
		return err
	}
	if err = o.kube.EnsureManagedNFSInfrastructure(ctx, pv, pvc, o.config.ClusterName); err != nil {
		return err
	}
	if err := o.kube.CreateManagedCredentialSecret(ctx, ns, o.config.ClusterName, password); err != nil {
		return err
	}
	o.logger.Info("namespace infrastructure ready", "cluster", o.config.ClusterName, "namespace", ns)
	return nil
}

func joinNFS(root, sub string) string {
	if root != "/" {
		root = strings.TrimRight(root, "/")
	}
	sub = strings.Trim(strings.TrimSpace(sub), "/")
	if sub == "" {
		return root
	}
	if root == "/" {
		return root + sub
	}
	return root + "/" + sub
}
