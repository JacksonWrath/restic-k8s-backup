package orchestrator

import (
	"context"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
)

type namespaceInventory struct {
	workers     []kube.ManagedWorker
	inspections []kube.ManagedInspection
}

type inventory struct {
	byNamespace map[string]namespaceInventory
	active      int
	remaining   int
}

func (o *Orchestrator) inventory(ctx context.Context, namespaces []string) (*inventory, error) {
	inv := &inventory{byNamespace: make(map[string]namespaceInventory, len(namespaces))}
	active := 0
	for _, ns := range namespaces {
		managed, err := o.kube.ListManagedWork(ctx, ns, kube.WorkerSelector{Instance: o.config.ClusterName})
		if err != nil {
			return nil, fmt.Errorf("inventory managed work in %s: %w", ns, err)
		}
		for _, worker := range managed.Workers {
			if !worker.Terminal {
				active++
			}
		}
		for _, inspection := range managed.Inspections {
			if !inspection.Terminal {
				active++
			}
		}
		inv.byNamespace[ns] = namespaceInventory{workers: managed.Workers, inspections: managed.Inspections}
	}
	inv.active = active
	inv.remaining = o.config.MaxWorkers - active
	return inv, nil
}

func (inv *inventory) activeFor(namespace, pvc string) bool {
	items, found := inv.byNamespace[namespace]
	if !found {
		return false
	}
	for _, worker := range items.workers {
		if worker.Identity.SourcePVC == pvc && !worker.Terminal {
			return true
		}
	}
	for _, inspection := range items.inspections {
		if inspection.Identity.SourcePVC == pvc && !inspection.Terminal {
			return true
		}
	}
	return false
}

func (o *Orchestrator) consumeTerminalInspection(ctx context.Context, namespace string, item kube.ManagedInspection) error {
	request, err := inspectionRequestFromJob(item.Job)
	if err != nil {
		return err
	}
	ref, err := repositoryRef(o.config.ClusterName, namespace, item.Identity.SourcePVC)
	if err != nil {
		return err
	}
	if request.Operation != item.Identity.Operation || request.Repository != ref || request.RunID != item.Identity.RunID {
		return fmt.Errorf("inspection request does not match immutable Job identity")
	}
	spec, err := o.inspectionSpec(namespace, item.Job.Name, item.Identity, request)
	if err != nil {
		return err
	}
	if _, err := o.kube.InspectionResult(ctx, spec); err != nil {
		return err
	}
	return o.kube.DeleteInspectionJob(ctx, spec)
}
