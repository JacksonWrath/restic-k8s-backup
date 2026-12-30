package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
)

type namespaceInventory struct {
	workers     []kube.ManagedWorker
	inspections []kube.ManagedInspection
}

type inventory struct {
	byNamespace map[string]namespaceInventory
	activeByPVC map[string]bool
	remaining   int
}

func (o *Orchestrator) inventory(ctx context.Context, namespaces []string) (*inventory, error) {
	inv := &inventory{byNamespace: make(map[string]namespaceInventory, len(namespaces)), activeByPVC: make(map[string]bool), remaining: o.config.MaxWorkers}
	for _, ns := range namespaces {
		managed, err := o.kube.ListManagedWork(ctx, ns, kube.WorkerSelector{Instance: o.config.ClusterName})
		if err != nil {
			return nil, fmt.Errorf("inventory managed work in %s: %w", ns, err)
		}
		for _, worker := range managed.Workers {
			if !worker.Terminal {
				inv.activeByPVC[workSetKey(ns, worker.Identity.SourcePVC)] = true
				inv.remaining--
			}
		}
		for _, inspection := range managed.Inspections {
			if !inspection.Terminal {
				inv.activeByPVC[workSetKey(ns, inspection.Identity.SourcePVC)] = true
				inv.remaining--
			}
		}
		inv.byNamespace[ns] = namespaceInventory{workers: managed.Workers, inspections: managed.Inspections}
	}
	return inv, nil
}

func (inv *inventory) activeFor(namespace, pvc string) bool {
	return inv.activeByPVC[workSetKey(namespace, pvc)]
}

func (inv *inventory) workForPVC(namespace, pvc string) ([]kube.ManagedWorker, []kube.ManagedInspection) {
	items := inv.byNamespace[namespace]
	var workers []kube.ManagedWorker
	var inspections []kube.ManagedInspection
	for _, worker := range items.workers {
		if worker.Identity.SourcePVC == pvc {
			workers = append(workers, worker)
		}
	}
	for _, inspection := range items.inspections {
		if inspection.Identity.SourcePVC == pvc {
			inspections = append(inspections, inspection)
		}
	}
	return workers, inspections
}

// Later inventory refreshes list Jobs and Pods without discovering new PVCs
// or changing the annotation requests captured at invocation start.
func (o *Orchestrator) captureWorkSet(ctx context.Context, namespaces []string) ([]workSetItem, []string, error) {
	orderedNamespaces := append([]string(nil), namespaces...)
	sort.Strings(orderedNamespaces)
	var items []workSetItem
	var represented []string
	var all error
	for _, namespace := range orderedNamespaces {
		pvcs, err := o.kube.ListEnabledPVCs(ctx, namespace)
		if err != nil {
			all = errors.Join(all, fmt.Errorf("discover enabled PVCs in %s: %w", namespace, err))
			continue
		}
		sort.Slice(pvcs, func(i, j int) bool { return pvcs[i].Name < pvcs[j].Name })
		if len(pvcs) != 0 {
			represented = append(represented, namespace)
		}
		for i := range pvcs {
			items = append(items, workSetItem{pvc: *pvcs[i].DeepCopy()})
		}
	}
	return items, represented, all
}

// Disabled and missing sources never become work-set items. Terminal
// inspections still need exact consumption before releasing capacity.
func (o *Orchestrator) consumeInventoryOnlyTerminalInspections(ctx context.Context, inv *inventory, members map[string]bool, uncertain map[string]string) (bool, error) {
	var all error
	changed := false
	for namespace, managed := range inv.byNamespace {
		for _, inspection := range managed.inspections {
			pvc := workSetKey(namespace, inspection.Identity.SourcePVC)
			if !inspection.Terminal || members[pvc] {
				continue
			}
			key := workSetKey(namespace, inspection.Job.Name)
			if _, blocked := uncertain[key]; blocked {
				continue
			}
			if err := o.consumeTerminalInspection(ctx, namespace, inspection); err != nil {
				uncertain[key] = pvc
				all = errors.Join(all, fmt.Errorf("terminal inspection %s: %w", key, err))
				continue
			}
			changed = true
		}
	}
	return changed, all
}

func (o *Orchestrator) consumeTerminalInspection(ctx context.Context, namespace string, item kube.ManagedInspection) error {
	spec, err := o.reattachedInspectionSpec(namespace, item)
	if err != nil {
		return err
	}
	observed, pod, err := o.kube.ObserveInspectionJob(ctx, spec)
	if err != nil {
		return err
	}
	if !observed.Terminal {
		return fmt.Errorf("inspection Job %s is no longer terminal", item.Job.Name)
	}
	spec.PodUID = pod.UID
	if _, err := o.kube.InspectionResult(ctx, spec); err != nil {
		return err
	}
	return o.kube.DeleteInspectionJob(ctx, spec)
}
