package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	corev1 "k8s.io/api/core/v1"
)

type namespaceInventory struct {
	workers     []kube.ManagedWorker
	inspections []kube.ManagedInspection
}

type inventory struct {
	byNamespace map[string]namespaceInventory
	remaining   int
	uncertain   map[string]map[string]bool
}

func (o *Orchestrator) inventory(ctx context.Context, namespaces []string) (*inventory, error) {
	inv := &inventory{byNamespace: make(map[string]namespaceInventory, len(namespaces)), uncertain: make(map[string]map[string]bool)}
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
	inv.remaining = o.config.MaxWorkers - active
	return inv, nil
}

func (inv *inventory) canDispatch() bool { return inv.remaining > 0 }

func (inv *inventory) reserve() { inv.remaining-- }

// applyUncertain carries unresolved terminal inspection evidence across the
// mandatory refreshed inventory. It blocks only the identifiable PVC while
// reserving its global slot until an explicit future reconciliation succeeds.
func (inv *inventory) applyUncertain(uncertain map[string]map[string]bool) {
	for namespace, pvcs := range uncertain {
		for pvc := range pvcs {
			if inv.uncertain[namespace] == nil {
				inv.uncertain[namespace] = make(map[string]bool)
			}
			if !inv.uncertain[namespace][pvc] {
				inv.uncertain[namespace][pvc] = true
				inv.remaining--
			}
		}
	}
}

func (o *Orchestrator) runNamespace(ctx context.Context, ns string, inv *inventory) error {
	items, ok := inv.byNamespace[ns]
	if !ok {
		return fmt.Errorf("namespace %s is not in the dispatch inventory", ns)
	}
	pvcs, err := o.kube.ListEnabledPVCs(ctx, ns)
	if err != nil {
		return err
	}
	var all error
	for i := range pvcs {
		pvc := pvcs[i]
		activeInspection, err := o.validateActiveInspection(ctx, &pvc, items.inspections)
		if err != nil {
			all = errors.Join(all, fmt.Errorf("%s/%s: %w", ns, pvc.Name, err))
			continue
		}
		if inv.uncertain[ns][pvc.Name] {
			continue
		}
		if activeInspection || hasActiveWorker(pvc.Name, items.workers) {
			continue
		}
		reconciliation, err := o.reconcileTerminalWorkers(ctx, &pvc, items.workers)
		if err != nil {
			all = errors.Join(all, fmt.Errorf("%s/%s: %w", ns, pvc.Name, err))
		}
		if reconciliation.blocked {
			continue
		}
		if reconciliation.evidence == terminalEvidenceUncertain && (o.config.Mode != config.ModeNormal || !o.canRecoverUncertainBackup(&pvc, reconciliation.uncertain)) {
			continue
		}
		refreshed, err := o.kube.GetPVC(ctx, ns, pvc.Name)
		if err != nil {
			all = errors.Join(all, fmt.Errorf("%s/%s: %w", ns, pvc.Name, err))
			continue
		}
		pvc = *refreshed
		var created bool
		if o.config.Mode == config.ModeRestoreOnly {
			created, err = o.restore(ctx, &pvc, items.inspections, inv.canDispatch())
		} else {
			created, err = o.backup(ctx, &pvc, items.inspections, inv.canDispatch())
		}
		if err != nil {
			all = errors.Join(all, fmt.Errorf("%s/%s: %w", ns, pvc.Name, err))
			continue
		}
		if created {
			inv.reserve()
		}
	}
	return all
}

func hasActiveWorker(name string, workers []kube.ManagedWorker) bool {
	for _, worker := range workers {
		if worker.Identity.SourcePVC == name && !worker.Terminal {
			return true
		}
	}
	return false
}

// validateActiveInspection reattaches every active inspection through its
// immutable Job specification before capacity can cause the PVC to be skipped.
// A duplicate or malformed request is uncertain evidence: preserve it and
// return a PVC-scoped failure rather than treating the slot as harmless.
func (o *Orchestrator) validateActiveInspection(ctx context.Context, pvc *corev1.PersistentVolumeClaim, inspections []kube.ManagedInspection) (bool, error) {
	active := 0
	for _, item := range inspections {
		if item.Identity.SourcePVC != pvc.Name || item.Terminal {
			continue
		}
		active++
		if active > 1 {
			return false, fmt.Errorf("multiple active inspection Jobs exist for PVC")
		}
		request, err := inspectionRequestFromJob(item.Job)
		if err != nil {
			return false, fmt.Errorf("decode active inspection request: %w", err)
		}
		ref, err := repositoryRef(o.config.ClusterName, pvc.Namespace, pvc.Name)
		if err != nil {
			return false, err
		}
		if request.Operation != item.Identity.Operation || request.Repository != ref || request.RunID != item.Identity.RunID {
			return false, fmt.Errorf("active inspection request does not match immutable Job identity")
		}
		spec, err := o.inspectionSpec(pvc.Namespace, item.Job.Name, item.Identity, request)
		if err != nil {
			return false, err
		}
		if _, _, err := o.kube.ObserveInspectionJob(ctx, spec); err != nil {
			return false, fmt.Errorf("reattach active inspection: %w", err)
		}
		// Inventory is the capacity snapshot for this invocation. If the exact
		// inspection becomes terminal after that snapshot, conservatively retain
		// its slot and evidence here. The next refreshed inventory will classify
		// it as terminal, release the slot, and consume its result normally.
	}
	return active == 1, nil
}

func hasInspectionForPVC(name string, inspections []kube.ManagedInspection) bool {
	for _, inspection := range inspections {
		if inspection.Identity.SourcePVC == name {
			return true
		}
	}
	return false
}

// consumeTerminalInspections removes preflight history even if its source PVC
// has since been disabled or deleted. An unreadable result is retained and is
// reported; the refreshed inventory then reserves capacity for active work.
func (o *Orchestrator) consumeTerminalInspections(ctx context.Context, inv *inventory) error {
	var all error
	for ns, items := range inv.byNamespace {
		enabled, err := o.kube.ListEnabledPVCs(ctx, ns)
		if err != nil {
			all = errors.Join(all, fmt.Errorf("list enabled PVCs for terminal inspection cleanup in %s: %w", ns, err))
			continue
		}
		enabledByName := make(map[string]bool, len(enabled))
		for _, pvc := range enabled {
			enabledByName[pvc.Name] = true
		}
		for _, inspection := range items.inspections {
			if !inspection.Terminal || enabledByName[inspection.Identity.SourcePVC] {
				continue
			}
			if err := o.consumeTerminalInspection(ctx, ns, inspection); err != nil {
				if inv.uncertain[ns] == nil {
					inv.uncertain[ns] = make(map[string]bool)
				}
				inv.uncertain[ns][inspection.Identity.SourcePVC] = true
				all = errors.Join(all, fmt.Errorf("terminal inspection %s/%s: %w", ns, inspection.Job.Name, err))
			}
		}
	}
	return all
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
