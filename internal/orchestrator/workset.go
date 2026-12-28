package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
)

// workSetItem is deliberately a small, concrete invocation state record. The
// PVC object is the fixed discovery identity; every mutation decision refreshes
// the exact PVC from Kubernetes.
type workSetItem struct {
	pvc      corev1.PersistentVolumeClaim
	state    workSetState
	followup workSetFollowup
	retry    bool
	cleanup  bool
	heldSlot bool
}

type workSetState uint8

const (
	workSetPending workSetState = iota
	workSetRunning
	workSetTerminal
	workSetVerificationBlocked
)

type workSetFollowup uint8

const (
	workSetNoFollowup workSetFollowup = iota
	workSetDueEvaluated
	workSetTerminalResultRecovery
)

type workSetCompletion struct {
	key             string
	outcome         pvcLifecycleOutcome
	err             error
	existingWorker  bool
	staleInspection bool
}

func workSetKey(namespace, name string) string { return namespace + "/" + name }

// captureWorkSet is the only enabled-PVC discovery in a normal or restore
// invocation. Later inventory refreshes deliberately list only managed Jobs.
func (o *Orchestrator) captureWorkSet(ctx context.Context, namespaces []string) ([]workSetItem, []string, error) {
	orderedNamespaces := append([]string(nil), namespaces...)
	sort.Strings(orderedNamespaces)
	items := make([]workSetItem, 0)
	represented := make([]string, 0, len(orderedNamespaces))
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
			_, retry := pvcs[i].Annotations[run.AnnotationVerificationRetry]
			_, cleanup := pvcs[i].Annotations[run.AnnotationVerificationCleanup]
			items = append(items, workSetItem{pvc: *pvcs[i].DeepCopy(), state: workSetPending, retry: retry, cleanup: cleanup})
		}
	}
	return items, represented, all
}

// runWorkSet owns global work-conserving slot supervision. The runner itself
// owns a continuous per-PVC reservation; this supervisor accounts for the
// brief inspection-to-worker handoff in which no Job is visible to inventory.
func (o *Orchestrator) runWorkSet(ctx context.Context, namespaces []string, items []workSetItem) error {
	if len(items) == 0 {
		inv, err := o.inventory(ctx, namespaces)
		if err != nil {
			return err
		}
		_, err = o.consumeInventoryOnlyTerminalInspections(ctx, inv, nil, make(map[string]bool))
		return err
	}
	completions := make(chan workSetCompletion, len(items))
	running := make(map[string]bool, len(items))
	reportedInventoryInspection := make(map[string]bool)
	var all error

	for {
		if err := ctx.Err(); err != nil {
			return errors.Join(all, err)
		}
		if workSetComplete(items) {
			return all
		}

		inv, err := o.inventory(ctx, namespaces)
		if err != nil {
			// Inventory spans multiple Kubernetes resource lists. If caller
			// cancellation interrupts that observation boundary, preserve both
			// the exact discovery error and the cancellation cause.
			return errors.Join(all, err, ctx.Err())
		}
		if changed, err := o.consumeInventoryOnlyTerminalInspections(ctx, inv, items, reportedInventoryInspection); err != nil {
			all = errors.Join(all, err)
			if changed {
				// The following exact refresh is mandatory after a terminal transition.
				continue
			}
		} else if changed {
			continue
		}

		progressed := false
		// Exact terminal worker result projection and stale inspection cleanup are
		// non-dispatch transitions. They remain permitted while every slot is busy.
		for index := range items {
			item := &items[index]
			if item.state != workSetPending {
				continue
			}
			key := workSetKey(item.pvc.Namespace, item.pvc.Name)
			workers, inspections := workForPVC(inv, item.pvc.Namespace, item.pvc.Name)
			if err := validatePVCWorkMultiplicity(workers, inspections); err != nil {
				item.state = o.failedStartState(item)
				all = errors.Join(all, fmt.Errorf("%s: %w", key, err))
				progressed = true
				continue
			}
			if !item.retry && !item.cleanup && len(workers) != 0 && workers[0].Terminal && item.followup != workSetTerminalResultRecovery {
				if err := o.startWorkSetLifecycle(ctx, item, workers[0], nil, completions, running); err != nil {
					item.state = workSetTerminal
					all = errors.Join(all, fmt.Errorf("%s: %w", key, err))
				} else {
					progressed = true
				}
			}
		}
		if progressed {
			continue
		}

		// Reattach active work before considering new dispatch. Existing activity
		// is already included in inventory even when max-workers was reduced.
		for index := range items {
			item := &items[index]
			if item.state != workSetPending {
				continue
			}
			workers, inspections := workForPVC(inv, item.pvc.Namespace, item.pvc.Name)
			if len(workers) == 1 && !workers[0].Terminal {
				if err := o.startWorkSetLifecycle(ctx, item, workers[0], inspectionPointer(inspections), completions, running); err != nil {
					item.state = o.failedStartState(item)
					all = errors.Join(all, fmt.Errorf("%s: %w", workSetKey(item.pvc.Namespace, item.pvc.Name), err))
				} else {
					progressed = true
				}
				continue
			}
			if len(inspections) == 1 && !inspections[0].Terminal {
				if err := o.startWorkSetLifecycle(ctx, item, kube.ManagedWorker{}, &inspections[0], completions, running); err != nil {
					item.state = o.failedStartState(item)
					all = errors.Join(all, fmt.Errorf("%s: %w", workSetKey(item.pvc.Namespace, item.pvc.Name), err))
				} else {
					progressed = true
				}
			}
		}
		if progressed {
			continue
		}

		available, blocked := o.workSetAvailable(inv, items)
		// A live handoff has first claim on the slot it held. A retry found
		// at startup or recovered from a terminal Job must wait its turn.
		// Interrupted first-pass cleanup also reserves a slot before ordinary
		// scheduling, even when its original Job is already gone.
		for _, heldSlot := range []bool{true, false} {
			for i := range items {
				item := &items[i]
				if available <= 0 {
					break
				}
				if (!item.retry && !item.cleanup) || item.state != workSetPending || item.heldSlot != heldSlot {
					continue
				}
				workers, inspections := workForPVC(inv, item.pvc.Namespace, item.pvc.Name)
				var worker kube.ManagedWorker
				if len(workers) == 1 {
					worker = workers[0]
				}
				if err := o.startWorkSetLifecycle(ctx, item, worker, inspectionPointer(inspections), completions, running); err != nil {
					item.state = o.failedStartState(item)
					if item.state == workSetVerificationBlocked {
						available--
					}
					all = errors.Join(all, fmt.Errorf("%s: %w", workSetKey(item.pvc.Namespace, item.pvc.Name), err))
				} else {
					available--
				}
				progressed = true
			}
		}
		for index := range items {
			item := &items[index]
			if item.state != workSetPending || item.retry || item.cleanup {
				continue
			}
			workers, inspections := workForPVC(inv, item.pvc.Namespace, item.pvc.Name)
			if len(workers) != 0 && item.followup != workSetTerminalResultRecovery {
				continue
			}
			// A terminal inspection from an earlier invocation has no in-memory
			// reservation. Keep its result until the PVC can reserve a slot and
			// pass it directly to the worker that the inspection authorizes.
			if len(inspections) == 1 && inspections[0].Terminal && available <= 0 {
				continue
			}
			if len(inspections) == 1 && !inspections[0].Terminal {
				continue
			}

			// The normal-mode no-op prefilter is intentionally after terminal
			// evidence reconciliation and before allocating an inspection slot.
			if len(inspections) == 0 && o.config.Mode == config.ModeNormal {
				fresh, getErr := o.refreshWorkSetPVC(ctx, item)
				if getErr != nil {
					item.state = workSetTerminal
					all = errors.Join(all, fmt.Errorf("%s: refresh PVC: %w", workSetKey(item.pvc.Namespace, item.pvc.Name), getErr))
					progressed = true
					continue
				}
				state, stateErr := o.parseBackupState(fresh)
				if stateErr != nil {
					stateErr = o.backupFailure(ctx, fresh, "", stateErr, run.ProblemPVCValidationFailed)
					item.state = workSetTerminal
					all = errors.Join(all, fmt.Errorf("%s: %w", workSetKey(item.pvc.Namespace, item.pvc.Name), stateErr))
					progressed = true
					continue
				}
				if state.current == "" && !state.force && state.hasBackup && o.now().UTC().Before(state.backupAt.Add(o.config.BackupInterval)) {
					item.state = workSetTerminal
					progressed = true
					continue
				}
			}
			if available <= 0 {
				continue
			}
			if err := o.startWorkSetLifecycle(ctx, item, kube.ManagedWorker{}, inspectionPointer(inspections), completions, running); err != nil {
				item.state = workSetTerminal
				all = errors.Join(all, fmt.Errorf("%s: %w", workSetKey(item.pvc.Namespace, item.pvc.Name), err))
			} else {
				available--
				progressed = true
			}
		}
		if progressed {
			continue
		}

		if len(running) == 0 {
			if blocked > 0 && blocked >= o.config.MaxWorkers {
				return errors.Join(all, fmt.Errorf("unresolved verification work holds all worker slots"))
			}
			// Pending work can be blocked only by inventory-only active work or a
			// reduced limit. Poll rather than returning and making a later Cron wake
			// the ordinary continuation boundary.
			if err := o.waitForWorkSetPoll(ctx); err != nil {
				return errors.Join(all, err)
			}
			continue
		}

		select {
		case completion := <-completions:
			delete(running, completion.key)
			for index := range items {
				item := &items[index]
				if workSetKey(item.pvc.Namespace, item.pvc.Name) != completion.key {
					continue
				}
				if completion.err != nil {
					all = errors.Join(all, fmt.Errorf("%s: %w", completion.key, completion.err))
				}
				if completion.outcome.State == pvcLifecycleRetryRetired {
					item.retry = false
				}
				if item.cleanup && completion.outcome.State == pvcLifecycleSucceeded {
					item.cleanup = false
					item.state = workSetPending
				} else if completion.outcome.State == pvcLifecycleVerificationBlocked {
					item.state = workSetVerificationBlocked
				} else if completion.outcome.State == pvcLifecycleRetryPending {
					// Only a recovered backup can still need this invocation's
					// due check after its verification handoff retires.
					if !completion.existingWorker {
						item.followup = workSetDueEvaluated
					}
					item.retry = true
					item.state = workSetPending
				} else if completion.existingWorker && o.config.Mode == config.ModeNormal && completion.outcome.State == pvcLifecycleRecoveryRequired && item.followup == workSetNoFollowup {
					// A missing or invalid backup result is recoverable only through
					// an exact current-run inspection. Keep the terminal worker as
					// evidence, then give that inspection one controlled chance.
					item.followup = workSetTerminalResultRecovery
					item.state = workSetPending
				} else if completion.staleInspection && completion.outcome.State == pvcLifecycleNoop {
					item.state = workSetPending
				} else if item.followup == workSetNoFollowup && o.config.Mode == config.ModeNormal && completion.canReevaluateBackup() {
					item.followup = workSetDueEvaluated
					item.state = workSetPending
				} else {
					item.state = workSetTerminal
				}
				break
			}
		case <-ctx.Done():
			return errors.Join(all, ctx.Err())
		case <-time.After(o.pollInterval):
		}
	}
}

func (o *Orchestrator) failedStartState(item *workSetItem) workSetState {
	// A failed recovery read or conflicting inventory leaves the reservation
	// unresolved even if the last active Job finishes before the next inventory.
	if item.cleanup || (item.retry && o.config.Mode == config.ModeNormal) {
		return workSetVerificationBlocked
	}
	return workSetTerminal
}

func (c workSetCompletion) canReevaluateBackup() bool {
	switch c.outcome.State {
	case pvcLifecycleRetryRetired:
		return true
	case pvcLifecycleSucceeded:
		return c.existingWorker
	case pvcLifecycleSafelyFailed:
		// A failed application restore can leave a partially written target.
		return c.existingWorker && c.outcome.Worker != nil && c.outcome.Worker.Operation == run.OperationBackup
	}
	return false
}

func workSetComplete(items []workSetItem) bool {
	for index := range items {
		if items[index].state != workSetTerminal && items[index].state != workSetVerificationBlocked {
			return false
		}
	}
	return true
}

func workForPVC(inv *inventory, namespace, pvc string) ([]kube.ManagedWorker, []kube.ManagedInspection) {
	items := inv.byNamespace[namespace]
	var workers []kube.ManagedWorker
	for _, worker := range items.workers {
		if worker.Identity.SourcePVC == pvc {
			workers = append(workers, worker)
		}
	}
	var inspections []kube.ManagedInspection
	for _, inspection := range items.inspections {
		if inspection.Identity.SourcePVC == pvc {
			inspections = append(inspections, inspection)
		}
	}
	return workers, inspections
}

func validatePVCWorkMultiplicity(workers []kube.ManagedWorker, inspections []kube.ManagedInspection) error {
	active := 0
	for _, worker := range workers {
		if !worker.Terminal {
			active++
		}
	}
	for _, inspection := range inspections {
		if !inspection.Terminal {
			active++
		}
	}
	if active > 1 {
		return fmt.Errorf("multiple active workers or inspections exist for PVC")
	}
	if len(workers) > 1 || len(inspections) > 1 {
		return fmt.Errorf("multiple managed worker or inspection records exist for PVC")
	}
	return nil
}

func inspectionPointer(items []kube.ManagedInspection) *kube.ManagedInspection {
	if len(items) == 0 {
		return nil
	}
	return &items[0]
}

func (o *Orchestrator) workSetAvailable(inv *inventory, items []workSetItem) (available, blocked int) {
	available = o.config.MaxWorkers - inv.active
	for index := range items {
		item := &items[index]
		if item.state == workSetVerificationBlocked {
			blocked++
		} else if item.state != workSetRunning {
			continue
		}
		if !inv.activeFor(item.pvc.Namespace, item.pvc.Name) {
			available--
		}
	}
	return available, blocked
}

func (o *Orchestrator) waitForWorkSetPoll(ctx context.Context) error {
	timer := time.NewTimer(o.pollInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// consumeInventoryOnlyTerminalInspections keeps stale read-only Jobs from
// becoming history. Disabled and missing sources never become work-set items.
func (o *Orchestrator) consumeInventoryOnlyTerminalInspections(ctx context.Context, inv *inventory, items []workSetItem, reported map[string]bool) (bool, error) {
	inWorkSet := make(map[string]bool, len(items))
	for index := range items {
		inWorkSet[workSetKey(items[index].pvc.Namespace, items[index].pvc.Name)] = true
	}
	var all error
	changed := false
	for namespace, managed := range inv.byNamespace {
		for _, inspection := range managed.inspections {
			if !inspection.Terminal || inWorkSet[workSetKey(namespace, inspection.Identity.SourcePVC)] {
				continue
			}
			if err := o.consumeTerminalInspection(ctx, namespace, inspection); err != nil {
				key := workSetKey(namespace, inspection.Identity.SourcePVC) + "/" + inspection.Job.Name
				if !reported[key] {
					reported[key] = true
					all = errors.Join(all, fmt.Errorf("terminal inspection %s/%s: %w", namespace, inspection.Job.Name, err))
				}
				continue
			}
			changed = true
		}
	}
	return changed, all
}

func (o *Orchestrator) refreshWorkSetPVC(ctx context.Context, item *workSetItem) (*corev1.PersistentVolumeClaim, error) {
	fresh, err := o.kube.RefreshPVC(ctx, &item.pvc)
	if err != nil {
		return nil, err
	}
	if _, present := fresh.Annotations[run.AnnotationVerificationRetry]; present != item.retry {
		return nil, fmt.Errorf("verification retry state changed during dispatch")
	}
	if raw, present := fresh.Annotations[run.AnnotationVerificationCleanup]; present != item.cleanup || (present && raw != item.pvc.Annotations[run.AnnotationVerificationCleanup]) {
		return nil, fmt.Errorf("verification cleanup state changed during dispatch")
	}
	return fresh, nil
}

func (o *Orchestrator) startWorkSetLifecycle(ctx context.Context, item *workSetItem, worker kube.ManagedWorker, inspection *kube.ManagedInspection, completions chan<- workSetCompletion, running map[string]bool) error {
	key := workSetKey(item.pvc.Namespace, item.pvc.Name)
	if running[key] {
		return fmt.Errorf("PVC lifecycle is already running")
	}
	fresh, err := o.refreshWorkSetPVC(ctx, item)
	if err != nil {
		return fmt.Errorf("refresh PVC: %w", err)
	}
	plan, existingWorker, staleInspection, err := o.workSetLifecyclePlan(fresh, worker, inspection)
	if err != nil {
		if item.cleanup {
			return o.backupFailure(ctx, fresh, "", err, run.ProblemCleanupFailed)
		}
		if worker.Job != nil {
			if worker.Identity.Operation == run.OperationBackup {
				return o.backupFailure(ctx, fresh, worker.Identity.RunID, err, run.ProblemWorkerFailed)
			}
			return err
		}
		if o.config.Mode == config.ModeNormal && (inspection == nil || inspection.Identity.Operation == run.OperationBackup) {
			reason := run.ProblemRepositoryInspectionFailed
			if _, validationErr := o.parseBackupState(fresh); validationErr != nil {
				reason = run.ProblemPVCValidationFailed
			}
			return o.backupFailure(ctx, fresh, "", err, reason)
		}
		return err
	}
	item.state = workSetRunning
	// Only a terminal first worker can enter reconciliation without a slot.
	item.heldSlot = item.retry || item.cleanup || !worker.Terminal
	running[key] = true
	go func() {
		outcome, lifecycleErr := o.runPVCLifecycle(ctx, fresh, plan)
		completions <- workSetCompletion{key: key, outcome: outcome, err: lifecycleErr, existingWorker: existingWorker, staleInspection: staleInspection}
	}()
	return nil
}

func (o *Orchestrator) workSetLifecyclePlan(pvc *corev1.PersistentVolumeClaim, worker kube.ManagedWorker, inspection *kube.ManagedInspection) (pvcLifecyclePlan, bool, bool, error) {
	if raw, ok := pvc.Annotations[run.AnnotationVerificationCleanup]; ok {
		if observed(pvc, run.AnnotationVerificationRetry) != nil || inspection != nil {
			return pvcLifecyclePlan{}, false, false, fmt.Errorf("competing work during verification cleanup")
		}
		pins, err := o.readVerificationCleanup(pvc, raw, worker)
		return pvcLifecyclePlan{Cleanup: &pins}, false, false, err
	}
	if raw, ok := pvc.Annotations[run.AnnotationVerificationRetry]; ok {
		if o.config.Mode != config.ModeNormal || inspection != nil {
			return pvcLifecyclePlan{}, false, false, fmt.Errorf("pending verification retry requires normal backup recovery without competing work")
		}
		retry, err := o.readVerificationRetry(pvc, raw, worker)
		return pvcLifecyclePlan{Retry: &retry}, false, false, err
	}
	if worker.Job != nil {
		expectedName := resourceName(string(worker.Identity.Operation), pvc.Name, worker.Identity.RunID)
		if worker.Job.Name != expectedName || worker.Identity.SourcePVC != pvc.Name {
			return pvcLifecyclePlan{}, true, false, fmt.Errorf("worker identity does not have its deterministic resource name")
		}
		spec := kube.ReattachedWorkerSpec{Name: worker.Job.Name, JobUID: worker.Job.UID, Namespace: pvc.Namespace, Identity: worker.Identity, Image: o.config.ResticImage, ActiveDeadline: o.config.WorkerActiveDeadline}
		switch worker.Identity.Operation {
		case run.OperationBackup:
			spec.ClonePVCName = resourceName("clone", pvc.Name, worker.Identity.RunID)
			spec.VerificationPVCName = resourceName("verify", pvc.Name, worker.Identity.RunID)
			spec.VerificationPVCOptional = true
		case run.OperationRestore:
			spec.TargetPVCName = pvc.Name
			// Older Jobs predate the pin. For new Jobs a same-name
			// replacement cannot inherit the original target's evidence.
			if uid, pinned := worker.Job.Spec.Template.Annotations[kube.RestoreTargetUIDAnnotation]; pinned {
				if uid == "" || uid != string(pvc.UID) {
					return pvcLifecyclePlan{}, true, false, fmt.Errorf("restore target PVC was replaced")
				}
				spec.TargetPVCUID = pvc.UID
			}
		default:
			return pvcLifecyclePlan{}, true, false, fmt.Errorf("unsupported worker operation %q", worker.Identity.Operation)
		}
		return pvcLifecyclePlan{ReattachedWorker: &worker, ReattachedSpec: &spec}, true, false, nil
	}

	if inspection != nil {
		request, err := inspectionRequestFromJob(inspection.Job)
		if err != nil {
			return pvcLifecyclePlan{}, false, false, err
		}
		ref, err := repositoryRef(o.config.ClusterName, pvc.Namespace, pvc.Name)
		if err != nil {
			return pvcLifecyclePlan{}, false, false, err
		}
		if request.Operation != inspection.Identity.Operation || request.Repository != ref || request.RunID != inspection.Identity.RunID {
			return pvcLifecyclePlan{}, false, false, fmt.Errorf("inspection request does not match immutable Job identity")
		}
		current, err := o.inspectionIntentCurrent(pvc, request)
		if err != nil {
			return pvcLifecyclePlan{}, false, false, err
		}
		spec, err := o.inspectionSpec(pvc.Namespace, inspection.Job.Name, inspection.Identity, request)
		if err != nil {
			return pvcLifecyclePlan{}, false, false, err
		}
		authorize := o.workSetAuthorization(pvc, request)
		if !current {
			authorize = func(context.Context, repository.InspectionResult) (pvcWorkerAuthorization, error) {
				return pvcWorkerAuthorization{}, nil
			}
		}
		return pvcLifecyclePlan{Inspection: &pvcInspectionReservation{Spec: spec, Source: pvcInspectionReattached}, AuthorizeWorker: authorize}, false, !current, nil
	}

	reservation, request, err := o.newWorkSetInspection(pvc)
	if err != nil {
		return pvcLifecyclePlan{}, false, false, err
	}
	return pvcLifecyclePlan{Inspection: reservation, AuthorizeWorker: o.workSetAuthorization(pvc, request)}, false, false, nil
}

func (o *Orchestrator) inspectionIntentCurrent(pvc *corev1.PersistentVolumeClaim, request repository.InspectionRequest) (bool, error) {
	if o.config.Mode == config.ModeRestoreOnly {
		requested, err := config.RestoreSnapshotOverride(pvc.Annotations)
		if err != nil {
			return false, err
		}
		return request.Operation == run.OperationRestore && request.CurrentRunID == "" && request.RequestedSnapshotID == requested, nil
	}
	state, err := o.parseBackupState(pvc)
	if err != nil {
		return false, err
	}
	return request.Operation == run.OperationBackup && request.CurrentRunID == state.current && request.RequestedSnapshotID == "", nil
}

func (o *Orchestrator) newWorkSetInspection(pvc *corev1.PersistentVolumeClaim) (*pvcInspectionReservation, repository.InspectionRequest, error) {
	ref, err := repositoryRef(o.config.ClusterName, pvc.Namespace, pvc.Name)
	if err != nil {
		return nil, repository.InspectionRequest{}, err
	}
	id, err := o.ids.New()
	if err != nil {
		return nil, repository.InspectionRequest{}, err
	}
	request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: id, Repository: ref}
	if o.config.Mode == config.ModeRestoreOnly {
		requested, err := config.RestoreSnapshotOverride(pvc.Annotations)
		if err != nil {
			return nil, repository.InspectionRequest{}, err
		}
		request.Operation, request.RequestedSnapshotID = run.OperationRestore, requested
	} else {
		state, err := o.parseBackupState(pvc)
		if err != nil {
			return nil, repository.InspectionRequest{}, err
		}
		request.Operation, request.CurrentRunID = run.OperationBackup, state.current
	}
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: request.Operation}
	spec, err := o.inspectionSpec(pvc.Namespace, resourceName("inspect", pvc.Name, id), identity, request)
	if err != nil {
		return nil, repository.InspectionRequest{}, err
	}
	return &pvcInspectionReservation{Spec: spec, Source: pvcInspectionFresh}, request, nil
}

func (o *Orchestrator) workSetAuthorization(pvc *corev1.PersistentVolumeClaim, request repository.InspectionRequest) func(context.Context, repository.InspectionResult) (pvcWorkerAuthorization, error) {
	if request.Operation == run.OperationRestore {
		return func(ctx context.Context, result repository.InspectionResult) (pvcWorkerAuthorization, error) {
			ref, err := repositoryRef(o.config.ClusterName, pvc.Namespace, pvc.Name)
			if err != nil {
				return pvcWorkerAuthorization{}, err
			}
			return o.authorizeRestoreWorker(ctx, pvc, ref, request.RequestedSnapshotID, result)
		}
	}
	return func(ctx context.Context, result repository.InspectionResult) (pvcWorkerAuthorization, error) {
		return o.authorizeBackupWorker(ctx, pvc, result, true)
	}
}
