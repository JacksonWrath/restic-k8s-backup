package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
)

// pvcLifecycleState is the small, explicit result vocabulary at the
// inspection-to-worker reservation boundary.  It deliberately does not expose
// loosely-related created and ready flags: a caller either retained evidence,
// reached a safely resolved terminal state, or is blocked on evidence that
// must remain for a later invocation.
type pvcLifecycleState uint8

const (
	pvcLifecycleSucceeded pvcLifecycleState = iota
	pvcLifecycleSafelyFailed
	pvcLifecycleBlocked
	pvcLifecycleRecoveryRequired
	pvcLifecycleNoop
	pvcLifecycleRetryPending
	pvcLifecycleVerificationBlocked
	pvcLifecycleRetryRetired
)

// pvcLifecycleOutcome describes the terminal ownership of one reservation.
// A resolved failure has had every valid milestone projected and its exact
// resources cleaned; a blocked result always leaves the uncertain evidence in
// Kubernetes.
type pvcLifecycleOutcome struct {
	State   pvcLifecycleState
	Worker  *kube.ManagedIdentity
	Message string
}

// pvcInspectionReservation records whether the exact inspection was created
// by this invocation or reattached after an interruption.  Both forms use the
// same reconstructed contract and wait path; the provenance is retained only
// for diagnostics and tests.
type pvcInspectionReservation struct {
	Spec   kube.InspectionJobSpec
	Source pvcInspectionSource
}

type pvcInspectionSource uint8

const (
	pvcInspectionFresh pvcInspectionSource = iota
	pvcInspectionReattached
)

// pvcWorkerAuthorization is returned by the operation-owning policy after a
// safe inspection.  The runner creates and waits for the WorkerSpec itself so
// its inspection reservation remains held until terminal projection and
// cleanup.  A policy can also resolve the PVC without a mutating worker (for
// example, after recovery has made it not due).
type pvcWorkerAuthorization struct {
	Worker          *kube.WorkerSpec
	OnCreateFailure func(context.Context) error
}

// pvcLifecyclePlan supplies only the exact work evidence and the operation
// policy handoff.  Backup and restore retain responsibility for interpreting
// inspection results, one-shot annotation timing, and resource construction.
// A reattached worker is mutually exclusive with an inspection reservation.
type pvcLifecyclePlan struct {
	Cleanup          *verificationCleanup
	Retry            *verificationRetry
	Inspection       *pvcInspectionReservation
	ReattachedWorker *kube.ManagedWorker
	ReattachedSpec   *kube.ReattachedWorkerSpec
	AuthorizeWorker  func(context.Context, repository.InspectionResult) (pvcWorkerAuthorization, error)
}

// runPVCLifecycle holds one PVC's capacity reservation continuously from an
// exact inspection through the worker it authorizes.  It is intentionally
// independent from the future work-set supervisor: callers provide one
// already-selected PVC and exact existing evidence.
func (o *Orchestrator) runPVCLifecycle(ctx context.Context, pvc *corev1.PersistentVolumeClaim, plan pvcLifecyclePlan) (pvcLifecycleOutcome, error) {
	if pvc == nil {
		return pvcLifecycleOutcome{State: pvcLifecycleBlocked}, fmt.Errorf("PVC is required")
	}
	if plan.Cleanup != nil {
		if err := o.finishFirstVerificationCleanup(ctx, pvc, *plan.Cleanup); err != nil {
			return pvcLifecycleOutcome{State: pvcLifecycleVerificationBlocked}, o.backupFailure(ctx, pvc, plan.Cleanup.RunID, err, run.ProblemCleanupFailed)
		}
		return pvcLifecycleOutcome{State: pvcLifecycleSucceeded}, nil
	}
	if plan.Retry != nil {
		err := o.continueVerification(ctx, pvc, *plan.Retry)
		var retired *retiredVerification
		if errors.As(err, &retired) {
			// The slot is free, but the initial shortfall still fails this invocation.
			return pvcLifecycleOutcome{State: pvcLifecycleRetryRetired}, err
		}
		return pvcLifecycleOutcome{State: pvcLifecycleVerificationBlocked}, err
	}
	if plan.Inspection != nil && plan.ReattachedWorker != nil {
		return pvcLifecycleOutcome{State: pvcLifecycleBlocked}, fmt.Errorf("PVC lifecycle cannot have both inspection and reattached worker")
	}
	if plan.Inspection == nil && plan.ReattachedWorker == nil {
		return pvcLifecycleOutcome{State: pvcLifecycleBlocked}, fmt.Errorf("PVC lifecycle requires exact inspection or reattached worker")
	}

	if plan.ReattachedWorker != nil {
		if plan.ReattachedSpec == nil {
			return pvcLifecycleOutcome{State: pvcLifecycleBlocked}, fmt.Errorf("reattached worker requires independently reconstructed contract")
		}
		if plan.ReattachedWorker.Job == nil || plan.ReattachedWorker.Job.Name != plan.ReattachedSpec.Name || plan.ReattachedWorker.Job.Namespace != plan.ReattachedSpec.Namespace || plan.ReattachedWorker.Identity != plan.ReattachedSpec.Identity {
			return pvcLifecycleOutcome{State: pvcLifecycleBlocked}, fmt.Errorf("reattached worker evidence does not match reconstructed contract")
		}
		worker, _, err := o.kube.WaitForReattachedManagedWorker(ctx, *plan.ReattachedSpec, o.pollInterval)
		if err != nil {
			if plan.ReattachedWorker.Identity.Operation == run.OperationBackup {
				err = o.backupFailure(ctx, pvc, plan.ReattachedWorker.Identity.RunID, err, run.ProblemWorkerFailed)
			}
			return pvcLifecycleOutcome{State: pvcLifecycleBlocked, Worker: &plan.ReattachedWorker.Identity}, err
		}
		return o.finishPVCLifecycleWorker(ctx, pvc, worker)
	}

	inspectionFailure := func(err error, reasons ...run.ProblemReason) (pvcLifecycleOutcome, error) {
		if plan.Inspection.Spec.Identity.Operation == run.OperationBackup {
			err = o.backupFailure(ctx, pvc, "", err, reasons...)
		}
		return pvcLifecycleOutcome{State: pvcLifecycleBlocked}, err
	}
	if plan.Inspection.Source == pvcInspectionFresh {
		if _, err := o.kube.CreateInspectionJob(ctx, plan.Inspection.Spec); err != nil {
			return inspectionFailure(err, run.ProblemRepositoryInspectionFailed)
		}
	}
	_, _, err := o.kube.WaitForInspectionJob(ctx, plan.Inspection.Spec, o.pollInterval)
	if err != nil {
		return inspectionFailure(err, run.ProblemRepositoryInspectionFailed)
	}
	result, err := o.kube.InspectionResult(ctx, plan.Inspection.Spec)
	if err != nil {
		return inspectionFailure(err, run.ProblemRepositoryInspectionFailed)
	}
	// The inspection is read-only preflight history.  Delete it only after its
	// bounded result is safely consumed, before entering the policy boundary.
	if err := o.kube.DeleteInspectionJob(ctx, plan.Inspection.Spec); err != nil {
		if result.Status == repository.InspectionRepositoryError {
			return inspectionFailure(err, run.ProblemRepositoryInspectionFailed, run.ProblemCleanupFailed)
		}
		return inspectionFailure(err, run.ProblemCleanupFailed)
	}
	o.logger.Info("inspection result consumed", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", plan.Inspection.Spec.Identity.Operation, "run_id", plan.Inspection.Spec.Identity.RunID, "status", result.Status, "reattached", plan.Inspection.Source == pvcInspectionReattached)

	if plan.AuthorizeWorker == nil {
		return pvcLifecycleOutcome{State: pvcLifecycleBlocked}, fmt.Errorf("inspection lifecycle requires worker authorization")
	}
	authorization, err := plan.AuthorizeWorker(ctx, result)
	if err != nil {
		state := pvcLifecycleSafelyFailed
		if lifecycleAuthorizationBlocked(err) {
			state = pvcLifecycleBlocked
		}
		return pvcLifecycleOutcome{State: state, Message: err.Error()}, err
	}
	if authorization.Worker == nil {
		return pvcLifecycleOutcome{State: pvcLifecycleNoop}, nil
	}
	created, err := o.kube.CreateWorker(ctx, *authorization.Worker)
	if err != nil {
		reasons := []run.ProblemReason{run.ProblemWorkerFailed}
		if authorization.OnCreateFailure != nil {
			if cleanupErr := authorization.OnCreateFailure(ctx); cleanupErr != nil {
				err = joinLifecycleError(err, cleanupErr)
				reasons = append(reasons, run.ProblemCleanupFailed)
			}
		}
		if authorization.Worker.Identity.Operation == run.OperationBackup {
			err = o.backupFailure(ctx, pvc, authorization.Worker.Identity.RunID, err, reasons...)
		}
		return pvcLifecycleOutcome{State: pvcLifecycleBlocked, Worker: &authorization.Worker.Identity}, err
	}
	authorization.Worker.JobUID = created.UID
	worker, _, err := o.kube.WaitForManagedWorker(ctx, *authorization.Worker, o.pollInterval)
	if err != nil {
		if authorization.Worker.Identity.Operation == run.OperationBackup {
			err = o.backupFailure(ctx, pvc, authorization.Worker.Identity.RunID, err, run.ProblemWorkerFailed)
		}
		return pvcLifecycleOutcome{State: pvcLifecycleBlocked, Worker: &authorization.Worker.Identity}, err
	}
	return o.finishPVCLifecycleWorker(ctx, pvc, worker)
}

// pvcLifecycleEvidenceError marks a policy failure that cannot prove its
// mutable pre-worker evidence was left in a conclusive terminal state.  The
// runner keeps that PVC blocked; only the policy owner knows whether a failure
// happened before or after its one-shot patch or artifact mutation boundary.
type pvcLifecycleEvidenceError struct{ err error }

func (e *pvcLifecycleEvidenceError) Error() string { return e.err.Error() }
func (e *pvcLifecycleEvidenceError) Unwrap() error { return e.err }

func blockedAuthorizationError(err error) error {
	if err == nil {
		return nil
	}
	return &pvcLifecycleEvidenceError{err: err}
}

func lifecycleAuthorizationBlocked(err error) bool {
	var evidence *pvcLifecycleEvidenceError
	return errors.As(err, &evidence)
}

// finishPVCLifecycleWorker deliberately delegates terminal consumption,
// strongest-valid projection, exact worker deletion, and backup artifact
// cleanup to their existing owners.  In particular, terminal-result or
// projection uncertainty is not converted into a cleanup attempt.
func (o *Orchestrator) finishPVCLifecycleWorker(ctx context.Context, pvc *corev1.PersistentVolumeClaim, worker kube.ManagedWorker) (pvcLifecycleOutcome, error) {
	fresh, err := o.kube.RefreshPVC(ctx, pvc)
	if err != nil {
		return pvcLifecycleOutcome{State: pvcLifecycleBlocked, Worker: &worker.Identity}, err
	}
	reconciliation, err := o.reconcileTerminalWorkers(ctx, fresh, []kube.ManagedWorker{worker})
	if reconciliation.verificationPending {
		if reconciliation.blocked {
			return pvcLifecycleOutcome{State: pvcLifecycleVerificationBlocked, Worker: &worker.Identity}, err
		}
		return pvcLifecycleOutcome{State: pvcLifecycleRetryPending, Worker: &worker.Identity}, nil
	}
	outcome := pvcLifecycleOutcome{State: pvcLifecycleSucceeded, Worker: &worker.Identity}
	if reconciliation.evidence == terminalEvidenceUncertain || reconciliation.blocked {
		outcome.State = pvcLifecycleBlocked
	}
	if reconciliation.evidence == terminalEvidenceUncertain && !reconciliation.blocked && worker.Identity.Operation == run.OperationBackup && o.canRecoverUncertainBackup(fresh, reconciliation.uncertain) {
		outcome.State = pvcLifecycleRecoveryRequired
	}
	if err != nil {
		if outcome.State == pvcLifecycleSucceeded {
			outcome.State = pvcLifecycleSafelyFailed
		}
		outcome.Message = err.Error()
	}
	return outcome, err
}

func joinLifecycleError(first, second error) error {
	if second == nil {
		return first
	}
	return fmt.Errorf("%w; cleanup after failed creation: %w", first, second)
}
