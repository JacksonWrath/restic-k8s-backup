package orchestrator

import (
	"context"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
)

type previousWork struct {
	inspection *repositoryAnswer
	restore    restoredSnapshot
	backupErr  error
}

func (o *Orchestrator) resumePreviousWork(ctx context.Context, p pvcWork) (previousWork, error) {
	var prior previousWork
	fresh, err := o.kube.RefreshPVC(ctx, p.pvc)
	if err != nil {
		if len(p.workers)+len(p.inspections) != 0 ||
			observed(p.pvc, run.AnnotationVerificationCleanup) != nil ||
			observed(p.pvc, run.AnnotationVerificationRetry) != nil {
			p.slot.preserve()
		}
		return prior, fmt.Errorf("refresh PVC: %w", err)
	}
	if err := validatePVCWorkMultiplicity(p.workers, p.inspections); err != nil {
		p.slot.preserve()
		return prior, err
	}
	var worker kube.ManagedWorker
	if len(p.workers) != 0 {
		worker = p.workers[0]
	}
	var inspection *kube.ManagedInspection
	if len(p.inspections) != 0 {
		inspection = &p.inspections[0]
	}

	cleanup := observed(fresh, run.AnnotationVerificationCleanup)
	retry := observed(fresh, run.AnnotationVerificationRetry)
	for _, record := range []struct{ key, name string }{
		{run.AnnotationVerificationCleanup, "verification cleanup"},
		{run.AnnotationVerificationRetry, "verification retry"},
	} {
		if !sameAnnotations(p.pvc, fresh, record.key) {
			p.slot.preserve()
			return prior, fmt.Errorf("%s state changed since discovery", record.name)
		}
	}
	switch {
	case cleanup != nil:
		if retry != nil || inspection != nil {
			p.slot.preserve()
			return prior, fmt.Errorf("competing work during verification cleanup")
		}
		if err := o.resumeVerificationCleanup(ctx, p, fresh, worker, *cleanup); err != nil {
			return prior, err
		}
		fresh, err = o.kube.RefreshPVC(ctx, p.pvc)
		if err != nil {
			return prior, err
		}
	case retry != nil:
		if inspection != nil {
			p.slot.preserve()
			return prior, fmt.Errorf("pending verification retry requires normal backup recovery without competing work")
		}
		prior.backupErr, err = o.resumeVerification(ctx, p, fresh, worker, *retry)
		return prior, err
	case worker.Job != nil:
		switch worker.Identity.Operation {
		case run.OperationBackup:
			return o.resumeBackup(ctx, p, fresh, worker, inspection)
		case run.OperationRestore:
			prior.restore, err = o.resumeRestore(ctx, p, fresh, worker, inspection != nil)
		default:
			err = fmt.Errorf("unsupported worker operation %q", worker.Identity.Operation)
		}
		if err != nil {
			return prior, err
		}
		if inspection != nil {
			// This answer predates recovery and cannot authorize new work.
			if _, err = o.resumeInspection(ctx, p, *inspection); err != nil {
				return prior, err
			}
		}
		if o.config.Mode == config.ModeNormal && prior.restore.retained != nil {
			if err := o.cleanupRestore(ctx, p, prior.restore.retained); err != nil {
				return prior, err
			}
		}
	case inspection != nil:
		prior.inspection, err = o.resumeInspection(ctx, p, *inspection)
		if err != nil {
			return prior, err
		}
	}
	if o.config.Mode == config.ModeNormal {
		prior.inspection, err = o.recoverCurrentBackup(ctx, p, fresh, prior.inspection, nil)
	}
	return prior, err
}

func validatePVCWorkMultiplicity(workers []kube.ManagedWorker, inspections []kube.ManagedInspection) error {
	if len(workers) > 1 || len(inspections) > 1 {
		return fmt.Errorf("multiple managed worker or inspection records exist for PVC")
	}
	if len(workers) == 1 && len(inspections) == 1 && !workers[0].Terminal && !inspections[0].Terminal {
		return fmt.Errorf("multiple active workers or inspections exist for PVC")
	}
	return nil
}

func sameAnnotations(first, second *corev1.PersistentVolumeClaim, keys ...string) bool {
	a, b := first.GetAnnotations(), second.GetAnnotations()
	for _, key := range keys {
		before, had := a[key]
		after, has := b[key]
		if before != after || had != has {
			return false
		}
	}
	return true
}

func (o *Orchestrator) reattachedWorkerSpec(p pvcWork, worker kube.ManagedWorker) (kube.ReattachedWorkerSpec, error) {
	expectedName := resourceName(string(worker.Identity.Operation), p.pvc.Name, worker.Identity.RunID)
	if worker.Job.Name != expectedName || worker.Job.Namespace != p.pvc.Namespace || worker.Identity.SourcePVC != p.pvc.Name ||
		worker.Identity.Instance != o.config.ClusterName || worker.Job.UID == "" {
		return kube.ReattachedWorkerSpec{}, fmt.Errorf("worker identity does not match its exact resource name and PVC")
	}
	return kube.ReattachedWorkerSpec{
		Name: expectedName, JobUID: worker.Job.UID, Namespace: p.pvc.Namespace, Identity: worker.Identity,
		Image: o.config.ResticImage, ActiveDeadline: o.config.WorkerActiveDeadline,
	}, nil
}
