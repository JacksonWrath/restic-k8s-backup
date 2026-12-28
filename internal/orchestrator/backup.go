package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

type backupState struct {
	current                      run.ID
	backupAt, restoreAt          time.Time
	hasBackup, hasRestore, force bool
	policy                       run.RetentionPolicy
	snapshotClass                string
	capacity                     string
	verificationDue, pruneDue    bool
}

func (o *Orchestrator) parseBackupState(p *corev1.PersistentVolumeClaim) (backupState, error) {
	a := p.Annotations
	s := backupState{}
	capacity, err := run.ConfiguredCapacity(a)
	if err != nil {
		return s, err
	}
	s.capacity = capacity
	if value := a[run.AnnotationCurrentRun]; value != "" {
		id, err := run.ParseID(value)
		if err != nil {
			return s, err
		}
		s.current = id
	}
	br, bt := a[run.AnnotationLastBackupRun], a[run.AnnotationLastBackupCompletedAt]
	if (br == "") != (bt == "") {
		return s, fmt.Errorf("backup milestone must contain both run and completion time")
	}
	if br != "" {
		if _, err := run.ParseID(br); err != nil {
			return s, err
		}
		at, err := run.ParseMilestoneTime(bt)
		if err != nil {
			return s, err
		}
		s.hasBackup, s.backupAt = true, at
	}
	rs, rt := a[run.AnnotationLastRestoreSnapshot], a[run.AnnotationLastRestoreCompletedAt]
	if (rs == "") != (rt == "") {
		return s, fmt.Errorf("restore baseline must contain both snapshot and completion time")
	}
	if rs != "" {
		if err := run.ValidateSnapshotID(rs); err != nil {
			return s, err
		}
		at, err := run.ParseMilestoneTime(rt)
		if err != nil {
			return s, err
		}
		s.hasRestore, s.restoreAt = true, at
	}
	for _, key := range []string{run.AnnotationLastVerificationCompletedAt, run.AnnotationLastPruneCompletedAt} {
		if v := a[key]; v != "" {
			if _, err := run.ParseMilestoneTime(v); err != nil {
				return s, fmt.Errorf("%s: invalid time", key)
			}
		}
	}
	if v, ok := a[run.AnnotationForceBackup]; ok {
		if v != "true" {
			return s, fmt.Errorf("%s must be exactly true", run.AnnotationForceBackup)
		}
		s.force = true
	}
	policy, err := o.config.ResolveRetentionPolicy(a)
	if err != nil {
		return s, err
	}
	s.policy = policy
	s.snapshotClass = o.config.DefaultSnapshotClass
	if v := a[run.AnnotationSnapshotClass]; v != "" {
		s.snapshotClass = v
	}
	if len(validation.IsDNS1123Subdomain(s.snapshotClass)) != 0 {
		return s, fmt.Errorf("snapshot class must be a Kubernetes DNS subdomain")
	}
	s.verificationDue = o.config.VerificationInterval > 0 && (a[run.AnnotationLastVerificationCompletedAt] == "" || dueTime(a[run.AnnotationLastVerificationCompletedAt], o.config.VerificationInterval, o.now))
	if raw, ok := a[run.AnnotationVerificationCapacityWarning]; ok {
		warning, err := run.ParseCapacityWarning(raw)
		if err != nil {
			return s, err
		}
		// A failed early test can leave a recent verification timestamp.
		// Keep testing on eligible backups until verification succeeds.
		if o.config.VerificationInterval > 0 && (warning.Verified == "" || !run.SameCapacity(warning.Configured, capacity)) {
			s.verificationDue = true
		}
	}
	s.pruneDue = a[run.AnnotationLastPruneCompletedAt] == "" || dueTime(a[run.AnnotationLastPruneCompletedAt], o.config.PruneInterval, o.now)
	return s, nil
}

func dueTime(value string, interval time.Duration, now func() time.Time) bool {
	at, _ := run.ParseMilestoneTime(value)
	return !now().UTC().Before(at.Add(interval))
}

// authorizeBackupWorker retains all backup current-run recovery, due checks,
// one-shot force consumption, and artifact construction in backup.go.  The
// lifecycle runner owns only the reservation around the resulting exact Job.
func (o *Orchestrator) authorizeBackupWorker(ctx context.Context, pvc *corev1.PersistentVolumeClaim, result repository.InspectionResult, canCreate bool) (pvcWorkerAuthorization, error) {
	inspected, err := o.parseBackupState(pvc)
	if err != nil {
		return pvcWorkerAuthorization{}, o.backupFailure(ctx, pvc, "", err, run.ProblemPVCValidationFailed)
	}
	// An unreadable inspection is never evidence that current work is
	// incomplete. Preserve the worker and artifacts for exact later recovery.
	if result.Status == repository.InspectionRepositoryError {
		err := o.backupFailure(ctx, pvc, inspected.current, fmt.Errorf("repository inspection: %s", result.Error), run.ProblemRepositoryInspectionFailed)
		if inspected.current != "" {
			err = blockedAuthorizationError(err)
		}
		return pvcWorkerAuthorization{}, err
	}
	current, replacingIncomplete := inspected.current, false
	if current != "" {
		identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: current, SourcePVC: pvc.Name, Operation: run.OperationBackup}
		if result.CurrentRun != nil && result.CurrentRun.Found && result.CurrentRun.Snapshot.BackupComplete {
			if err := o.recordBackupMilestones(ctx, pvc, current, result.CurrentRun.Snapshot.Time, nil); err != nil {
				return pvcWorkerAuthorization{}, blockedAuthorizationError(err)
			}
			o.logger.Info("backup PVC milestone recovered", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", current, "snapshot_id", result.CurrentRun.Snapshot.ID, "completed_at", result.CurrentRun.Snapshot.Time)
		} else {
			replacingIncomplete = true
		}
		// Even an inspection of an incomplete run may have gone stale while
		// another consumer recorded a verification handoff.
		check, err := o.kube.RefreshPVC(ctx, pvc)
		if err != nil {
			return pvcWorkerAuthorization{}, blockedAuthorizationError(err)
		}
		if observed(check, run.AnnotationVerificationRetry) != nil || observed(check, run.AnnotationVerificationCleanup) != nil ||
			(replacingIncomplete && check.Annotations[run.AnnotationCurrentRun] != string(current)) {
			return pvcWorkerAuthorization{}, blockedAuthorizationError(fmt.Errorf("backup changed during inspection, preserving resources"))
		}
		if err := o.cleanupResolvedBackupRun(ctx, pvc.Namespace, identity); err != nil {
			return pvcWorkerAuthorization{}, blockedAuthorizationError(o.backupFailure(ctx, pvc, current, err, run.ProblemCleanupFailed))
		}
	}
	fresh, err := o.kube.RefreshPVC(ctx, pvc)
	if err != nil {
		return pvcWorkerAuthorization{}, err
	}
	state, err := o.parseBackupState(fresh)
	if err != nil {
		return pvcWorkerAuthorization{}, o.backupFailure(ctx, fresh, "", err, run.ProblemPVCValidationFailed)
	}
	// A restore establishes the local repository baseline but is not a backup
	// milestone.  The first normal backup after restore is therefore due; only
	// a recorded backup completion can defer the backup interval.
	if !(state.force || !state.hasBackup || !o.now().UTC().Before(state.backupAt.Add(o.config.BackupInterval))) && !replacingIncomplete {
		return pvcWorkerAuthorization{}, nil
	}
	init, err := validateBackupBaseline(result, state, replacingIncomplete)
	if err != nil {
		return pvcWorkerAuthorization{}, o.backupFailure(ctx, fresh, "", err, run.ProblemBaselineCheckFailed)
	}
	if !canCreate {
		return pvcWorkerAuthorization{}, nil
	}
	id, err := o.ids.New()
	if err != nil {
		return pvcWorkerAuthorization{}, o.backupFailure(ctx, fresh, "", err, run.ProblemWorkerFailed)
	}
	// Only the inspected incomplete run may be replaced. A new run or force
	// request that arrived during inspection belongs to the next invocation.
	expected := map[string]*string{run.AnnotationCurrentRun: nil, run.AnnotationForceBackup: nil}
	expected[run.AnnotationVerificationRetry] = nil
	expected[run.AnnotationVerificationCleanup] = nil
	expected[run.AnnotationRestoreCapacity] = observed(fresh, run.AnnotationRestoreCapacity)
	expected[run.AnnotationVerificationCapacityWarning] = observed(fresh, run.AnnotationVerificationCapacityWarning)
	if replacingIncomplete {
		expected[run.AnnotationCurrentRun] = ptr(string(current))
	}
	if inspected.force {
		expected[run.AnnotationForceBackup] = ptr("true")
	}
	accepted, err := o.kube.CompareAndPatchPVCAnnotations(ctx, fresh, expected, map[string]string{run.AnnotationCurrentRun: string(id)}, run.AnnotationForceBackup)
	if err != nil {
		return pvcWorkerAuthorization{}, blockedAuthorizationError(o.backupFailure(ctx, fresh, "", err, run.ProblemWorkerFailed))
	}
	o.logger.Info("backup run recorded", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", id, "forced", state.force)
	spec, err := o.prepareBackupWorker(ctx, accepted, id, init, state)
	if err != nil {
		return pvcWorkerAuthorization{}, blockedAuthorizationError(err)
	}
	o.logger.Info("backup worker authorized", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", id, "job", spec.Name, "verification_due", state.verificationDue, "prune_due", state.pruneDue)
	return pvcWorkerAuthorization{Worker: &spec, OnCreateFailure: func(cleanupCtx context.Context) error {
		return o.cleanupBackupArtifacts(cleanupCtx, pvc.Namespace, spec.Identity)
	}}, nil
}

// validateBackupBaseline distinguishes a genuinely absent repository from an
// existing empty one.  It intentionally receives only validated inspection
// facts, so the backup lifecycle cannot turn an inspection error into an
// initialization or adoption decision.
func validateBackupBaseline(result repository.InspectionResult, state backupState, replacingIncomplete bool) (bool, error) {
	baseline := state.hasBackup || state.hasRestore
	switch result.Status {
	case repository.InspectionRepositoryAbsent:
		if baseline {
			return false, fmt.Errorf("repository absent for PVC with local baseline")
		}
		return true, nil
	case repository.InspectionRepositoryReadable:
		if result.NewestComplete.Found {
			if !baseline {
				return false, fmt.Errorf("repository has complete backup but PVC has no local baseline; use restore-only")
			}
			return false, nil
		}
		// A readable repository with no complete snapshot is never an initial
		// repository. The only permitted replacement is for the exact current
		// run just resolved by this inspection; that state is not ordinary empty
		// repository adoption.
		if replacingIncomplete && result.CurrentRun != nil {
			return false, nil
		}
		return false, fmt.Errorf("readable repository has no complete backup")
	case repository.InspectionRepositoryError:
		return false, fmt.Errorf("repository inspection: %s", result.Error)
	default:
		return false, fmt.Errorf("unsupported repository inspection status %q", result.Status)
	}
}

func (o *Orchestrator) createBackup(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, init bool, state backupState) error {
	spec, err := o.prepareBackupWorker(ctx, pvc, id, init, state)
	if err != nil {
		return err
	}
	if _, err := o.kube.CreateWorker(ctx, spec); err != nil {
		reasons := []run.ProblemReason{run.ProblemWorkerFailed}
		cleanupErr := o.cleanupBackupArtifacts(ctx, pvc.Namespace, spec.Identity)
		if cleanupErr != nil {
			reasons = append(reasons, run.ProblemCleanupFailed)
		}
		return o.backupFailure(ctx, pvc, id, errors.Join(err, cleanupErr), reasons...)
	}
	return nil
}

// prepareBackupWorker keeps backup resource construction in its existing
// policy owner while allowing the PVC lifecycle reservation to create and
// wait for the exact worker it authorizes.
func (o *Orchestrator) prepareBackupWorker(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, init bool, state backupState) (spec kube.WorkerSpec, returned error) {
	reason := run.ProblemSnapshotFailed
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: run.OperationBackup}
	defer func() {
		if returned != nil {
			reasons := []run.ProblemReason{reason}
			if cleanupErr := o.cleanupBackupArtifacts(ctx, pvc.Namespace, identity); cleanupErr != nil {
				returned = blockedAuthorizationError(errors.Join(returned, cleanupErr))
				reasons = append(reasons, run.ProblemCleanupFailed)
			}
			returned = o.backupFailure(ctx, pvc, id, returned, reasons...)
		}
	}()
	snap, clone := resourceName("snapshot", pvc.Name, id), resourceName("clone", pvc.Name, id)
	expected, err := kube.BuildManagedVolumeSnapshot(kube.SnapshotSpec{Name: snap, Namespace: pvc.Namespace, Identity: identity, SourcePVCName: pvc.Name, SnapshotClass: state.snapshotClass})
	if err != nil {
		return kube.WorkerSpec{}, err
	}
	if err = o.kube.CreateManagedVolumeSnapshot(ctx, expected, identity); err != nil {
		return kube.WorkerSpec{}, err
	}
	if err = o.kube.WaitForManagedVolumeSnapshotReady(ctx, pvc.Namespace, snap, identity, o.pollInterval); err != nil {
		return kube.WorkerSpec{}, err
	}
	o.logger.Info("volume snapshot ready", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", id, "volume_snapshot", snap)
	storageCapacity, err := o.kube.ResolveManagedSnapshotStorageCapacity(ctx, pvc, snap, identity)
	if err != nil {
		return kube.WorkerSpec{}, err
	}
	reason = run.ProblemCloneFailed
	cp, err := kube.BuildManagedPVC(kube.ManagedPVCSpec{Name: clone, SourcePVC: pvc, Identity: identity, StorageCapacity: storageCapacity, SnapshotName: snap})
	if err != nil {
		return kube.WorkerSpec{}, err
	}
	if err = o.kube.CreateManagedPVC(ctx, cp, identity); err != nil {
		return kube.WorkerSpec{}, err
	}
	if err = o.kube.WaitForManagedPVCBound(ctx, pvc.Namespace, clone, identity, o.pollInterval); err != nil {
		return kube.WorkerSpec{}, err
	}
	o.logger.Info("clone PVC ready", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", id, "clone_pvc", clone)
	verification := ""
	frozen := ""
	if state.verificationDue {
		reason = run.ProblemVerificationVolumeFailed
		verification = resourceName("verify", pvc.Name, id)
		frozen, err = o.prepareVerification(ctx, pvc, identity, state, storageCapacity, init)
		if err != nil {
			return kube.WorkerSpec{}, err
		}
	}
	ref, _ := repositoryRef(o.config.ClusterName, pvc.Namespace, pvc.Name)
	spec = kube.WorkerSpec{Name: resourceName("backup", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity, Image: o.config.ResticImage, Args: []string{"backup"}, Env: backupWorkerEnv(ref, id, init, verification != "", state.policy, state.pruneDue), ActiveDeadline: o.config.WorkerActiveDeadline, ClonePVCName: clone, VerificationPVCName: verification}
	spec.CapacityContext = frozen
	return spec, nil
}

func backupWorkerEnv(ref repository.RepositoryRef, id run.ID, init, verify bool, p run.RetentionPolicy, prune bool) []corev1.EnvVar {
	return append(workerIdentityEnv(ref, id), corev1.EnvVar{Name: "RESTIC_WORKER_INITIALIZE", Value: fmt.Sprint(init)}, corev1.EnvVar{Name: "RESTIC_WORKER_VERIFY", Value: fmt.Sprint(verify)}, corev1.EnvVar{Name: "RESTIC_WORKER_KEEP_DAILY", Value: fmt.Sprint(p.KeepDaily)}, corev1.EnvVar{Name: "RESTIC_WORKER_KEEP_WEEKLY", Value: fmt.Sprint(p.KeepWeekly)}, corev1.EnvVar{Name: "RESTIC_WORKER_PRUNE", Value: fmt.Sprint(prune)})
}

func (o *Orchestrator) cleanupResolvedBackupRun(ctx context.Context, ns string, id kube.ManagedIdentity) error {
	if err := o.kube.DeleteManagedWorker(ctx, ns, resourceName("backup", id.SourcePVC, id.RunID), id, o.pollInterval); err != nil {
		return err
	}
	return o.cleanupBackupArtifacts(ctx, ns, id)
}

func (o *Orchestrator) cleanupBackupArtifacts(ctx context.Context, ns string, id kube.ManagedIdentity) error {
	var all error
	for _, n := range []string{resourceName("verify", id.SourcePVC, id.RunID), resourceName("clone", id.SourcePVC, id.RunID)} {
		if err := o.kube.DeleteManagedPVC(ctx, ns, n, id); err != nil {
			all = errors.Join(all, err)
		}
	}
	return errors.Join(all, o.kube.DeleteManagedVolumeSnapshot(ctx, ns, resourceName("snapshot", id.SourcePVC, id.RunID), id))
}
