package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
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

// prepareBackupWorker waits for the clone and any verification claim to bind
// so the worker starts with a stable source and a known target capacity.
func (o *Orchestrator) prepareBackupWorker(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, init bool, state backupState) (spec kube.WorkerSpec, returned error) {
	reason := run.ProblemSnapshotFailed
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: run.OperationBackup}
	defer func() {
		if returned != nil {
			reasons := []run.ProblemReason{reason}
			if cleanupErr := o.cleanupBackupArtifacts(ctx, pvc.Namespace, identity); cleanupErr != nil {
				returned = &backupEvidenceError{errors.Join(returned, cleanupErr)}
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

func (o *Orchestrator) cleanupBackupArtifacts(ctx context.Context, ns string, id kube.ManagedIdentity) error {
	var all error
	for _, n := range []string{resourceName("verify", id.SourcePVC, id.RunID), resourceName("clone", id.SourcePVC, id.RunID)} {
		if err := o.kube.DeleteManagedPVC(ctx, ns, n, id); err != nil {
			all = errors.Join(all, err)
		}
	}
	return errors.Join(all, o.kube.DeleteManagedVolumeSnapshot(ctx, ns, resourceName("snapshot", id.SourcePVC, id.RunID), id))
}

func (o *Orchestrator) backupIfDue(ctx context.Context, p pvcWork, previous *repositoryAnswer) error {
	fresh, err := o.kube.RefreshPVC(ctx, p.pvc)
	if err != nil {
		p.slot.release()
		return err
	}
	state, err := o.parseBackupState(fresh)
	if err != nil {
		p.slot.release()
		return o.backupFailure(ctx, fresh, "", err, run.ProblemPVCValidationFailed)
	}
	if !sameAnnotations(p.pvc, fresh, run.AnnotationForceBackup) {
		p.slot.release()
		return fmt.Errorf("%w: force-backup changed since discovery", kube.ErrPVCAnnotationPrecondition)
	}
	if state.current == "" && !state.force && state.hasBackup && o.now().UTC().Before(state.backupAt.Add(o.config.BackupInterval)) {
		p.slot.release()
		return nil
	}

	// Only an inspected and cleaned incomplete run can be replaced. A
	// completed run's inspection can still provide the repository baseline.
	if state.current != "" && (previous == nil || previous.request.CurrentRunID != state.current) {
		p.slot.preserve()
		return fmt.Errorf("current backup changed before the due check")
	}
	if previous == nil || previous.request.Operation != run.OperationBackup {
		previous, err = o.inspectRepository(ctx, p, nil, run.OperationBackup, state.current, "")
		if err != nil {
			return o.backupInspectionFailure(ctx, fresh, state.current, err)
		}
	}
	if previous.result.Status == repository.InspectionRepositoryError {
		p.slot.release()
		return o.backupFailure(ctx, fresh, state.current, fmt.Errorf("repository inspection: %s", previous.result.Error), run.ProblemRepositoryInspectionFailed)
	}
	if err := p.slot.waitForSlot(ctx); err != nil {
		return err
	}
	spec, err := o.prepareDueBackup(ctx, p, fresh, state, previous.result)
	if err != nil {
		var evidenceErr *backupEvidenceError
		if errors.As(err, &evidenceErr) {
			p.slot.preserve()
		} else {
			p.slot.release()
		}
		return err
	}
	worker, err := o.startWorker(ctx, spec)
	if err != nil {
		reasons := []run.ProblemReason{run.ProblemWorkerFailed}
		if kube.IsCreateRefused(err) {
			cleanupErr := o.cleanupBackupArtifacts(ctx, fresh.Namespace, spec.Identity)
			if cleanupErr != nil {
				err = errors.Join(err, cleanupErr)
				reasons = append(reasons, run.ProblemCleanupFailed)
			} else {
				p.slot.release()
			}
		}
		return o.backupFailure(ctx, fresh, spec.Identity.RunID, err, reasons...)
	}
	completed, err := o.finishBackup(ctx, p, worker, nil)
	return errors.Join(completed.failure, err)
}

func (o *Orchestrator) prepareDueBackup(ctx context.Context, p pvcWork, inspected *corev1.PersistentVolumeClaim, state backupState, result repository.InspectionResult) (kube.WorkerSpec, error) {
	init, err := validateBackupBaseline(result, state, state.current != "")
	if err != nil {
		return kube.WorkerSpec{}, o.backupFailure(ctx, inspected, "", err, run.ProblemBaselineCheckFailed)
	}
	id, err := o.ids.New()
	if err != nil {
		return kube.WorkerSpec{}, o.backupFailure(ctx, inspected, "", err, run.ProblemWorkerFailed)
	}
	expected := backupPreconditions(inspected.Annotations)
	expected[run.AnnotationForceBackup] = observed(p.pvc, run.AnnotationForceBackup)
	for _, key := range []string{run.AnnotationVerificationRetry, run.AnnotationVerificationCleanup} {
		expected[key] = nil
	}
	delete(expected, run.AnnotationBackupProblems)
	for _, key := range []string{
		run.AnnotationRestoreCapacity, run.AnnotationVerificationCapacityWarning, run.AnnotationSnapshotClass,
		run.AnnotationRetentionKeepDaily, run.AnnotationRetentionKeepWeekly,
		run.AnnotationLastVerificationCompletedAt, run.AnnotationLastPruneCompletedAt,
		run.AnnotationLastRestoreSnapshot, run.AnnotationLastRestoreCompletedAt,
	} {
		expected[key] = observed(inspected, key)
	}
	accepted, err := o.kube.CompareAndPatchPVCAnnotations(ctx, inspected, expected, map[string]string{run.AnnotationCurrentRun: string(id)}, run.AnnotationForceBackup)
	if err != nil {
		err = o.backupFailure(ctx, inspected, "", err, run.ProblemWorkerFailed)
		if !errors.Is(err, kube.ErrPVCAnnotationPrecondition) {
			err = &backupEvidenceError{err}
		}
		return kube.WorkerSpec{}, err
	}
	o.logger.Info("backup run recorded", "cluster", o.config.ClusterName, "namespace", inspected.Namespace, "pvc", inspected.Name, "run_id", id, "forced", state.force)
	return o.prepareBackupWorker(ctx, accepted, id, init, state)
}

type backupEvidenceError struct{ error }

func (e *backupEvidenceError) Unwrap() error { return e.error }

func (o *Orchestrator) resumeBackup(ctx context.Context, p pvcWork, fresh *corev1.PersistentVolumeClaim, worker kube.ManagedWorker, inspection *kube.ManagedInspection) (previousWork, error) {
	var prior previousWork
	spec, err := o.reattachedWorkerSpec(p, worker)
	if err != nil {
		p.slot.preserve()
		return prior, o.backupFailure(ctx, fresh, worker.Identity.RunID, err, run.ProblemWorkerFailed)
	}
	spec.ClonePVCName = resourceName("clone", fresh.Name, worker.Identity.RunID)
	spec.VerificationPVCName = resourceName("verify", fresh.Name, worker.Identity.RunID)
	spec.VerificationPVCOptional = true
	exact, _, err := o.kube.WaitForReattachedManagedWorker(ctx, spec, o.pollInterval)
	if err != nil {
		p.slot.preserve()
		return prior, o.backupFailure(ctx, fresh, worker.Identity.RunID, err, run.ProblemWorkerFailed)
	}
	completed, err := o.finishBackup(ctx, p, exact, inspection)
	prior.backupErr = completed.failure
	if err != nil && !completed.unreadable {
		return prior, err
	}
	if completed.unreadable {
		if o.config.Mode != config.ModeNormal || fresh.Annotations[run.AnnotationCurrentRun] != string(exact.Identity.RunID) {
			return prior, err
		}
		prior.backupErr = err
	}
	var answer *repositoryAnswer
	if inspection != nil && !completed.drainedHelper {
		answer, err = o.resumeInspection(ctx, p, *inspection)
		if err != nil {
			return prior, err
		}
	}
	if o.config.Mode != config.ModeNormal {
		p.slot.release()
		return prior, nil
	}
	fresh, err = o.kube.RefreshPVC(ctx, p.pvc)
	if err != nil {
		return prior, err
	}
	if completed.unreadable {
		prior.inspection, err = o.recoverCurrentBackup(ctx, p, fresh, answer, &exact)
	} else {
		// A worker result may have changed repository state since the inspection.
		prior.inspection, err = o.recoverCurrentBackup(ctx, p, fresh, nil, nil)
	}
	return prior, err
}

func (o *Orchestrator) recoverCurrentBackup(ctx context.Context, p pvcWork, fresh *corev1.PersistentVolumeClaim, previous *repositoryAnswer, worker *kube.ManagedWorker) (*repositoryAnswer, error) {
	state, err := o.parseBackupState(fresh)
	if err != nil {
		if worker != nil || observed(fresh, run.AnnotationCurrentRun) != nil {
			p.slot.preserve()
		} else {
			p.slot.release()
		}
		return nil, o.backupFailure(ctx, fresh, "", err, run.ProblemPVCValidationFailed)
	}
	if worker != nil && state.current != worker.Identity.RunID {
		return nil, fmt.Errorf("backup current run changed before repository recovery")
	}
	if state.current == "" {
		// An inspection of a no-longer-current run is obsolete.
		if previous != nil && previous.request.CurrentRunID != "" {
			return nil, nil
		}
		return previous, nil
	}
	answer, err := o.inspectRepository(ctx, p, previous, run.OperationBackup, state.current, "")
	if err != nil {
		p.slot.preserve()
		return nil, o.backupInspectionFailure(ctx, fresh, state.current, err)
	}
	if answer.result.Status == repository.InspectionRepositoryError {
		p.slot.preserve()
		return nil, o.backupFailure(ctx, fresh, state.current, fmt.Errorf("repository inspection: %s", answer.result.Error), run.ProblemRepositoryInspectionFailed)
	}
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: state.current, SourcePVC: fresh.Name, Operation: run.OperationBackup}
	if worker == nil {
		name := resourceName("backup", fresh.Name, state.current)
		if err := o.kube.AssertWorkerAbsent(ctx, fresh.Namespace, name, identity); err != nil {
			p.slot.preserve()
			return nil, o.backupFailure(ctx, fresh, state.current, err, run.ProblemWorkerFailed)
		}
	}
	lookup := answer.result.CurrentRun
	complete := lookup != nil && lookup.Found && lookup.Snapshot.BackupComplete
	if complete {
		if err := o.recordBackupMilestones(ctx, fresh, state.current, lookup.Snapshot.Time, nil); err != nil {
			p.slot.preserve()
			return nil, err
		}
		o.logger.Info("backup PVC milestone recovered", "cluster", o.config.ClusterName, "namespace", fresh.Namespace, "pvc", fresh.Name, "run_id", state.current, "snapshot_id", lookup.Snapshot.ID, "completed_at", lookup.Snapshot.Time)
	}
	check, err := o.kube.RefreshPVC(ctx, fresh)
	if err != nil {
		p.slot.preserve()
		return nil, err
	}
	if observed(check, run.AnnotationVerificationRetry) != nil || observed(check, run.AnnotationVerificationCleanup) != nil ||
		(!complete && check.Annotations[run.AnnotationCurrentRun] != string(state.current)) ||
		(complete && (observed(check, run.AnnotationCurrentRun) != nil || check.Annotations[run.AnnotationLastBackupRun] != string(state.current) ||
			check.Annotations[run.AnnotationLastBackupCompletedAt] != lookup.Snapshot.Time)) {
		p.slot.preserve()
		return nil, fmt.Errorf("backup changed during inspection, preserving resources")
	}
	if worker != nil {
		var result run.Result
		if complete {
			result.BackupCompletedAt = lookup.Snapshot.Time
		}
		err = o.cleanupTerminalWorker(ctx, check, *worker, result)
	} else {
		err = o.cleanupBackupArtifacts(ctx, fresh.Namespace, identity)
	}
	if err != nil {
		p.slot.preserve()
		return nil, o.backupFailure(ctx, fresh, state.current, err, run.ProblemCleanupFailed)
	}
	return answer, p.slot.refresh(ctx)
}

type backupFinish struct {
	failure       error
	unreadable    bool
	drainedHelper bool
}

func (o *Orchestrator) finishBackup(ctx context.Context, p pvcWork, worker kube.ManagedWorker, inspection *kube.ManagedInspection) (completed backupFinish, returned error) {
	defer func() {
		if returned != nil {
			p.slot.preserve()
		}
	}()
	fresh, err := o.kube.RefreshPVC(ctx, p.pvc)
	if err != nil {
		return completed, err
	}
	evidence, err := o.kube.WorkerResult(ctx, worker)
	if err != nil {
		reasons := []run.ProblemReason{run.ProblemWorkerResultFailed}
		if _, stateErr := o.parseBackupState(fresh); stateErr != nil {
			reasons = append(reasons, run.ProblemPVCValidationFailed)
		}
		writeErr := o.recordProblems(ctx, fresh, worker.Identity.RunID, reasons...)
		completed.unreadable = writeErr == nil && errors.Is(err, kube.ErrUnreadableWorkerResult)
		return completed, errors.Join(fmt.Errorf("read terminal backup worker %s: %w", worker.Job.Name, err), writeErr)
	}
	result := evidence.Result
	if result.ErrorCode != "" {
		if evidence.ContradictoryStatus || worker.Succeeded {
			err := fmt.Errorf("contradictory worker status for %s", result.ErrorCode)
			return completed, o.backupFailure(ctx, fresh, result.RunID, err, run.ProblemWorkerResultFailed)
		}
		o.logTargetExhaustion(fresh, result)
		if inspection != nil {
			if _, err := o.resumeInspection(ctx, p, *inspection); err != nil {
				return completed, err
			}
			completed.drainedHelper = true
		}
		if err := o.beginVerificationRetry(ctx, fresh, worker, result); err != nil {
			return completed, err
		}
		fresh, err = o.kube.RefreshPVC(ctx, p.pvc)
		if err != nil {
			return completed, err
		}
		completed.failure, err = o.resumeVerification(ctx, p, fresh, worker, fresh.Annotations[run.AnnotationVerificationRetry])
		return completed, err
	}

	problems := backupWorkerProblems(worker, result)
	if evidence.ContradictoryStatus && !slices.Contains(problems, run.ProblemWorkerResultFailed) {
		problems = append(problems, run.ProblemWorkerResultFailed)
	}
	completed.failure = o.logWorkerResult(fresh, worker, result, problems)
	if err := o.projectBackupMilestones(ctx, fresh, result, problems...); err != nil {
		return completed, fmt.Errorf("record terminal backup worker %s: %w", worker.Job.Name, err)
	}
	if err := o.cleanupTerminalWorker(ctx, fresh, worker, result); err != nil {
		return completed, o.backupFailure(ctx, fresh, result.RunID, err, run.ProblemCleanupFailed)
	}
	o.logWorkerCleanup(fresh, worker)
	if len(problems) == 0 {
		err = errors.Join(o.clearCapacityWarning(ctx, fresh, worker, result), o.clearProblems(ctx, fresh, result))
		if err != nil {
			return completed, fmt.Errorf("clear resolved backup problems: %w", err)
		}
	}
	err = p.slot.refresh(ctx)
	if err == nil && inspection == nil {
		p.slot.release()
	}
	return completed, err
}

func (o *Orchestrator) projectBackupMilestones(ctx context.Context, pvc *corev1.PersistentVolumeClaim, result run.Result, problems ...run.ProblemReason) error {
	if !result.Backup.Succeeded {
		return o.recordProblems(ctx, pvc, result.RunID, problems...)
	}
	components := map[string]string{}
	if result.Verification.Succeeded {
		components[run.AnnotationLastVerificationCompletedAt] = result.VerificationCompletedAt
	}
	if result.Prune.Succeeded {
		components[run.AnnotationLastPruneCompletedAt] = result.PruneCompletedAt
	}
	if err := o.recordBackupMilestones(ctx, pvc, result.RunID, result.BackupCompletedAt, components, problems...); err != nil {
		return err
	}
	o.logger.Info("backup PVC milestone recorded", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", result.RunID, "snapshot_id", result.BackupSnapshotID, "completed_at", result.BackupCompletedAt)
	if result.Verification.Succeeded {
		o.logger.Info("verification PVC milestone recorded", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", result.RunID, "snapshot_id", result.BackupSnapshotID, "completed_at", result.VerificationCompletedAt)
	}
	if result.Prune.Succeeded {
		o.logger.Info("prune PVC milestone recorded", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", result.RunID, "completed_at", result.PruneCompletedAt)
	}
	return nil
}

func (o *Orchestrator) backupInspectionFailure(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, err error) error {
	if ctx.Err() != nil || errors.Is(err, errNoWorkerSlot) {
		return err
	}
	return o.backupFailure(ctx, pvc, id, err, run.ProblemRepositoryInspectionFailed)
}
