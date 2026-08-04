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
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

const pollInterval = 2 * time.Second

type Orchestrator struct {
	kube   *kube.Client
	config config.Config
	logger *slog.Logger
	ids    run.IDSource
	now    func() time.Time
}

func New(client *kube.Client, cfg config.Config, logger *slog.Logger) *Orchestrator {
	if logger == nil {
		logger = slog.Default()
	}
	return &Orchestrator{kube: client, config: cfg, logger: logger, ids: run.NewIDSource(), now: time.Now}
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
			}
		}
		return all
	}
	password, err := o.kube.SecretValue(ctx, o.config.ResticSecretNamespace, o.config.ResticSecretName, o.config.ResticSecretKey)
	if err != nil {
		return err
	}
	active := 0
	for _, ns := range namespaces {
		workers, err := o.kube.ListManagedWorkers(ctx, ns, kube.WorkerSelector{Instance: o.config.ClusterName})
		if err != nil {
			return err
		}
		inspections, err := o.kube.ListManagedInspections(ctx, ns, kube.WorkerSelector{Instance: o.config.ClusterName})
		if err != nil {
			return err
		}
		for _, w := range workers {
			if !w.Terminal {
				active++
			}
		}
		for _, i := range inspections {
			if !i.Terminal {
				active++
			}
		}
	}
	remaining := o.config.MaxWorkers - active
	var all error
	for _, ns := range namespaces {
		if err := o.prepareNamespace(ctx, ns, password); err != nil {
			all = errors.Join(all, err)
			continue
		}
		if err := o.runNamespace(ctx, ns, &remaining); err != nil {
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
	return o.kube.CreateManagedCredentialSecret(ctx, ns, o.config.ClusterName, password)
}
func joinNFS(root, sub string) string {
	root = strings.TrimRight(root, "/")
	sub = strings.Trim(strings.TrimSpace(sub), "/")
	if sub == "" {
		return root
	}
	return root + "/" + sub
}
func (o *Orchestrator) runNamespace(ctx context.Context, ns string, remaining *int) error {
	workers, err := o.kube.ListManagedWorkers(ctx, ns, kube.WorkerSelector{Instance: o.config.ClusterName})
	if err != nil {
		return err
	}
	inspections, err := o.kube.ListManagedInspections(ctx, ns, kube.WorkerSelector{Instance: o.config.ClusterName})
	if err != nil {
		return err
	}
	pvcs, err := o.kube.ListEnabledPVCs(ctx, ns)
	if err != nil {
		return err
	}
	var all error
	for i := range pvcs {
		p := pvcs[i]
		if hasActiveWorker(p.Name, workers) {
			continue
		}
		if err := o.reconcileTerminalWorker(ctx, &p, workers); err != nil {
			all = errors.Join(all, err)
		}
		refreshed, refreshErr := o.kube.GetPVC(ctx, ns, p.Name)
		if refreshErr != nil {
			all = errors.Join(all, refreshErr)
			continue
		}
		p = *refreshed
		hasInspection := hasInspectionForPVC(p.Name, inspections)
		if *remaining <= 0 && !hasInspection {
			continue
		}
		var e error
		created := false
		if o.config.Mode == config.ModeRestoreOnly {
			created, e = o.restore(ctx, &p, inspections, *remaining > 0)
		} else {
			created, e = o.backup(ctx, &p, inspections, *remaining > 0)
		}
		if e != nil {
			all = errors.Join(all, fmt.Errorf("%s/%s: %w", ns, p.Name, e))
		} else if created {
			*remaining--
		}
	}
	return all
}

func hasActiveWorker(name string, workers []kube.ManagedWorker) bool {
	for _, w := range workers {
		if w.Identity.SourcePVC == name && !w.Terminal {
			return true
		}
	}
	return false
}
func hasInspectionForPVC(name string, inspections []kube.ManagedInspection) bool {
	for _, inspection := range inspections {
		if inspection.Identity.SourcePVC == name {
			return true
		}
	}
	return false
}
func (o *Orchestrator) reconcileTerminalWorker(ctx context.Context, pvc *corev1.PersistentVolumeClaim, workers []kube.ManagedWorker) error {
	var alert error
	for _, w := range workers {
		if w.Identity.SourcePVC != pvc.Name || !w.Terminal {
			continue
		}
		var cleanupErr error
		if w.Identity.Operation == run.OperationBackup {
			cleanupErr = o.cleanupBackupArtifacts(ctx, pvc.Namespace, w.Identity)
		}
		result, err := o.kube.WorkerResult(ctx, pvc.Namespace, w.Job.Name, w.Identity)
		if err != nil {
			return errors.Join(err, cleanupErr)
		}
		o.logger.Info("PVC worker terminal result", "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", result.Operation, "snapshot", result.BackupSnapshotID, "backup", result.Backup, "verification", result.Verification, "retention", result.Retention, "prune", result.Prune, "restore", result.Restore)
		if result.Operation == run.OperationBackup && result.Backup.Succeeded {
			if pvc.Annotations[run.AnnotationCurrentRun] == string(result.RunID) {
				if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationCurrentRun: ptr(string(result.RunID))}, map[string]string{run.AnnotationLastBackupRun: string(result.RunID), run.AnnotationLastBackupCompletedAt: result.BackupCompletedAt}, run.AnnotationCurrentRun); err != nil {
					return err
				}
			}
			if result.Verification.Succeeded {
				if err := o.kube.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]string{run.AnnotationLastVerificationCompletedAt: result.VerificationCompletedAt}); err != nil {
					return errors.Join(err, cleanupErr)
				}
			}
			if result.Prune.Succeeded {
				if err := o.kube.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]string{run.AnnotationLastPruneCompletedAt: result.PruneCompletedAt}); err != nil {
					return errors.Join(err, cleanupErr)
				}
			}
		}
		if result.Operation == run.OperationRestore && result.Restore.Succeeded {
			if err := o.kube.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]string{run.AnnotationLastRestoreSnapshot: result.RestoreSnapshotID, run.AnnotationLastRestoreCompletedAt: result.RestoreCompletedAt}); err != nil {
				return err
			}
			if value := pvc.Annotations[run.AnnotationRestoreSnapshot]; value == result.RestoreSnapshotID {
				if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationRestoreSnapshot: &value}, nil, run.AnnotationRestoreSnapshot); err != nil {
					return err
				}
			}
		}
		if cleanupErr != nil {
			return cleanupErr
		}
		if !w.Succeeded {
			o.logger.Error("terminal worker failed", "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", w.Identity.Operation, "job", w.Job.Name)
			alert = errors.Join(alert, fmt.Errorf("terminal %s worker %s failed", w.Identity.Operation, w.Job.Name))
		}
	}
	return alert
}
func ptr(s string) *string { return &s }

type backupState struct {
	current                      run.ID
	backupAt, restoreAt          time.Time
	hasBackup, hasRestore, force bool
	policy                       run.RetentionPolicy
	snapshotClass                string
	verificationDue, pruneDue    bool
}

func canonicalTime(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || parsed.UTC().Format(time.RFC3339Nano) != value {
		return time.Time{}, fmt.Errorf("must be canonical UTC RFC3339Nano")
	}
	return parsed, nil
}
func (o *Orchestrator) parseBackupState(p *corev1.PersistentVolumeClaim) (backupState, error) {
	a := p.Annotations
	s := backupState{}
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
		at, err := canonicalTime(bt)
		if err != nil {
			return s, err
		}
		s.hasBackup = true
		s.backupAt = at
	}
	rs, rt := a[run.AnnotationLastRestoreSnapshot], a[run.AnnotationLastRestoreCompletedAt]
	if (rs == "") != (rt == "") {
		return s, fmt.Errorf("restore baseline must contain both snapshot and completion time")
	}
	if rs != "" {
		if err := run.ValidateSnapshotID(rs); err != nil {
			return s, err
		}
		at, err := canonicalTime(rt)
		if err != nil {
			return s, err
		}
		s.hasRestore = true
		s.restoreAt = at
	}
	for _, key := range []string{run.AnnotationLastVerificationCompletedAt, run.AnnotationLastPruneCompletedAt} {
		if v := a[key]; v != "" {
			if _, err := canonicalTime(v); err != nil {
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
	s.pruneDue = a[run.AnnotationLastPruneCompletedAt] == "" || dueTime(a[run.AnnotationLastPruneCompletedAt], o.config.PruneInterval, o.now)
	return s, nil
}
func dueTime(value string, interval time.Duration, now func() time.Time) bool {
	at, _ := canonicalTime(value)
	return !now().UTC().Before(at.Add(interval))
}
func (o *Orchestrator) backup(ctx context.Context, pvc *corev1.PersistentVolumeClaim, inspections []kube.ManagedInspection, canCreate bool) (bool, error) {
	state, err := o.parseBackupState(pvc)
	if err != nil {
		return false, err
	}
	ref, err := repository.NewRepositoryRef(o.config.ClusterName, pvc.Namespace, pvc.Name)
	if err != nil {
		return false, err
	}
	current := state.current
	if current != "" {
		if err := current.Validate(); err != nil {
			return false, err
		}
	}
	result, ready, created, err := o.inspect(ctx, pvc, ref, run.OperationBackup, current, "", inspections, canCreate)
	if err != nil {
		return false, err
	}
	if !ready {
		return created, nil
	}
	if result.Status == repository.InspectionRepositoryError {
		return false, fmt.Errorf("repository inspection: %s", result.Error)
	}
	if current != "" {
		if result.CurrentRun != nil && result.CurrentRun.Found && result.CurrentRun.Snapshot.BackupComplete {
			if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationCurrentRun: ptr(string(current))}, map[string]string{run.AnnotationLastBackupRun: string(current), run.AnnotationLastBackupCompletedAt: result.CurrentRun.Snapshot.Time}, run.AnnotationCurrentRun); err != nil {
				return false, err
			}
		} else {
			if err := o.cleanupBackupArtifacts(ctx, pvc.Namespace, kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: current, SourcePVC: pvc.Name, Operation: run.OperationBackup}); err != nil {
				return false, err
			}
		}
	}
	fresh, err := o.kube.GetPVC(ctx, pvc.Namespace, pvc.Name)
	if err != nil {
		return false, err
	}
	if !(state.force || !state.hasBackup && !state.hasRestore || state.hasBackup && !o.now().UTC().Before(state.backupAt.Add(o.config.BackupInterval))) {
		return false, nil
	}
	baseline := state.hasBackup || state.hasRestore
	if result.Status == repository.InspectionRepositoryAbsent && baseline {
		return false, fmt.Errorf("repository absent for PVC with local baseline")
	}
	if result.Status == repository.InspectionRepositoryReadable && result.NewestComplete.Found && !baseline {
		return false, fmt.Errorf("repository has complete backup but PVC has no local baseline; use restore-only")
	}
	if result.Status == repository.InspectionRepositoryReadable && !result.NewestComplete.Found {
		if current == "" {
			return false, fmt.Errorf("readable repository has no complete backup")
		}
	}
	if !canCreate {
		return false, nil
	}
	id, err := o.ids.New()
	if err != nil {
		return false, err
	}
	expected := map[string]*string{run.AnnotationCurrentRun: nil}
	if current != "" {
		old := string(current)
		expected[run.AnnotationCurrentRun] = &old
	}
	if _, ok := fresh.Annotations[run.AnnotationForceBackup]; ok {
		v := fresh.Annotations[run.AnnotationForceBackup]
		expected[run.AnnotationForceBackup] = &v
	}
	if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, expected, map[string]string{run.AnnotationCurrentRun: string(id)}, run.AnnotationForceBackup); err != nil {
		return false, err
	}
	if err := o.createBackup(ctx, fresh, id, result.Status == repository.InspectionRepositoryAbsent, state); err != nil {
		return false, err
	}
	return true, nil
}
func hasBaseline(p *corev1.PersistentVolumeClaim) bool {
	a := p.Annotations
	return a[run.AnnotationLastBackupCompletedAt] != "" || a[run.AnnotationLastRestoreCompletedAt] != ""
}
func backupDue(p *corev1.PersistentVolumeClaim, interval time.Duration, now time.Time) bool {
	if p.Annotations[run.AnnotationForceBackup] == "true" || !hasBaseline(p) {
		return true
	}
	t, err := time.Parse(time.RFC3339Nano, p.Annotations[run.AnnotationLastBackupCompletedAt])
	return err == nil && !now.Before(t.Add(interval))
}
func (o *Orchestrator) inspect(ctx context.Context, pvc *corev1.PersistentVolumeClaim, ref repository.RepositoryRef, op run.Operation, current run.ID, requested string, items []kube.ManagedInspection, canCreate bool) (repository.InspectionResult, bool, bool, error) {
	matching := 0
	for _, i := range items {
		if i.Identity.SourcePVC != pvc.Name {
			continue
		}
		matching++
		if matching > 1 {
			return repository.InspectionResult{}, false, false, fmt.Errorf("multiple inspection Jobs exist for PVC")
		}
		request, err := inspectionRequestFromJob(i.Job)
		if err != nil {
			return repository.InspectionResult{}, false, false, err
		}
		if request.Operation != i.Identity.Operation || request.Repository.PVC != i.Identity.SourcePVC {
			return repository.InspectionResult{}, false, false, fmt.Errorf("inspection request does not match Job identity")
		}
		encoded, _ := restic.EncodeInspectionRequest(request)
		spec := kube.InspectionJobSpec{Name: i.Job.Name, Namespace: pvc.Namespace, Identity: i.Identity, Request: request, Image: o.config.ResticImage, Args: restic.InspectionArgs(), Env: []corev1.EnvVar{{Name: restic.InspectionRequestEnvironment, Value: encoded}, {Name: restic.InspectionMountRootEnvironment, Value: kube.NFSMountPath}}, ActiveDeadline: o.config.WorkerActiveDeadline}
		observed, _, err := o.kube.ObserveInspectionJob(ctx, spec)
		if err != nil {
			return repository.InspectionResult{}, false, false, err
		}
		if !observed.Terminal {
			return repository.InspectionResult{}, false, false, nil
		}
		r, err := o.kube.InspectionResult(ctx, spec)
		if err != nil {
			return repository.InspectionResult{}, false, false, err
		}
		if err := o.kube.DeleteInspectionJob(ctx, spec); err != nil {
			return repository.InspectionResult{}, false, false, err
		}
		if request.Operation != op || request.Repository != ref || request.CurrentRunID != current || request.RequestedSnapshotID != requested {
			if !canCreate {
				return repository.InspectionResult{}, false, false, nil
			}
			return o.createInspection(ctx, pvc, ref, op, current, requested)
		}
		return r, true, false, nil
	}
	if !canCreate {
		return repository.InspectionResult{}, false, false, nil
	}
	return o.createInspection(ctx, pvc, ref, op, current, requested)
}
func (o *Orchestrator) createInspection(ctx context.Context, pvc *corev1.PersistentVolumeClaim, ref repository.RepositoryRef, op run.Operation, current run.ID, requested string) (repository.InspectionResult, bool, bool, error) {
	id, err := o.ids.New()
	if err != nil {
		return repository.InspectionResult{}, false, false, err
	}
	request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: id, Operation: op, Repository: ref, CurrentRunID: current, RequestedSnapshotID: requested}
	encoded, err := restic.EncodeInspectionRequest(request)
	if err != nil {
		return repository.InspectionResult{}, false, false, err
	}
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: op}
	_, err = o.kube.CreateInspectionJob(ctx, kube.InspectionJobSpec{Name: resourceName("inspect", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity, Request: request, Image: o.config.ResticImage, Args: restic.InspectionArgs(), Env: []corev1.EnvVar{{Name: restic.InspectionRequestEnvironment, Value: encoded}, {Name: restic.InspectionMountRootEnvironment, Value: kube.NFSMountPath}}, ActiveDeadline: o.config.WorkerActiveDeadline})
	return repository.InspectionResult{}, false, true, err
}

func inspectionRequestFromJob(job *batchv1.Job) (repository.InspectionRequest, error) {
	for _, container := range job.Spec.Template.Spec.Containers {
		for _, env := range container.Env {
			if env.Name == restic.InspectionRequestEnvironment && env.ValueFrom == nil {
				return restic.DecodeInspectionRequest(env.Value)
			}
		}
	}
	return repository.InspectionRequest{}, fmt.Errorf("inspection Job %s has no structured request", job.Name)
}
func resourceName(prefix, pvc string, id run.ID) string {
	n := prefix + "-" + pvc + "-" + string(id)[len(id)-16:]
	if len(n) > 63 {
		n = prefix + "-" + pvc[:63-len(prefix)-18] + "-" + string(id)[len(id)-16:]
	}
	return n
}
func (o *Orchestrator) createBackup(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, init bool, state backupState) (returned error) {
	workerCreated := false
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: run.OperationBackup}
	defer func() {
		if returned != nil && !workerCreated {
			returned = errors.Join(returned, o.cleanupBackupArtifacts(ctx, pvc.Namespace, identity))
		}
	}()
	snap := resourceName("snapshot", pvc.Name, id)
	clone := resourceName("clone", pvc.Name, id)
	expected, err := kube.BuildManagedVolumeSnapshot(kube.SnapshotSpec{Name: snap, Namespace: pvc.Namespace, Identity: identity, SourcePVCName: pvc.Name, SnapshotClass: state.snapshotClass})
	if err != nil {
		return err
	}
	if err = o.kube.CreateManagedVolumeSnapshot(ctx, expected, identity); err != nil {
		return err
	}
	if err = o.kube.WaitForManagedVolumeSnapshotReady(ctx, pvc.Namespace, snap, identity, pollInterval); err != nil {
		return err
	}
	cp, err := kube.BuildManagedPVC(kube.ManagedPVCSpec{Name: clone, SourcePVC: pvc, Identity: identity, SnapshotName: snap})
	if err != nil {
		return err
	}
	if err = o.kube.CreateManagedPVC(ctx, cp, identity); err != nil {
		return err
	}
	if err = o.kube.WaitForManagedPVCBound(ctx, pvc.Namespace, clone, identity, pollInterval); err != nil {
		return err
	}
	verification := ""
	if state.verificationDue {
		verification = resourceName("verify", pvc.Name, id)
		verifyPVC, err := kube.BuildManagedPVC(kube.ManagedPVCSpec{Name: verification, SourcePVC: pvc, Identity: identity, Verification: true})
		if err != nil {
			return err
		}
		if err := o.kube.CreateManagedPVC(ctx, verifyPVC, identity); err != nil {
			return err
		}
		if err := o.kube.WaitForManagedPVCBound(ctx, pvc.Namespace, verification, identity, pollInterval); err != nil {
			return err
		}
	}
	args := []string{"backup"}
	env := workerEnv(refEnv(o.config.ClusterName, pvc), id, init, verification != "", state.policy, state.pruneDue, "", false)
	if err := o.deleteRetainedWorkers(ctx, pvc.Namespace, pvc.Name, run.OperationBackup); err != nil {
		return err
	}
	_, err = o.kube.CreateWorker(ctx, kube.WorkerSpec{Name: resourceName("backup", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity, Image: o.config.ResticImage, Args: args, Env: env, ActiveDeadline: o.config.WorkerActiveDeadline, ClonePVCName: clone, VerificationPVCName: verification})
	if err == nil {
		workerCreated = true
	}
	return err
}
func (o *Orchestrator) deleteRetainedWorkers(ctx context.Context, namespace, pvc string, operation run.Operation) error {
	workers, err := o.kube.ListManagedWorkers(ctx, namespace, kube.WorkerSelector{Instance: o.config.ClusterName, SourcePVC: pvc, Operation: operation})
	if err != nil {
		return err
	}
	for _, worker := range workers {
		if worker.Terminal {
			if err := o.kube.DeleteManagedWorker(ctx, namespace, worker.Job.Name, worker.Identity); err != nil {
				return err
			}
		}
	}
	return nil
}
func snapshotClass(p *corev1.PersistentVolumeClaim, d string) string {
	if v := p.Annotations[run.AnnotationSnapshotClass]; v != "" {
		return v
	}
	return d
}
func (o *Orchestrator) verificationDue(p *corev1.PersistentVolumeClaim) bool {
	if o.config.VerificationInterval == 0 {
		return false
	}
	t, err := time.Parse(time.RFC3339Nano, p.Annotations[run.AnnotationLastVerificationCompletedAt])
	return err != nil || !o.now().UTC().Before(t.Add(o.config.VerificationInterval))
}
func (o *Orchestrator) pruneDue(p *corev1.PersistentVolumeClaim) bool {
	t, err := time.Parse(time.RFC3339Nano, p.Annotations[run.AnnotationLastPruneCompletedAt])
	return err != nil || !o.now().UTC().Before(t.Add(o.config.PruneInterval))
}
func refEnv(cluster string, p *corev1.PersistentVolumeClaim) repository.RepositoryRef {
	r, _ := repository.NewRepositoryRef(cluster, p.Namespace, p.Name)
	return r
}
func workerEnv(ref repository.RepositoryRef, id run.ID, init, verify bool, p run.RetentionPolicy, prune bool, snapshot string, allowNonEmpty bool) []corev1.EnvVar {
	return []corev1.EnvVar{{Name: "RESTIC_WORKER_REPOSITORY", Value: ref.ClusterName + "/" + ref.Namespace + "/" + ref.PVC}, {Name: "RESTIC_WORKER_RUN_ID", Value: string(id)}, {Name: "RESTIC_WORKER_INITIALIZE", Value: fmt.Sprint(init)}, {Name: "RESTIC_WORKER_VERIFY", Value: fmt.Sprint(verify)}, {Name: "RESTIC_WORKER_KEEP_DAILY", Value: fmt.Sprint(p.KeepDaily)}, {Name: "RESTIC_WORKER_KEEP_WEEKLY", Value: fmt.Sprint(p.KeepWeekly)}, {Name: "RESTIC_WORKER_PRUNE", Value: fmt.Sprint(prune)}, {Name: "RESTIC_WORKER_SNAPSHOT", Value: snapshot}, {Name: "RESTIC_WORKER_ALLOW_NON_EMPTY", Value: fmt.Sprint(allowNonEmpty)}}
}
func (o *Orchestrator) restore(ctx context.Context, pvc *corev1.PersistentVolumeClaim, inspections []kube.ManagedInspection, canCreate bool) (bool, error) {
	ref, err := repository.NewRepositoryRef(o.config.ClusterName, pvc.Namespace, pvc.Name)
	if err != nil {
		return false, err
	}
	requested, err := config.RestoreSnapshotOverride(pvc.Annotations)
	if err != nil {
		return false, err
	}
	result, ready, created, err := o.inspect(ctx, pvc, ref, run.OperationRestore, "", requested, inspections, canCreate)
	if err != nil || !ready {
		return created, err
	}
	if result.Status != repository.InspectionRepositoryReadable {
		return false, fmt.Errorf("restore inspection did not find readable repository")
	}
	lookup := result.NewestComplete
	if requested != "" {
		lookup = *result.RequestedSnapshot
	}
	if !lookup.Found {
		return false, fmt.Errorf("no requested complete restore snapshot")
	}
	if err = o.kube.AssertPVCUnmounted(ctx, pvc.Namespace, pvc.Name); err != nil {
		return false, err
	}
	allow := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty] == "true"
	if value, present := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty]; present && value != "true" {
		return false, fmt.Errorf("%s must be exactly true when present", run.AnnotationRestoreAllowNonEmpty)
	}
	if allow {
		v := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty]
		if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationRestoreAllowNonEmpty: &v}, nil, run.AnnotationRestoreAllowNonEmpty); err != nil {
			return false, err
		}
	}
	id, err := o.ids.New()
	if err != nil {
		return false, err
	}
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: run.OperationRestore}
	if err := o.deleteRetainedWorkers(ctx, pvc.Namespace, pvc.Name, run.OperationRestore); err != nil {
		return false, err
	}
	_, err = o.kube.CreateWorker(ctx, kube.WorkerSpec{Name: resourceName("restore", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity, Image: o.config.ResticImage, Args: []string{"restore"}, Env: workerEnv(ref, id, false, false, run.RetentionPolicy{KeepDaily: 1}, false, lookup.Snapshot.ID, allow), ActiveDeadline: o.config.WorkerActiveDeadline, TargetPVCName: pvc.Name})
	return err == nil, err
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
