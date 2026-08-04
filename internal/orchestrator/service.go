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
	corev1 "k8s.io/api/core/v1"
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
	var all error
	for _, ns := range namespaces {
		if err := o.prepareNamespace(ctx, ns, password); err != nil {
			all = errors.Join(all, err)
			continue
		}
		if err := o.runNamespace(ctx, ns); err != nil {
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
func (o *Orchestrator) runNamespace(ctx context.Context, ns string) error {
	workers, err := o.kube.ListManagedWorkers(ctx, ns, kube.WorkerSelector{Instance: o.config.ClusterName})
	if err != nil {
		return err
	}
	inspections, err := o.kube.ListManagedInspections(ctx, ns, kube.WorkerSelector{Instance: o.config.ClusterName})
	if err != nil {
		return err
	}
	active := 0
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
	pvcs, err := o.kube.ListEnabledPVCs(ctx, ns)
	if err != nil {
		return err
	}
	var all error
	for i := range pvcs {
		p := pvcs[i]
		if err := o.reconcileTerminalWorker(ctx, &p, workers); err != nil {
			all = errors.Join(all, err)
			continue
		}
		if active >= o.config.MaxWorkers {
			continue
		}
		var e error
		if o.config.Mode == config.ModeRestoreOnly {
			e = o.restore(ctx, &p, inspections)
		} else {
			e = o.backup(ctx, &p, inspections)
		}
		if e != nil {
			all = errors.Join(all, fmt.Errorf("%s/%s: %w", ns, p.Name, e))
		} else {
			active++
		}
	}
	return all
}
func (o *Orchestrator) reconcileTerminalWorker(ctx context.Context, pvc *corev1.PersistentVolumeClaim, workers []kube.ManagedWorker) error {
	for _, w := range workers {
		if w.Identity.SourcePVC != pvc.Name || !w.Terminal {
			continue
		}
		result, err := o.kube.WorkerResult(ctx, pvc.Namespace, w.Job.Name, w.Identity)
		if err != nil {
			return err
		}
		if result.Operation == run.OperationBackup && result.Backup.Succeeded {
			if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationCurrentRun: ptr(string(result.RunID))}, map[string]string{run.AnnotationLastBackupRun: string(result.RunID), run.AnnotationLastBackupCompletedAt: result.BackupCompletedAt}, run.AnnotationCurrentRun); err != nil {
				return err
			}
			if result.Verification.Succeeded {
				_ = o.kube.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]string{run.AnnotationLastVerificationCompletedAt: result.VerificationCompletedAt})
			}
			if result.Prune.Succeeded {
				_ = o.kube.PatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]string{run.AnnotationLastPruneCompletedAt: result.PruneCompletedAt})
			}
		}
		if result.Operation == run.OperationRestore && result.Restore.Succeeded {
			if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, nil, map[string]string{run.AnnotationLastRestoreSnapshot: result.RestoreSnapshotID, run.AnnotationLastRestoreCompletedAt: result.RestoreCompletedAt}, run.AnnotationRestoreSnapshot); err != nil {
				return err
			}
		}
		if w.Identity.Operation == run.OperationBackup {
			_ = o.cleanupBackupArtifacts(ctx, pvc.Namespace, w.Identity)
		}
		if !w.Succeeded {
			return fmt.Errorf("terminal %s worker %s failed", w.Identity.Operation, w.Job.Name)
		}
	}
	return nil
}
func ptr(s string) *string { return &s }
func (o *Orchestrator) backup(ctx context.Context, pvc *corev1.PersistentVolumeClaim, inspections []kube.ManagedInspection) error {
	ref, err := repository.NewRepositoryRef(o.config.ClusterName, pvc.Namespace, pvc.Name)
	if err != nil {
		return err
	}
	current := run.ID(pvc.Annotations[run.AnnotationCurrentRun])
	if current != "" {
		if err := current.Validate(); err != nil {
			return err
		}
	}
	result, ready, err := o.inspect(ctx, pvc, ref, run.OperationBackup, current, "", inspections)
	if err != nil {
		return err
	}
	if !ready {
		return nil
	}
	if result.Status == repository.InspectionRepositoryError {
		return fmt.Errorf("repository inspection: %s", result.Error)
	}
	if current != "" {
		if result.CurrentRun != nil && result.CurrentRun.Found && result.CurrentRun.Snapshot.BackupComplete {
			if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationCurrentRun: ptr(string(current))}, map[string]string{run.AnnotationLastBackupRun: string(current), run.AnnotationLastBackupCompletedAt: result.CurrentRun.Snapshot.Time}, run.AnnotationCurrentRun); err != nil {
				return err
			}
		} else {
			_ = o.cleanupBackupArtifacts(ctx, pvc.Namespace, kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: current, SourcePVC: pvc.Name, Operation: run.OperationBackup})
			return nil
		}
	}
	fresh, err := o.kube.GetPVC(ctx, pvc.Namespace, pvc.Name)
	if err != nil {
		return err
	}
	if !backupDue(fresh, o.config.BackupInterval, o.now().UTC()) {
		return nil
	}
	baseline := hasBaseline(fresh)
	if result.Status == repository.InspectionRepositoryAbsent && baseline {
		return fmt.Errorf("repository absent for PVC with local baseline")
	}
	if result.Status == repository.InspectionRepositoryReadable && result.NewestComplete.Found && !baseline {
		return fmt.Errorf("repository has complete backup but PVC has no local baseline; use restore-only")
	}
	id, err := o.ids.New()
	if err != nil {
		return err
	}
	expected := map[string]*string{run.AnnotationCurrentRun: nil}
	if _, ok := fresh.Annotations[run.AnnotationForceBackup]; ok {
		v := fresh.Annotations[run.AnnotationForceBackup]
		expected[run.AnnotationForceBackup] = &v
	}
	if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, expected, map[string]string{run.AnnotationCurrentRun: string(id)}, run.AnnotationForceBackup); err != nil {
		return err
	}
	return o.createBackup(ctx, fresh, id, result.Status == repository.InspectionRepositoryAbsent)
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
	return err != nil || !now.Before(t.Add(interval))
}
func (o *Orchestrator) inspect(ctx context.Context, pvc *corev1.PersistentVolumeClaim, ref repository.RepositoryRef, op run.Operation, current run.ID, requested string, items []kube.ManagedInspection) (repository.InspectionResult, bool, error) {
	for _, i := range items {
		if i.Identity.SourcePVC != pvc.Name || i.Identity.Operation != op {
			continue
		}
		request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: i.Identity.RunID, Operation: op, Repository: ref, CurrentRunID: current, RequestedSnapshotID: requested}
		encoded, err := restic.EncodeInspectionRequest(request)
		if err != nil {
			return repository.InspectionResult{}, false, err
		}
		spec := kube.InspectionJobSpec{Name: i.Job.Name, Namespace: pvc.Namespace, Identity: i.Identity, Request: request, Image: o.config.ResticImage, Args: restic.InspectionArgs(), Env: []corev1.EnvVar{{Name: restic.InspectionRequestEnvironment, Value: encoded}, {Name: restic.InspectionMountRootEnvironment, Value: kube.NFSMountPath}}, ActiveDeadline: o.config.WorkerActiveDeadline}
		if !i.Terminal {
			return repository.InspectionResult{}, false, nil
		}
		r, err := o.kube.InspectionResult(ctx, spec)
		if err != nil {
			return repository.InspectionResult{}, false, err
		}
		if err := o.kube.DeleteInspectionJob(ctx, spec); err != nil {
			return repository.InspectionResult{}, false, err
		}
		return r, true, nil
	}
	id, err := o.ids.New()
	if err != nil {
		return repository.InspectionResult{}, false, err
	}
	request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: id, Operation: op, Repository: ref, CurrentRunID: current, RequestedSnapshotID: requested}
	encoded, err := restic.EncodeInspectionRequest(request)
	if err != nil {
		return repository.InspectionResult{}, false, err
	}
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: op}
	_, err = o.kube.CreateInspectionJob(ctx, kube.InspectionJobSpec{Name: resourceName("inspect", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity, Request: request, Image: o.config.ResticImage, Args: restic.InspectionArgs(), Env: []corev1.EnvVar{{Name: restic.InspectionRequestEnvironment, Value: encoded}, {Name: restic.InspectionMountRootEnvironment, Value: kube.NFSMountPath}}, ActiveDeadline: o.config.WorkerActiveDeadline})
	return repository.InspectionResult{}, false, err
}
func resourceName(prefix, pvc string, id run.ID) string {
	n := prefix + "-" + pvc + "-" + string(id)[len(id)-16:]
	if len(n) > 63 {
		n = prefix + "-" + pvc[:63-len(prefix)-18] + "-" + string(id)[len(id)-16:]
	}
	return n
}
func (o *Orchestrator) createBackup(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, init bool) error {
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: run.OperationBackup}
	snap := resourceName("snapshot", pvc.Name, id)
	clone := resourceName("clone", pvc.Name, id)
	expected, err := kube.BuildManagedVolumeSnapshot(kube.SnapshotSpec{Name: snap, Namespace: pvc.Namespace, Identity: identity, SourcePVCName: pvc.Name, SnapshotClass: snapshotClass(pvc, o.config.DefaultSnapshotClass)})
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
	if o.verificationDue(pvc) {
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
	policy, err := o.config.ResolveRetentionPolicy(pvc.Annotations)
	if err != nil {
		return err
	}
	args := []string{"backup"}
	env := workerEnv(refEnv(o.config.ClusterName, pvc), id, init, verification != "", policy, o.pruneDue(pvc), "", false)
	_, err = o.kube.CreateWorker(ctx, kube.WorkerSpec{Name: resourceName("backup", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity, Image: o.config.ResticImage, Args: args, Env: env, ActiveDeadline: o.config.WorkerActiveDeadline, ClonePVCName: clone, VerificationPVCName: verification})
	return err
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
func (o *Orchestrator) restore(ctx context.Context, pvc *corev1.PersistentVolumeClaim, inspections []kube.ManagedInspection) error {
	ref, err := repository.NewRepositoryRef(o.config.ClusterName, pvc.Namespace, pvc.Name)
	if err != nil {
		return err
	}
	requested, err := config.RestoreSnapshotOverride(pvc.Annotations)
	if err != nil {
		return err
	}
	result, ready, err := o.inspect(ctx, pvc, ref, run.OperationRestore, "", requested, inspections)
	if err != nil || !ready {
		return err
	}
	if result.Status != repository.InspectionRepositoryReadable {
		return fmt.Errorf("restore inspection did not find readable repository")
	}
	lookup := result.NewestComplete
	if requested != "" {
		lookup = *result.RequestedSnapshot
	}
	if !lookup.Found {
		return fmt.Errorf("no requested complete restore snapshot")
	}
	if err = o.kube.AssertPVCUnmounted(ctx, pvc.Namespace, pvc.Name); err != nil {
		return err
	}
	allow := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty] == "true"
	if allow {
		v := pvc.Annotations[run.AnnotationRestoreAllowNonEmpty]
		if _, err := o.kube.CompareAndPatchPVCAnnotations(ctx, pvc.Namespace, pvc.Name, map[string]*string{run.AnnotationRestoreAllowNonEmpty: &v}, nil, run.AnnotationRestoreAllowNonEmpty); err != nil {
			return err
		}
	}
	id, err := o.ids.New()
	if err != nil {
		return err
	}
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: run.OperationRestore}
	_, err = o.kube.CreateWorker(ctx, kube.WorkerSpec{Name: resourceName("restore", pvc.Name, id), Namespace: pvc.Namespace, Identity: identity, Image: o.config.ResticImage, Args: []string{"restore"}, Env: workerEnv(ref, id, false, false, run.RetentionPolicy{KeepDaily: 1}, false, lookup.Snapshot.ID, allow), ActiveDeadline: o.config.WorkerActiveDeadline, TargetPVCName: pvc.Name})
	return err
}
func (o *Orchestrator) cleanupBackupArtifacts(ctx context.Context, ns string, id kube.ManagedIdentity) error {
	for _, n := range []string{resourceName("verify", id.SourcePVC, id.RunID), resourceName("clone", id.SourcePVC, id.RunID)} {
		if err := o.kube.DeleteManagedPVC(ctx, ns, n, id); err != nil {
			return err
		}
	}
	return o.kube.DeleteManagedVolumeSnapshot(ctx, ns, resourceName("snapshot", id.SourcePVC, id.RunID), id)
}
