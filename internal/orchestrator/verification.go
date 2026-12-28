package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

func observed(pvc *corev1.PersistentVolumeClaim, key string) *string {
	if v, ok := pvc.Annotations[key]; ok {
		return &v
	}
	return nil
}

// The first Job's immutable template ties a retry to the clone it actually
// read. A later PVC with the same name is not an independent reference.
type verificationContext struct {
	Source       types.UID           `json:"source"`
	Snapshot     types.UID           `json:"snapshot"`
	Class        string              `json:"class"`
	Size         string              `json:"size"`
	Clone        kube.PVCBinding     `json:"clone"`
	Configured   string              `json:"configured"`
	First        kube.PVCBinding     `json:"first"`
	PriorWarning string              `json:"priorWarning,omitempty"`
	Initialize   bool                `json:"initialize"`
	Policy       run.RetentionPolicy `json:"policy"`
	Prune        bool                `json:"prune"`
}

func (v verificationContext) initial() string {
	if v.Configured != "" {
		return v.Configured
	}
	return v.Size
}

func (v verificationContext) validate(pvc *corev1.PersistentVolumeClaim) error {
	if v.Source == "" || v.Source != pvc.UID || v.Snapshot == "" || len(validation.IsDNS1123Subdomain(v.Class)) != 0 || v.Policy.Validate() != nil ||
		v.Clone.UID == "" || v.First.UID == "" || v.Clone.UID == v.First.UID || v.Clone.VolumeName == "" || v.First.VolumeName == "" || v.Clone.VolumeName == v.First.VolumeName {
		return fmt.Errorf("invalid verification source, policy or binding")
	}
	clone, err := run.ParseCapacity(v.Size)
	if err != nil || clone.CmpInt64(v.Clone.Bytes) > 0 {
		return fmt.Errorf("invalid clone size")
	}
	first, err := run.ParseCapacity(v.initial())
	if err != nil || first.CmpInt64(v.First.Bytes) > 0 {
		return fmt.Errorf("invalid verification size")
	}
	if v.PriorWarning != "" {
		_, err = run.ParseCapacityWarning(v.PriorWarning)
	}
	return err
}

func frozenVerification(worker kube.ManagedWorker, pvc *corev1.PersistentVolumeClaim) (verificationContext, error) {
	var v verificationContext
	raw := worker.Job.Spec.Template.Annotations[kube.VerificationContextAnnotation]
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return v, fmt.Errorf("decode verification context: %w", err)
	}
	canonical, err := json.Marshal(v)
	if err != nil || string(canonical) != raw {
		return v, fmt.Errorf("invalid verification context")
	}
	return v, v.validate(pvc)
}

func (o *Orchestrator) prepareVerification(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id kube.ManagedIdentity, s backupState, size resource.Quantity, init bool) (string, error) {
	v := verificationContext{
		Source: pvc.UID, Class: s.snapshotClass, Size: size.String(), Configured: s.capacity,
		PriorWarning: pvc.Annotations[run.AnnotationVerificationCapacityWarning],
		Policy:       s.policy, Prune: s.pruneDue, Initialize: init,
	}
	snapshot, clone, first, err := v.specs(pvc, id)
	if err != nil {
		return "", err
	}
	v.Snapshot, err = o.kube.ManagedSnapshotUID(ctx, snapshot, "")
	if err != nil {
		return "", err
	}
	v.Clone, err = o.kube.ManagedPVCBinding(ctx, clone, kube.PVCBinding{})
	if err != nil {
		return "", err
	}
	prep, cancel := context.WithTimeout(ctx, o.config.WorkerActiveDeadline)
	defer cancel()
	uid, err := o.kube.EnsureManagedPVC(prep, first)
	if err != nil {
		return "", err
	}
	if err = o.kube.WaitForManagedPVCBound(prep, pvc.Namespace, first.Name, id, o.pollInterval); err != nil {
		return "", err
	}
	v.First, err = o.kube.ManagedPVCBinding(prep, first, kube.PVCBinding{UID: uid})
	if err != nil {
		return "", err
	}
	if err = v.validate(pvc); err != nil {
		return "", err
	}
	if err = o.validateReference(prep, snapshot, clone, v); err != nil {
		return "", err
	}
	o.logger.Info("verification PVC ready", "namespace", pvc.Namespace, "pvc", pvc.Name, "run_id", id.RunID, "verification_pvc", first.Name, "configured", s.capacity, "requested", v.initial(), "bound_bytes", v.First.Bytes)
	encoded, err := json.Marshal(v)
	return string(encoded), err
}

func (o *Orchestrator) validateReference(ctx context.Context, snapshot kube.SnapshotSpec, clone kube.ManagedPVCSpec, v verificationContext) error {
	source := clone.SourcePVC
	if source.UID != v.Source || source.DeletionTimestamp != nil {
		return fmt.Errorf("verification source PVC %s/%s was replaced or is terminating", source.Namespace, source.Name)
	}
	if _, err := o.kube.ManagedSnapshotUID(ctx, snapshot, v.Snapshot); err != nil {
		return err
	}
	_, err := o.kube.ManagedPVCBinding(ctx, clone, v.Clone)
	return err
}

func (o *Orchestrator) validateFirstVerificationInputs(ctx context.Context, source *corev1.PersistentVolumeClaim, id kube.ManagedIdentity, v verificationContext) error {
	snapshot, clone, first, err := v.specs(source, id)
	if err != nil {
		return err
	}
	if err := o.validateReference(ctx, snapshot, clone, v); err != nil {
		return err
	}
	_, err = o.kube.ManagedPVCBinding(ctx, first, v.First)
	return err
}

func (o *Orchestrator) cleanupTerminalWorker(ctx context.Context, p *corev1.PersistentVolumeClaim, worker kube.ManagedWorker, result run.Result) error {
	id := worker.Identity
	if _, frozen := worker.Job.Spec.Template.Annotations[kube.VerificationContextAnnotation]; !frozen {
		err := o.kube.DeleteManagedWorker(ctx, p.Namespace, worker.Job.Name, id, o.pollInterval)
		if err == nil && id.Operation == run.OperationBackup {
			err = o.cleanupBackupArtifacts(ctx, p.Namespace, id)
		}
		return err
	}
	v, err := frozenVerification(worker, p)
	if err != nil {
		return err
	}
	pins := verificationCleanup{Inputs: v, RunID: id.RunID, CompletedAt: result.BackupCompletedAt, Job: worker.Job.UID, Pod: worker.PodUID}
	raw, err := json.Marshal(pins)
	if err != nil || len(raw) > maxCleanupBytes {
		return fmt.Errorf("cannot encode verification cleanup record")
	}
	// The Job holds the only copy of the pins. Save them after projection
	// and before removing either member of the Job/Pod pair.
	expected := map[string]*string{run.AnnotationVerificationCleanup: nil, run.AnnotationVerificationRetry: nil}
	set := map[string]string{run.AnnotationVerificationCleanup: string(raw)}
	updated, err := o.kube.ValidateAndPatchPVCAnnotations(ctx, p, expected, set, func(current *corev1.PersistentVolumeClaim) error {
		if err := pins.validate(current); err != nil {
			return err
		}
		return o.validateFirstVerificationInputs(ctx, current, id, v)
	})
	if err != nil {
		return err
	}
	return o.finishFirstVerificationCleanup(ctx, updated, pins)
}

func (v verificationContext) specs(pvc *corev1.PersistentVolumeClaim, id kube.ManagedIdentity) (kube.SnapshotSpec, kube.ManagedPVCSpec, kube.ManagedPVCSpec, error) {
	snapshot := kube.SnapshotSpec{Name: resourceName("snapshot", pvc.Name, id.RunID), Namespace: pvc.Namespace, Identity: id, SourcePVCName: pvc.Name, SnapshotClass: v.Class}
	clone := kube.ManagedPVCSpec{Name: resourceName("clone", pvc.Name, id.RunID), SourcePVC: pvc, Identity: id, SnapshotName: snapshot.Name}
	first := kube.ManagedPVCSpec{Name: resourceName("verify", pvc.Name, id.RunID), SourcePVC: pvc, Identity: id, Verification: true}
	var err error
	clone.StorageCapacity, err = run.ParseCapacity(v.Size)
	if err == nil {
		first.StorageCapacity, err = run.ParseCapacity(v.initial())
	}
	return snapshot, clone, first, err
}

// Only a clean first-pass verification can retire a previous capacity
// warning. Neither a successful backup alone nor an edit proves recovery.
func (o *Orchestrator) clearCapacityWarning(ctx context.Context, pvc *corev1.PersistentVolumeClaim, worker kube.ManagedWorker, r run.Result) error {
	if !r.Verification.Succeeded || pvc.Annotations[run.AnnotationVerificationCapacityWarning] == "" {
		return nil
	}
	// A milestone already present before projection means cleanup was
	// interrupted, possibly before its pins could be saved.
	if pvc.Annotations[run.AnnotationLastBackupRun] == string(r.RunID) {
		return nil
	}
	v, err := frozenVerification(worker, pvc)
	if err != nil {
		return err
	}
	if v.PriorWarning == "" || v.PriorWarning != pvc.Annotations[run.AnnotationVerificationCapacityWarning] {
		return nil
	}
	warning, err := run.ParseCapacityWarning(v.PriorWarning)
	if err != nil || warning.RunID == r.RunID {
		return err
	}
	configured, err := run.ConfiguredCapacity(pvc.Annotations)
	if err != nil || !run.SameCapacity(v.Configured, configured) {
		return err
	}
	expected := map[string]*string{
		run.AnnotationVerificationCapacityWarning: &v.PriorWarning,
		run.AnnotationRestoreCapacity:             observed(pvc, run.AnnotationRestoreCapacity),
		run.AnnotationLastVerificationCompletedAt: &r.VerificationCompletedAt,
		run.AnnotationLastBackupRun:               ptr(string(r.RunID)),
		run.AnnotationLastBackupCompletedAt:       &r.BackupCompletedAt,
		run.AnnotationVerificationCleanup:         nil,
		run.AnnotationCurrentRun:                  nil, run.AnnotationVerificationRetry: nil,
	}
	_, err = o.kube.CompareAndPatchPVCAnnotations(ctx, pvc, expected, nil, run.AnnotationVerificationCapacityWarning)
	return err
}
