package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

const maxCleanupBytes = 8192

// A first-pass result has already been consumed. These pins authorize
// deletion only, including when the Job or some volumes have disappeared.
type verificationCleanup struct {
	Inputs      verificationContext `json:"inputs"`
	RunID       run.ID              `json:"runID"`
	CompletedAt string              `json:"completedAt"`
	Job         types.UID           `json:"job"`
	Pod         types.UID           `json:"pod"`
}

func (pins verificationCleanup) validate(p *corev1.PersistentVolumeClaim) error {
	if p.DeletionTimestamp != nil || pins.RunID.Validate() != nil || pins.Job == "" || pins.Pod == "" {
		return fmt.Errorf("invalid verification cleanup identity")
	}
	current, active := p.Annotations[run.AnnotationCurrentRun]
	if pins.CompletedAt == "" {
		// A failed backup still has a current run for ordinary recovery.
		if current != string(pins.RunID) {
			return fmt.Errorf("current run changed before verification cleanup")
		}
	} else {
		if active || p.Annotations[run.AnnotationLastBackupRun] != string(pins.RunID) || p.Annotations[run.AnnotationLastBackupCompletedAt] != pins.CompletedAt {
			return fmt.Errorf("backup milestone changed before verification cleanup")
		}
		if _, err := run.ParseMilestoneTime(pins.CompletedAt); err != nil {
			return err
		}
	}
	return pins.Inputs.validate(p)
}

func (o *Orchestrator) readVerificationCleanup(p *corev1.PersistentVolumeClaim, raw string, worker kube.ManagedWorker) (verificationCleanup, error) {
	var pins verificationCleanup
	if len(raw) > maxCleanupBytes || json.Unmarshal([]byte(raw), &pins) != nil {
		return pins, fmt.Errorf("invalid verification cleanup record")
	}
	canonical, err := json.Marshal(pins)
	if err != nil || string(canonical) != raw {
		return pins, fmt.Errorf("inconsistent verification cleanup record")
	}
	if err := pins.validate(p); err != nil {
		return pins, err
	}
	if worker.Job != nil && (!worker.Terminal || worker.Job.UID != pins.Job || worker.Job.Name != resourceName("backup", p.Name, pins.RunID) ||
		worker.Identity.Operation != run.OperationBackup || worker.Identity.RunID != pins.RunID) {
		return pins, fmt.Errorf("different worker during verification cleanup")
	}
	return pins, nil
}

func (o *Orchestrator) finishFirstVerificationCleanup(ctx context.Context, p *corev1.PersistentVolumeClaim, pins verificationCleanup) error {
	ctx, cancel := context.WithTimeout(ctx, o.config.WorkerActiveDeadline)
	defer cancel()
	r := verificationRetry{Inputs: pins.Inputs, RunID: pins.RunID, FirstJob: pins.Job, Image: o.config.ResticImage, Deadline: o.config.WorkerActiveDeadline}
	id := r.identity(p, o.config.ClusterName)
	snapshot, clone, first, err := pins.Inputs.specs(p, id)
	if err != nil {
		return err
	}
	spec, err := r.workerSpec(p, id, false)
	if err != nil {
		return err
	}
	if err = o.kube.DeletePinnedWorker(ctx, spec, pins.Job, pins.Pod, o.pollInterval); err != nil {
		return err
	}
	if err = o.kube.DeletePinnedPVC(ctx, first, pins.Inputs.First, o.pollInterval); err != nil {
		return err
	}
	if err = o.kube.DeletePinnedPVC(ctx, clone, pins.Inputs.Clone, o.pollInterval); err != nil {
		return err
	}
	if err = o.kube.DeletePinnedSnapshot(ctx, snapshot, pins.Inputs.Snapshot, o.pollInterval); err != nil {
		return err
	}
	expected := backupPreconditions(p.Annotations)
	expected[run.AnnotationVerificationRetry] = nil
	expected[run.AnnotationVerificationCleanup] = observed(p, run.AnnotationVerificationCleanup)
	_, err = o.kube.CompareAndPatchPVCAnnotations(ctx, p, expected, nil, run.AnnotationVerificationCleanup)
	return err
}

func (o *Orchestrator) resumeVerificationCleanup(ctx context.Context, p pvcWork, fresh *corev1.PersistentVolumeClaim, worker kube.ManagedWorker, raw string) error {
	pins, err := o.readVerificationCleanup(fresh, raw, worker)
	if err == nil {
		err = o.finishFirstVerificationCleanup(ctx, fresh, pins)
	}
	if err != nil {
		p.slot.preserve()
		return o.backupFailure(ctx, fresh, pins.RunID, err, run.ProblemCleanupFailed)
	}
	err = p.slot.refresh(ctx)
	if err != nil {
		p.slot.preserve()
		return err
	}
	p.slot.release()
	return nil
}
