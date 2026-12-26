package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/retry"
)

// Markers describe unresolved outcomes only. No dispatch decision depends on
// them, and disabling recording still allows an existing marker to recover.
func (o *Orchestrator) tracksProblems(pvc *corev1.PersistentVolumeClaim) bool {
	_, marked := pvc.Annotations[run.AnnotationBackupProblems]
	return marked || (o.config.Mode == config.ModeNormal && o.config.RecordBackupProblems)
}

func backupPreconditions(a map[string]string) map[string]*string {
	expected := map[string]*string{}
	for _, key := range []string{run.AnnotationCurrentRun, run.AnnotationLastBackupRun, run.AnnotationLastBackupCompletedAt, run.AnnotationBackupProblems} {
		expected[key] = nil
		if v, ok := a[key]; ok {
			expected[key] = ptr(v)
		}
	}
	return expected
}

func sameBackupBaseline(a, b map[string]string) bool {
	for _, key := range []string{run.AnnotationLastBackupRun, run.AnnotationLastBackupCompletedAt} {
		av, ap := a[key]
		bv, bp := b[key]
		if av != bv || ap != bp {
			return false
		}
	}
	return true
}

func mergeProblems(a map[string]string, id run.ID, reasons []run.ProblemReason) (string, error) {
	var marker run.BackupProblems
	if raw, exists := a[run.AnnotationBackupProblems]; exists {
		var err error
		marker, err = run.ParseBackupProblems(raw)
		if err != nil {
			return "", fmt.Errorf("refuse to overwrite invalid backup-problems: %w", err)
		}
	}
	marker.Reasons = append(marker.Reasons, reasons...)
	for _, candidate := range []string{string(id), a[run.AnnotationCurrentRun], a[run.AnnotationLastBackupRun]} {
		if run.ValidateID(candidate) == nil {
			marker.BlockedRun = candidate
			break
		}
	}
	return marker.Encode()
}

func retryProjection(fn func() error) error {
	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		return errors.Is(err, kube.ErrPVCAnnotationPrecondition)
	}, fn)
}

// recordProblems handles failures without a new milestone. Only a concurrent
// marker change can be merged here. A different run needs its own decision.
func (o *Orchestrator) recordProblems(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, reasons ...run.ProblemReason) error {
	if !o.tracksProblems(pvc) || len(reasons) == 0 {
		return nil
	}
	err := retryProjection(func() error {
		fresh, err := o.kube.RefreshPVC(ctx, pvc)
		if err != nil {
			return err
		}
		a := fresh.Annotations
		if id != "" {
			current, active := a[run.AnnotationCurrentRun]
			if (active && current != string(id)) || (!active && a[run.AnnotationLastBackupRun] != string(id)) {
				return fmt.Errorf("cannot attribute failure to backup run %s", id)
			}
		} else if !sameBackupBaseline(a, pvc.Annotations) || a[run.AnnotationCurrentRun] != pvc.Annotations[run.AnnotationCurrentRun] {
			return fmt.Errorf("PVC backup state changed before recording failure")
		}
		if !o.tracksProblems(fresh) {
			return nil
		}
		marker, err := mergeProblems(a, id, reasons)
		if err != nil || marker == a[run.AnnotationBackupProblems] {
			return err
		}
		_, err = o.kube.CompareAndPatchPVCAnnotations(ctx, pvc, backupPreconditions(a), map[string]string{run.AnnotationBackupProblems: marker})
		return err
	})
	if err != nil {
		return fmt.Errorf("record backup problems for %s/%s: %w", pvc.Namespace, pvc.Name, err)
	}
	return nil
}

func (o *Orchestrator) backupFailure(ctx context.Context, pvc *corev1.PersistentVolumeClaim, id run.ID, cause error, reasons ...run.ProblemReason) error {
	return errors.Join(cause, o.recordProblems(ctx, pvc, id, reasons...))
}

// A clear is deliberately stricter than an addition. Never rebase it onto a
// newer marker, even if the new set appears to describe similar problems.
func (o *Orchestrator) clearProblems(ctx context.Context, pvc *corev1.PersistentVolumeClaim, result run.Result) error {
	raw, found := pvc.Annotations[run.AnnotationBackupProblems]
	if !found || o.config.Mode != config.ModeNormal {
		return nil
	}
	marker, err := run.ParseBackupProblems(raw)
	if err != nil {
		return fmt.Errorf("refuse to clear invalid backup-problems: %w", err)
	}
	if marker.BlockedRun == string(result.RunID) {
		return nil
	}
	expected := map[string]*string{
		run.AnnotationCurrentRun:            nil,
		run.AnnotationLastBackupRun:         ptr(string(result.RunID)),
		run.AnnotationLastBackupCompletedAt: ptr(result.BackupCompletedAt),
		run.AnnotationBackupProblems:        ptr(raw),
	}
	_, err = o.kube.CompareAndPatchPVCAnnotations(ctx, pvc, expected, nil, run.AnnotationBackupProblems)
	if errors.Is(err, kube.ErrPVCAnnotationPrecondition) {
		// Another consumer may already have completed this exact clear.
		fresh, readErr := o.kube.RefreshPVC(ctx, pvc)
		if readErr != nil {
			return errors.Join(err, readErr)
		}
		a := fresh.Annotations
		_, marked := a[run.AnnotationBackupProblems]
		_, active := a[run.AnnotationCurrentRun]
		if !marked && !active && a[run.AnnotationLastBackupRun] == string(result.RunID) && a[run.AnnotationLastBackupCompletedAt] == result.BackupCompletedAt {
			return nil
		}
	}
	return err
}

// The Job has passed immutable contract validation. Reattachment must use
// the decisions that worker received, even if the current intervals differ.
func backupWorkerProblems(worker kube.ManagedWorker, result run.Result) []run.ProblemReason {
	var reasons []run.ProblemReason
	switch {
	case result.RepositorySetupFailed:
		reasons = append(reasons, run.ProblemRepositorySetupFailed)
	case result.Backup.Attempted && !result.Backup.Succeeded:
		reasons = append(reasons, run.ProblemBackupFailed)
	}
	if result.Verification.Attempted && !result.Verification.Succeeded {
		reasons = append(reasons, run.ProblemVerificationFailed)
	}
	if result.Retention.Attempted && !result.Retention.Succeeded {
		reasons = append(reasons, run.ProblemRetentionFailed)
	}
	if result.Prune.Attempted && !result.Prune.Succeeded {
		reasons = append(reasons, run.ProblemPruneFailed)
	}
	verify, prune, valid := backupDecisions(worker)
	// A failed verification stops retention, and a failed retention stops
	// prune. Those skips are expected even if the original policy requested both.
	expectVerify := verify && result.Backup.Succeeded
	expectRetention := result.Backup.Succeeded && (!verify || result.Verification.Succeeded)
	expectPrune := prune && result.Retention.Succeeded
	if !valid || result.Verification.Attempted != expectVerify || result.Retention.Attempted != expectRetention || result.Prune.Attempted != expectPrune ||
		(worker.Succeeded && (!result.Backup.Succeeded || result.Error != "" || len(reasons) != 0)) {
		reasons = append(reasons, run.ProblemWorkerResultFailed)
	}
	if len(reasons) == 0 && (!worker.Succeeded || result.Error != "") {
		reasons = append(reasons, run.ProblemWorkerFailed)
	}
	return reasons
}

func backupDecisions(worker kube.ManagedWorker) (verify, prune, valid bool) {
	containers := worker.Job.Spec.Template.Spec.Containers
	if len(containers) != 1 {
		return false, false, false
	}
	decisions := map[string]bool{}
	for _, env := range containers[0].Env {
		if env.Name != "RESTIC_WORKER_VERIFY" && env.Name != "RESTIC_WORKER_PRUNE" {
			continue
		}
		if _, duplicate := decisions[env.Name]; duplicate || env.ValueFrom != nil || (env.Value != "true" && env.Value != "false") {
			return false, false, false
		}
		decisions[env.Name] = env.Value == "true"
	}
	return decisions["RESTIC_WORKER_VERIFY"], decisions["RESTIC_WORKER_PRUNE"], len(decisions) == 2
}
