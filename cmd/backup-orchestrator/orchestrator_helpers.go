package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (o *Orchestrator) settingsFromPVC(pvc *corev1.PersistentVolumeClaim) (PVCSettings, error) {
	settings := PVCSettings{
		SnapshotClass: o.config.DefaultSnapshotClass,
		KeepDaily:     o.config.DefaultKeepDaily,
		KeepWeekly:    o.config.DefaultKeepWeekly,
	}

	if pvc.Annotations == nil {
		return settings, nil
	}
	if value := strings.TrimSpace(pvc.Annotations[snapshotClassAnnotation]); value != "" {
		settings.SnapshotClass = value
	}
	if value := strings.TrimSpace(pvc.Annotations[keepDailyAnnotation]); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return settings, fmt.Errorf("invalid %s: %q", keepDailyAnnotation, value)
		}
		settings.KeepDaily = parsed
	}
	if value := strings.TrimSpace(pvc.Annotations[keepWeeklyAnnotation]); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return settings, fmt.Errorf("invalid %s: %q", keepWeeklyAnnotation, value)
		}
		settings.KeepWeekly = parsed
	}
	return settings, nil
}

func (o *Orchestrator) verificationDue(pvc *corev1.PersistentVolumeClaim) (bool, error) {
	if o.config.RestoreVerifyInterval <= 0 {
		return false, nil
	}
	if pvc.Annotations == nil {
		return true, nil
	}

	raw := strings.TrimSpace(pvc.Annotations[lastRestoreValidationAt])
	if raw == "" {
		return true, nil
	}

	lastValidated, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return false, fmt.Errorf("invalid %s: %q", lastRestoreValidationAt, raw)
	}

	return o.now().Sub(lastValidated) >= o.config.RestoreVerifyInterval, nil
}

func (o *Orchestrator) loadResticPassword(ctx context.Context) (string, error) {
	if strings.TrimSpace(o.config.ResticSecretName) == "" {
		return "", fmt.Errorf("restic secret name must be provided")
	}
	if strings.TrimSpace(o.config.ResticSecretKey) == "" {
		return "", fmt.Errorf("restic secret key must be provided")
	}

	secret, err := o.k8sClient.CoreV1().Secrets(o.config.ResticSecretNamespace).Get(ctx, o.config.ResticSecretName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("required restic secret %s/%s not found: %w", o.config.ResticSecretNamespace, o.config.ResticSecretName, err)
	}
	value, ok := secret.Data[o.config.ResticSecretKey]
	if !ok {
		return "", fmt.Errorf("required restic secret %s/%s is missing key %q", o.config.ResticSecretNamespace, o.config.ResticSecretName, o.config.ResticSecretKey)
	}
	if len(value) == 0 {
		return "", fmt.Errorf("required restic secret %s/%s key %q is empty", o.config.ResticSecretNamespace, o.config.ResticSecretName, o.config.ResticSecretKey)
	}
	return string(value), nil
}

func (o *Orchestrator) metadataFor(identity pipeline.Identity, stage pipeline.Stage, related kube.Relationships) kube.Metadata {
	return kube.MetadataBuilder{
		OrchestratedBy: o.orchestratedByValue(),
		Clock:          o.clock(),
	}.Build(identity, stage, related)
}

func (o *Orchestrator) orchestratedByValue() string {
	if o.config.CurrentJobName != "" {
		return o.config.CurrentJobName
	}
	return "backup-orchestrator"
}

func (o *Orchestrator) resourceName(prefix string, identity pipeline.Identity) string {
	return pipeline.ResourceName(prefix, identity.SourcePVC, identity.PipelineID)
}

func (o *Orchestrator) clock() pipeline.Clock {
	if o.identitySource.Clock != nil {
		return o.identitySource.Clock
	}
	return pipeline.RealClock{}
}

func (o *Orchestrator) now() time.Time {
	return o.clock().Now()
}

func (o *Orchestrator) ensurePipelineIdentity(state *PipelineState, pvcName string, operation pipeline.Operation) error {
	if state.Identity.PipelineID != "" {
		return nil
	}
	source := o.identitySource
	if source.Clock == nil && source.IDs == nil {
		source = pipeline.NewIdentitySource()
	}
	identity, err := source.New(pvcName, operation)
	if err != nil {
		return err
	}
	state.Identity = identity
	return nil
}

func jobCompletion(status batchv1.JobStatus) (bool, bool) {
	for _, cond := range status.Conditions {
		switch {
		case cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue:
			return true, true
		case cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue:
			return true, false
		}
	}
	if status.Succeeded > 0 {
		return true, true
	}
	if status.Failed > 0 {
		return true, false
	}
	return false, false
}

func pollWithContext(ctx context.Context, interval time.Duration, fn func() (bool, error)) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		done, err := fn()
		if err != nil {
			return err
		}
		if done {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func pollValueWithContext[T any](ctx context.Context, interval time.Duration, fn func() (T, bool, error)) (T, error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var zero T
	for {
		value, done, err := fn()
		if err != nil {
			return zero, err
		}
		if done {
			return value, nil
		}

		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-ticker.C:
		}
	}
}

func stringPtr(v string) *string {
	return &v
}
