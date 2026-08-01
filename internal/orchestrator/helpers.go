package orchestrator

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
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
			return settings, fmt.Errorf("PVC %s/%s annotation %s must be an integer: %q", pvc.Namespace, pvc.Name, keepDailyAnnotation, value)
		}
		if parsed < 0 {
			return settings, fmt.Errorf("PVC %s/%s annotation %s must be non-negative: %q", pvc.Namespace, pvc.Name, keepDailyAnnotation, value)
		}
		settings.KeepDaily = parsed
	}
	if value := strings.TrimSpace(pvc.Annotations[keepWeeklyAnnotation]); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return settings, fmt.Errorf("PVC %s/%s annotation %s must be an integer: %q", pvc.Namespace, pvc.Name, keepWeeklyAnnotation, value)
		}
		if parsed < 0 {
			return settings, fmt.Errorf("PVC %s/%s annotation %s must be non-negative: %q", pvc.Namespace, pvc.Name, keepWeeklyAnnotation, value)
		}
		settings.KeepWeekly = parsed
	}
	if settings.KeepDaily == 0 && settings.KeepWeekly == 0 {
		return settings, fmt.Errorf(
			"PVC %s/%s retention annotations %s and %s cannot both resolve to zero: Restic requires at least one retention policy",
			pvc.Namespace, pvc.Name, keepDailyAnnotation, keepWeeklyAnnotation,
		)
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

	value, err := o.kubeClient.SecretValue(ctx, o.config.ResticSecretNamespace, o.config.ResticSecretName, o.config.ResticSecretKey)
	if err != nil {
		return "", fmt.Errorf("load required restic secret %s/%s: %w", o.config.ResticSecretNamespace, o.config.ResticSecretName, err)
	}
	return value, nil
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

func (o *Orchestrator) newPipelineState(pvcName string, operation pipeline.Operation) (pipeline.State, error) {
	source := o.identitySource
	if source.Clock == nil && source.IDs == nil {
		source = pipeline.NewIdentitySource()
	}
	identity, err := source.New(pvcName, operation)
	if err != nil {
		return nil, err
	}
	return pipeline.Ready(identity)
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
