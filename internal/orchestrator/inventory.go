package orchestrator

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
)

type activeRunnerInventory struct {
	namespace   string
	description kube.PipelineResourceDescription
}

func (o *Orchestrator) inventoryActiveRunners(ctx context.Context, namespaces []string) ([]activeRunnerInventory, error) {
	var inventory []activeRunnerInventory
	for _, namespace := range namespaces {
		descriptions, err := o.kubeClient.DiscoverActiveRunnerJobs(ctx, namespace)
		if err != nil {
			return nil, fmt.Errorf("inventory active runners in namespace %s: %w", namespace, err)
		}
		for _, description := range descriptions {
			inventory = append(inventory, activeRunnerInventory{namespace: namespace, description: description})
		}
	}
	sort.Slice(inventory, func(i, j int) bool {
		if inventory[i].namespace == inventory[j].namespace {
			return inventory[i].description.Name < inventory[j].description.Name
		}
		return inventory[i].namespace < inventory[j].namespace
	})
	return inventory, nil
}

// preparePipelineWork attaches valid inventoried runners before applying PVC
// label or restore-only filtering. Jobs that cannot be safely attached retain
// one fixed capacity reservation each for the duration of this run.
func (o *Orchestrator) preparePipelineWork(ctx context.Context, enabledPVCs []corev1.PersistentVolumeClaim, inventory []activeRunnerInventory) ([]pipelineWork, int, []error, error) {
	enabled := make(map[string]corev1.PersistentVolumeClaim, len(enabledPVCs))
	for _, pvc := range enabledPVCs {
		enabled[namespacedName(pvc.Namespace, pvc.Name)] = pvc
	}

	bySource := make(map[string][]activeRunnerInventory)
	reservedActive := 0
	var problems []error
	for _, runner := range inventory {
		resource := observedResource(runner.description, runner.namespace)
		if resource.SourcePVC == "" || len(resource.ValidationIssues) > 0 {
			reservedActive++
			problems = append(problems, activeRunnerProblem(runner, resource.ValidationIssues))
			if resource.SourcePVC != "" {
				delete(enabled, namespacedName(runner.namespace, resource.SourcePVC))
			}
			continue
		}
		key := namespacedName(runner.namespace, resource.SourcePVC)
		bySource[key] = append(bySource[key], runner)
		delete(enabled, key)
	}

	work := make([]pipelineWork, 0, len(enabledPVCs)+len(bySource))
	keys := make([]string, 0, len(bySource))
	for key := range bySource {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		runners := bySource[key]
		metadata := runners[0].description.Metadata
		pvc, err := o.kubeClient.GetPVC(ctx, runners[0].namespace, metadata.SourcePVC)
		if err != nil {
			if kube.IsNotFound(err) {
				reservedActive += len(runners)
				for _, runner := range runners {
					problems = append(problems, fmt.Errorf("active runner %s/%s is orphaned because source PVC %s/%s no longer exists; capacity remains reserved", runner.namespace, runner.description.Name, runner.namespace, metadata.SourcePVC))
				}
			} else {
				return nil, 0, nil, fmt.Errorf("inspect source PVC %s for %d active runner(s): %w", key, len(runners), err)
			}
			continue
		}

		state, err := o.detectPipelineState(ctx, pvc)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("reconstruct source PVC %s for active runner inventory: %w", key, err)
		}
		validTerminalRetention := len(runners) == 1 && state.Phase() == pipeline.PhaseRetentionCompleted && state.Artifacts().RepositoryJob == runners[0].description.Name
		if len(runners) != 1 || (!state.ActiveRunner() && !validTerminalRetention) || activeRunnerJobName(state) != runners[0].description.Name && !validTerminalRetention {
			for _, runner := range runners {
				complete := runner.description.Runner != nil && runner.description.Runner.Complete
				if !complete {
					reservedActive++
				}
			}
			reason := fmt.Sprintf("reconstructed phase %q does not identify the inventoried active Job", state.Phase())
			if state.Phase() == pipeline.PhaseNeedsAttention {
				reason = strings.Join(state.Reasons(), "; ")
			}
			for _, runner := range runners {
				problems = append(problems, fmt.Errorf("active runner %s/%s needs attention: %s; capacity remains reserved", runner.namespace, runner.description.Name, reason))
			}
			continue
		}

		jobName := activeRunnerJobName(state)
		if validTerminalRetention {
			jobName = state.Artifacts().RepositoryJob
		}
		o.logger.Info("reattaching inventoried runner", "namespace", pvc.Namespace, "pvc", pvc.Name, "job", jobName, "phase", state.Phase())
		work = append(work, pipelineWork{pvc: *pvc, state: state})
	}

	remaining := make([]corev1.PersistentVolumeClaim, 0, len(enabled))
	for _, pvc := range enabled {
		remaining = append(remaining, pvc)
	}
	sort.Slice(remaining, func(i, j int) bool {
		if remaining[i].Namespace == remaining[j].Namespace {
			return remaining[i].Name < remaining[j].Name
		}
		return remaining[i].Namespace < remaining[j].Namespace
	})
	for index := range remaining {
		pvc := remaining[index]
		state, err := o.detectPipelineState(ctx, &pvc)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("detect state for PVC %s/%s: %w", pvc.Namespace, pvc.Name, err)
		}
		hasRestoreTrigger := pvc.Annotations != nil && pvc.Annotations[restoreTriggerAnnotation] != ""
		hasBackupState := pvc.Annotations != nil && pvc.Annotations[lastBackupAtAnnotation] != ""
		hasRestoreState := pvc.Annotations != nil && pvc.Annotations[lastRestoreStatusAnnotation] == attemptSucceeded
		if o.config.RestoreOnly && !hasRestoreTrigger && (hasBackupState || hasRestoreState) && state.Identity().PipelineID == "" && state.Phase() != pipeline.PhaseNeedsAttention {
			o.logger.Debug("skipping PVC with durable backup or restore state in restore-only mode", "namespace", pvc.Namespace, "pvc", pvc.Name)
			continue
		}
		o.logger.Info("detected pipeline state", "namespace", pvc.Namespace, "pvc", pvc.Name, "phase", state.Phase(), "outcome", state.Outcome())
		work = append(work, pipelineWork{pvc: pvc, state: state})
	}
	return work, reservedActive, problems, nil
}

func activeRunnerProblem(runner activeRunnerInventory, issues []string) error {
	detail := "workflow identity is incomplete"
	if len(issues) > 0 {
		detail = strings.Join(issues, "; ")
	}
	return fmt.Errorf("active runner %s/%s failed ownership or immutable-contract validation: %s; capacity remains reserved", runner.namespace, runner.description.Name, detail)
}

func activeRunnerJobName(state pipeline.State) string {
	artifacts := state.Artifacts()
	switch state.Phase() {
	case pipeline.PhaseBackupJobActive:
		return artifacts.BackupJob
	case pipeline.PhaseVerificationJobActive:
		return artifacts.VerificationJob
	case pipeline.PhaseRestoreJobActive:
		return artifacts.RestoreJob
	case pipeline.PhaseBootstrapProbeActive:
		return artifacts.BootstrapProbeJob
	case pipeline.PhaseRepositoryInspectActive,
		pipeline.PhaseRepositoryInitActive,
		pipeline.PhaseRepositoryCommitActive,
		pipeline.PhaseRepositoryRestoreResolveActive,
		pipeline.PhaseRepositoryRestoreValidateActive,
		pipeline.PhaseRetentionActive:
		return artifacts.RepositoryJob
	default:
		return ""
	}
}

func namespacedName(namespace, name string) string {
	return namespace + "/" + name
}

func runnerPrerequisiteNamespaces(work []pipelineWork) []string {
	namespaces := make(map[string]struct{})
	for _, item := range work {
		if pipelineWorkMayCreateRunner(item) {
			namespaces[item.pvc.Namespace] = struct{}{}
		}
	}
	result := make([]string, 0, len(namespaces))
	for namespace := range namespaces {
		result = append(result, namespace)
	}
	sort.Strings(result)
	return result
}

func pipelineWorkMayCreateRunner(work pipelineWork) bool {
	if work.state.ActiveRunner() {
		return false
	}
	switch work.state.Phase() {
	case pipeline.PhaseSkipped,
		pipeline.PhaseVerificationJobCompleted,
		pipeline.PhaseRestoreJobCompleted,
		pipeline.PhaseRepositoryInspectCompleted,
		pipeline.PhaseRepositoryInitCompleted,
		pipeline.PhaseRepositoryCommitCompleted,
		pipeline.PhaseRetentionCompleted,
		pipeline.PhaseCleanupOnly,
		pipeline.PhaseNeedsAttention:
		return false
	default:
		return true
	}
}
