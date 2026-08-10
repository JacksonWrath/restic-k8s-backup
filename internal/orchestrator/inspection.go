package orchestrator

import (
	"context"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

func (o *Orchestrator) inspect(ctx context.Context, pvc *corev1.PersistentVolumeClaim, ref repository.RepositoryRef, op run.Operation, current run.ID, requested string, items []kube.ManagedInspection, canCreate bool) (repository.InspectionResult, bool, bool, error) {
	var matching *kube.ManagedInspection
	for _, item := range items {
		if item.Identity.SourcePVC != pvc.Name {
			continue
		}
		if matching != nil {
			return repository.InspectionResult{}, false, false, fmt.Errorf("multiple inspection Jobs exist for PVC")
		}
		item := item
		matching = &item
	}
	if matching != nil {
		item := *matching
		request, err := inspectionRequestFromJob(item.Job)
		if err != nil {
			return repository.InspectionResult{}, false, false, err
		}
		spec, err := o.inspectionSpec(pvc.Namespace, item.Job.Name, item.Identity, request)
		if err != nil {
			return repository.InspectionResult{}, false, false, err
		}
		expectedRef, err := repositoryRef(o.config.ClusterName, pvc.Namespace, item.Identity.SourcePVC)
		if err != nil {
			return repository.InspectionResult{}, false, false, err
		}
		if request.Operation != item.Identity.Operation || request.Repository != expectedRef {
			return repository.InspectionResult{}, false, false, fmt.Errorf("inspection request does not match Job identity")
		}
		observed, _, err := o.kube.ObserveInspectionJob(ctx, spec)
		if err != nil {
			return repository.InspectionResult{}, false, false, err
		}
		if !observed.Terminal {
			return repository.InspectionResult{}, false, false, nil
		}
		result, err := o.kube.InspectionResult(ctx, spec)
		if err != nil {
			return repository.InspectionResult{}, false, false, err
		}
		if err := o.kube.DeleteInspectionJob(ctx, spec); err != nil {
			return repository.InspectionResult{}, false, false, err
		}
		o.logger.Info("inspection result consumed", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", request.Operation, "run_id", request.RunID, "status", result.Status)
		if request.Operation != op || request.Repository != ref || request.CurrentRunID != current || request.RequestedSnapshotID != requested {
			if !canCreate {
				return repository.InspectionResult{}, false, false, nil
			}
			return o.createInspection(ctx, pvc, ref, op, current, requested)
		}
		return result, true, false, nil
	}
	if !canCreate {
		return repository.InspectionResult{}, false, false, nil
	}
	return o.createInspection(ctx, pvc, ref, op, current, requested)
}

func (o *Orchestrator) inspectionSpec(namespace, name string, identity kube.ManagedIdentity, request repository.InspectionRequest) (kube.InspectionJobSpec, error) {
	encoded, err := restic.EncodeInspectionRequest(request)
	if err != nil {
		return kube.InspectionJobSpec{}, err
	}
	return kube.InspectionJobSpec{Name: name, Namespace: namespace, Identity: identity, Request: request, Image: o.config.ResticImage, Args: restic.InspectionArgs(), Env: []corev1.EnvVar{{Name: restic.InspectionRequestEnvironment, Value: encoded}, {Name: restic.InspectionMountRootEnvironment, Value: kube.NFSMountPath}}, ActiveDeadline: o.config.WorkerActiveDeadline}, nil
}

func (o *Orchestrator) createInspection(ctx context.Context, pvc *corev1.PersistentVolumeClaim, ref repository.RepositoryRef, op run.Operation, current run.ID, requested string) (repository.InspectionResult, bool, bool, error) {
	id, err := o.ids.New()
	if err != nil {
		return repository.InspectionResult{}, false, false, err
	}
	request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: id, Operation: op, Repository: ref, CurrentRunID: current, RequestedSnapshotID: requested}
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: pvc.Name, Operation: op}
	spec, err := o.inspectionSpec(pvc.Namespace, resourceName("inspect", pvc.Name, id), identity, request)
	if err != nil {
		return repository.InspectionResult{}, false, false, err
	}
	_, err = o.kube.CreateInspectionJob(ctx, spec)
	if err == nil {
		o.logger.Info("inspection dispatched", "cluster", o.config.ClusterName, "namespace", pvc.Namespace, "pvc", pvc.Name, "operation", op, "run_id", id, "job", spec.Name)
	}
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
