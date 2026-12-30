package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

func (o *Orchestrator) inspectionSpec(namespace, name string, identity kube.ManagedIdentity, request repository.InspectionRequest) (kube.InspectionJobSpec, error) {
	encoded, err := restic.EncodeInspectionRequest(request)
	if err != nil {
		return kube.InspectionJobSpec{}, err
	}
	return kube.InspectionJobSpec{Name: name, Namespace: namespace, Identity: identity, Request: request, Image: o.config.ResticImage, Args: restic.InspectionArgs(), Env: []corev1.EnvVar{{Name: restic.InspectionRequestEnvironment, Value: encoded}, {Name: restic.InspectionMountRootEnvironment, Value: kube.NFSMountPath}}, ActiveDeadline: o.config.WorkerActiveDeadline}, nil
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

type repositoryAnswer struct {
	request repository.InspectionRequest
	result  repository.InspectionResult
}

func (a *repositoryAnswer) matches(ref repository.RepositoryRef, operation run.Operation, current run.ID, snapshot string) bool {
	return a != nil && a.request.Repository == ref && a.request.Operation == operation &&
		a.request.CurrentRunID == current && a.request.RequestedSnapshotID == snapshot
}

func (o *Orchestrator) inspectRepository(ctx context.Context, p pvcWork, previous *repositoryAnswer, operation run.Operation, current run.ID, snapshot string) (*repositoryAnswer, error) {
	ref, err := repositoryRef(o.config.ClusterName, p.pvc.Namespace, p.pvc.Name)
	if err != nil {
		return nil, err
	}
	if previous.matches(ref, operation, current, snapshot) {
		return previous, nil
	}
	id, err := o.ids.New()
	if err != nil {
		return nil, err
	}
	request := repository.InspectionRequest{Version: repository.InspectionVersion, RunID: id, Repository: ref, Operation: operation, CurrentRunID: current, RequestedSnapshotID: snapshot}
	identity := kube.ManagedIdentity{Instance: o.config.ClusterName, RunID: id, SourcePVC: p.pvc.Name, Operation: operation}
	spec, err := o.inspectionSpec(p.pvc.Namespace, resourceName("inspect", p.pvc.Name, id), identity, request)
	if err != nil {
		return nil, err
	}
	if err := p.slot.waitForSlot(ctx); err != nil {
		return nil, err
	}
	job, err := o.kube.CreateInspectionJob(ctx, spec)
	if err != nil {
		if kube.IsCreateRefused(err) {
			p.slot.release()
			return nil, err
		}
		// An unsuccessful response may still have created the helper.
		// Waiting validates its complete immutable specification.
		answer, waitErr := o.consumeInspection(ctx, p, spec, false)
		if waitErr != nil {
			return nil, errors.Join(err, waitErr)
		}
		return answer, nil
	}
	spec.JobUID = job.UID
	return o.consumeInspection(ctx, p, spec, false)
}

func (o *Orchestrator) resumeInspection(ctx context.Context, p pvcWork, item kube.ManagedInspection) (*repositoryAnswer, error) {
	spec, err := o.reattachedInspectionSpec(p.pvc.Namespace, item)
	if err != nil {
		p.slot.preserve()
		return nil, err
	}
	return o.consumeInspection(ctx, p, spec, true)
}

func (o *Orchestrator) reattachedInspectionSpec(namespace string, item kube.ManagedInspection) (kube.InspectionJobSpec, error) {
	request, err := inspectionRequestFromJob(item.Job)
	if err != nil {
		return kube.InspectionJobSpec{}, err
	}
	ref, err := repositoryRef(o.config.ClusterName, namespace, item.Identity.SourcePVC)
	if err != nil {
		return kube.InspectionJobSpec{}, err
	}
	if item.Job.UID == "" || item.Job.Namespace != namespace || request.Operation != item.Identity.Operation ||
		request.Repository != ref || request.RunID != item.Identity.RunID {
		return kube.InspectionJobSpec{}, fmt.Errorf("inspection request does not match immutable Job identity")
	}
	spec, err := o.inspectionSpec(namespace, item.Job.Name, item.Identity, request)
	spec.JobUID = item.Job.UID
	return spec, err
}

func (o *Orchestrator) consumeInspection(ctx context.Context, p pvcWork, spec kube.InspectionJobSpec, reattached bool) (*repositoryAnswer, error) {
	item, pod, err := o.kube.WaitForInspectionJob(ctx, spec, o.pollInterval)
	if err != nil {
		p.slot.preserve()
		return nil, err
	}
	spec.JobUID, spec.PodUID = item.Job.UID, pod.UID
	result, err := o.kube.InspectionResult(ctx, spec)
	if err != nil {
		p.slot.preserve()
		return nil, err
	}
	if err := o.kube.DeleteInspectionJob(ctx, spec); err != nil {
		p.slot.preserve()
		if spec.Identity.Operation == run.OperationBackup {
			reasons := []run.ProblemReason{run.ProblemCleanupFailed}
			if result.Status == repository.InspectionRepositoryError {
				reasons = append(reasons, run.ProblemRepositoryInspectionFailed)
			}
			err = o.backupFailure(ctx, p.pvc, "", err, reasons...)
		}
		return nil, err
	}
	o.logger.Info("inspection result consumed", "cluster", o.config.ClusterName, "namespace", p.pvc.Namespace, "pvc", p.pvc.Name, "operation", spec.Identity.Operation, "run_id", spec.Identity.RunID, "status", result.Status, "reattached", reattached)
	if err := p.slot.refresh(ctx); err != nil {
		p.slot.preserve()
		return nil, err
	}
	return &repositoryAnswer{request: spec.Request, result: result}, nil
}
