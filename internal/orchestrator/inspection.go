package orchestrator

import (
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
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
