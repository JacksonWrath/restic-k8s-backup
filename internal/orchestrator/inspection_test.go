package orchestrator

import (
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	batchv1 "k8s.io/api/batch/v1"
)

func setInspectionRequest(job *batchv1.Job, value string) {
	for container := range job.Spec.Template.Spec.Containers {
		for env := range job.Spec.Template.Spec.Containers[container].Env {
			if job.Spec.Template.Spec.Containers[container].Env[env].Name == restic.InspectionRequestEnvironment {
				job.Spec.Template.Spec.Containers[container].Env[env].Value = value
				return
			}
		}
	}
}
