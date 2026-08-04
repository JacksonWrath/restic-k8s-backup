package orchestrator

import (
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
)

func resourceName(prefix, pvc string, id run.ID) string {
	n := prefix + "-" + pvc + "-" + string(id)[len(id)-16:]
	if len(n) > 63 {
		n = prefix + "-" + pvc[:63-len(prefix)-18] + "-" + string(id)[len(id)-16:]
	}
	return n
}

func repositoryRef(cluster, namespace, pvc string) (repository.RepositoryRef, error) {
	return repository.NewRepositoryRef(cluster, namespace, pvc)
}

func ptr(s string) *string { return &s }

func workerIdentityEnv(ref repository.RepositoryRef, id run.ID) []corev1.EnvVar {
	return []corev1.EnvVar{{Name: "RESTIC_WORKER_REPOSITORY", Value: ref.ClusterName + "/" + ref.Namespace + "/" + ref.PVC}, {Name: "RESTIC_WORKER_RUN_ID", Value: string(id)}}
}
