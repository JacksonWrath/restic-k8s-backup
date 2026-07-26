package restic

import (
	"fmt"
	"strconv"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	NFSVolumeName = "nfs-data"
	NFSMountPath  = "/mnt/restic-nfs"
)

type ResultExpectation string

const (
	ExpectBackupSnapshotID     ResultExpectation = "backup-snapshot-id"
	ExpectVerificationID       ResultExpectation = "verification-snapshot-id"
	ExpectRestoreSnapshotID    ResultExpectation = "restore-snapshot-id"
	ExpectBootstrapEligibility ResultExpectation = "bootstrap-eligibility"
)

type RunnerSpec struct {
	Name              string
	Namespace         string
	Image             string
	ContainerName     string
	Stage             pipeline.Stage
	Metadata          kube.Metadata
	Script            string
	Environment       []corev1.EnvVar
	VolumeMounts      []corev1.VolumeMount
	Volumes           []corev1.Volume
	ResultExpectation ResultExpectation
}

func BuildRunnerJob(spec RunnerSpec) (*batchv1.Job, error) {
	if spec.Name == "" || spec.Namespace == "" {
		return nil, fmt.Errorf("runner name and namespace are required")
	}
	if spec.Image == "" || spec.ContainerName == "" || spec.Script == "" {
		return nil, fmt.Errorf("runner image, container name, and script are required")
	}
	if metadataStage := spec.Metadata.Labels[kube.LabelStage]; metadataStage != string(spec.Stage) {
		return nil, fmt.Errorf("runner stage %q does not match metadata stage %q", spec.Stage, metadataStage)
	}
	if err := validateResultExpectation(spec.Stage, spec.ResultExpectation); err != nil {
		return nil, err
	}

	backoffLimit := int32(0)
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        spec.Name,
			Namespace:   spec.Namespace,
			Labels:      spec.Metadata.Labels,
			Annotations: spec.Metadata.Annotations,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit: &backoffLimit,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: spec.Metadata.Labels},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{
						{
							Name:            spec.ContainerName,
							Image:           spec.Image,
							ImagePullPolicy: corev1.PullIfNotPresent,
							Command:         []string{"/bin/sh", "-c"},
							Args:            []string{spec.Script},
							Env:             spec.Environment,
							VolumeMounts:    spec.VolumeMounts,
						},
					},
					Volumes: spec.Volumes,
				},
			},
		},
	}, nil
}

type EnvironmentSpec struct {
	TargetNamespace string
	TargetPVC       string
	Repository      string
}

func CommonEnvironment(spec EnvironmentSpec) []corev1.EnvVar {
	return []corev1.EnvVar{
		{Name: "TARGET_NS", Value: spec.TargetNamespace},
		{Name: "TARGET_PVC", Value: spec.TargetPVC},
		{Name: "RESTIC_REPOSITORY", Value: spec.Repository},
		{
			Name: "RESTIC_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: kube.RunnerCredentialSecretName},
				Key:                  kube.RunnerCredentialSecretKey,
			}},
		},
		{Name: "RESTIC_EXIT_SUCCESS", Value: strconv.Itoa(int(ExitCodeSuccess))},
		{Name: "RESTIC_EXIT_REPOSITORY_EXISTS_EMPTY", Value: strconv.Itoa(int(ExitCodeRepositoryExistsEmpty))},
		{Name: "RESTIC_EXIT_REPOSITORY_EXISTS_NOT_EMPTY", Value: strconv.Itoa(int(ExitCodeRepositoryExistsNotEmpty))},
		{Name: "RESTIC_EXIT_FAILURE", Value: strconv.Itoa(int(ExitCodeFailure))},
		{Name: "RESTIC_EXIT_VERIFICATION_MISMATCH", Value: strconv.Itoa(int(ExitCodeVerificationMismatch))},
	}
}

func NFSVolumeMount() corev1.VolumeMount {
	return corev1.VolumeMount{Name: NFSVolumeName, MountPath: NFSMountPath}
}

func NFSVolume(claimName string) corev1.Volume {
	return PVCVolume(NFSVolumeName, claimName, false)
}

func PVCVolume(name, claimName string, readOnly bool) corev1.Volume {
	return corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: claimName,
				ReadOnly:  readOnly,
			},
		},
	}
}

func validateResultExpectation(stage pipeline.Stage, expectation ResultExpectation) error {
	var want ResultExpectation
	switch stage {
	case pipeline.StageBackup:
		want = ExpectBackupSnapshotID
	case pipeline.StageVerification:
		want = ExpectVerificationID
	case pipeline.StageRestore:
		want = ExpectRestoreSnapshotID
	case pipeline.StageBootstrapProbe:
		want = ExpectBootstrapEligibility
	default:
		return fmt.Errorf("unsupported runner stage %q", stage)
	}
	if expectation != want {
		return fmt.Errorf("runner stage %q requires result expectation %q, got %q", stage, want, expectation)
	}
	return nil
}
