package restic

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	NFSVolumeName = "nfs-data"
	NFSMountPath  = "/mnt/restic-nfs"
)

type role string

const (
	roleClone              role = "clone"
	roleVerificationTarget role = "verification-target"
	roleRestoreTarget      role = "restore-target"
	roleNFS                role = "nfs"
)

type pvcContract struct {
	role           role
	volumeName     string
	mountPath      string
	volumeReadOnly bool
	mountReadOnly  bool
}

type runnerStageContract struct {
	stage                  pipeline.Stage
	containerName          string
	command                []string
	args                   []string
	restartPolicy          corev1.RestartPolicy
	backoffLimit           int32
	pvcs                   []pvcContract
	requiresSelector       bool
	requiresSnapshotResult bool
	repositoryState        bool
	environment            environmentContract
}

type environmentContract struct {
	repositoryMountPath string
	credentialName      string
	credentialKey       string
}

func contractForStage(stage pipeline.Stage) (runnerStageContract, bool) {
	nfs := pvcContract{role: roleNFS, volumeName: NFSVolumeName, mountPath: NFSMountPath}
	common := runnerStageContract{
		stage: stage, command: []string{"/bin/sh", "-c"},
		restartPolicy: corev1.RestartPolicyNever, backoffLimit: 0,
		environment: environmentContract{
			repositoryMountPath: NFSMountPath,
			credentialName:      kube.RunnerCredentialSecretName,
			credentialKey:       kube.RunnerCredentialSecretKey,
		},
	}
	switch stage {
	case pipeline.StageBackup:
		common.args = []string{Script(stage)}
		common.containerName = "restic"
		common.pvcs = []pvcContract{
			{role: roleClone, volumeName: "clone-data", mountPath: "/data", volumeReadOnly: true, mountReadOnly: true},
			nfs,
		}
		common.requiresSnapshotResult = true
	case pipeline.StageVerification:
		common.args = []string{Script(stage)}
		common.containerName = "verify-restore"
		common.pvcs = []pvcContract{
			{role: roleClone, volumeName: "clone-data", mountPath: "/snapshot", volumeReadOnly: true, mountReadOnly: true},
			{role: roleVerificationTarget, volumeName: "restore-data", mountPath: "/restore-target"},
			nfs,
		}
		common.requiresSelector = true
		common.requiresSnapshotResult = true
	case pipeline.StageRestore:
		common.args = []string{Script(stage)}
		common.containerName = "restic"
		common.pvcs = []pvcContract{
			{role: roleRestoreTarget, volumeName: "target-data", mountPath: "/target"},
			nfs,
		}
		common.requiresSelector = true
		common.requiresSnapshotResult = true
	case pipeline.StageBootstrapProbe:
		common.args = []string{Script(stage)}
		common.containerName = "restic-probe"
		common.pvcs = []pvcContract{
			{role: roleRestoreTarget, volumeName: "target-data", mountPath: "/data", volumeReadOnly: true, mountReadOnly: true},
			nfs,
		}
	case pipeline.StageRepositoryInspect, pipeline.StageRepositoryRestoreResolve, pipeline.StageRepositoryRestoreValidate, pipeline.StageRepositoryInit, pipeline.StageRepositoryCommit, pipeline.StageRetention:
		common.repositoryState = true
		common.containerName = "repository-state"
		common.command = []string{"/usr/local/bin/backup-orchestrator"}
		common.args = []string{"repository-state"}
		metadataMount := nfs
		if stage == pipeline.StageRepositoryInspect || stage == pipeline.StageRepositoryRestoreResolve || stage == pipeline.StageRepositoryRestoreValidate {
			metadataMount.volumeReadOnly = true
			metadataMount.mountReadOnly = true
		}
		common.pvcs = []pvcContract{metadataMount}
	default:
		return runnerStageContract{}, false
	}
	return common, true
}

// RunnerJob identifies the common logical inputs for every typed runner Job.
// Stage-specific Kubernetes behavior is supplied only by the private contract.
type RunnerJob struct {
	Name             string
	Namespace        string
	Image            string
	Metadata         kube.Metadata
	TargetPVC        string
	RepositoryScope  repository.Scope
	RepositoryLayout repository.Layout
}

type BackupJob struct {
	RunnerJob
	ClonePVCName string
	ResticHost   string
}

type VerificationJob struct {
	RunnerJob
	ClonePVCName        string
	VerificationPVCName string
	ResticSnapshotID    string
	// MutateSnapshot is an E2E-only fault injection. It intentionally renders a
	// Job that is incompatible with the normal immutable read-only contract.
	MutateSnapshot bool
}

type RestoreJob struct {
	RunnerJob
	ResticSnapshotID string
	Bootstrap        bool
	CanonicalRequest string
}

type BootstrapProbeJob struct {
	RunnerJob
}

type RepositoryStateJob struct {
	RunnerJob
	Request repositorystate.Request
}

func BuildBackupJob(spec BackupJob) (*batchv1.Job, error) {
	if spec.RepositoryLayout != repository.LayoutV2 {
		return nil, fmt.Errorf("candidate backup requires v2 repository layout")
	}
	if spec.Metadata.Annotations[kube.AnnotationRepositoryScope] != string(spec.RepositoryScope) {
		return nil, fmt.Errorf("candidate backup metadata does not match repository scope")
	}
	tags, err := repository.SnapshotTags(repository.Source{Scope: spec.RepositoryScope, Namespace: spec.Namespace, PVC: spec.TargetPVC}, spec.Metadata.Labels[kube.LabelPipelineID])
	if err != nil {
		return nil, fmt.Errorf("build typed candidate identity: %w", err)
	}
	environment := []corev1.EnvVar{
		{Name: "RESTIC_HOST", Value: spec.ResticHost},
		{Name: "RESTIC_TAG_IDENTITY", Value: tags[0]},
		{Name: "RESTIC_TAG_SCOPE", Value: tags[1]},
		{Name: "RESTIC_TAG_NAMESPACE", Value: tags[2]},
		{Name: "RESTIC_TAG_PVC", Value: tags[3]},
		{Name: "RESTIC_TAG_PIPELINE", Value: tags[4]},
	}
	return renderRunnerJob(spec.RunnerJob, pipeline.StageBackup, environment, map[role]string{
		roleClone: spec.ClonePVCName, roleNFS: kube.NFSClaimName,
	}, false)
}

func BuildVerificationJob(spec VerificationJob) (*batchv1.Job, error) {
	if err := repository.ValidateFullResticID("verification Restic snapshot ID", spec.ResticSnapshotID); err != nil {
		return nil, err
	}
	if spec.RepositoryLayout != repository.LayoutV2 {
		return nil, fmt.Errorf("candidate verification requires v2 repository layout")
	}
	if spec.Metadata.Annotations[kube.AnnotationRepositoryScope] != string(spec.RepositoryScope) {
		return nil, fmt.Errorf("candidate verification metadata does not match repository scope")
	}
	if _, err := repository.SnapshotTags(repository.Source{Scope: spec.RepositoryScope, Namespace: spec.Namespace, PVC: spec.TargetPVC}, spec.Metadata.Labels[kube.LabelPipelineID]); err != nil {
		return nil, fmt.Errorf("validate typed candidate identity: %w", err)
	}
	environment := []corev1.EnvVar{{Name: "RESTIC_SNAPSHOT_ID", Value: spec.ResticSnapshotID}}
	if spec.MutateSnapshot {
		environment = append(environment, corev1.EnvVar{Name: "MUTATE_VERIFICATION_SNAPSHOT", Value: "true"})
	}
	return renderRunnerJob(spec.RunnerJob, pipeline.StageVerification, environment, map[role]string{
		roleClone: spec.ClonePVCName, roleVerificationTarget: spec.VerificationPVCName, roleNFS: kube.NFSClaimName,
	}, spec.MutateSnapshot)
}

func BuildRestoreJob(spec RestoreJob) (*batchv1.Job, error) {
	if err := repository.ValidateFullResticID("restore Restic snapshot ID", spec.ResticSnapshotID); err != nil {
		return nil, err
	}
	if spec.RepositoryLayout != repository.LayoutV2 {
		return nil, fmt.Errorf("restore runner requires v2 repository layout")
	}
	if spec.Metadata.Annotations[kube.AnnotationRepositoryScope] != string(spec.RepositoryScope) {
		return nil, fmt.Errorf("restore runner metadata does not match repository scope")
	}
	durable, err := repositorystate.ParseRestoreRequest([]byte(spec.CanonicalRequest))
	if err != nil {
		return nil, fmt.Errorf("restore runner requires a canonical durable request: %w", err)
	}
	if durable.RequestID != spec.Metadata.Labels[kube.LabelPipelineID] ||
		durable.Operation != pipeline.Operation(spec.Metadata.Labels[kube.LabelOperation]) ||
		durable.Source() != (repository.Source{Scope: spec.RepositoryScope, Namespace: spec.Namespace, PVC: spec.TargetPVC}) ||
		durable.SnapshotID != spec.ResticSnapshotID || spec.Bootstrap != (durable.Operation == pipeline.OperationBootstrapRestore) {
		return nil, fmt.Errorf("restore runner does not match its canonical durable request")
	}
	metadata := kube.Metadata{Labels: cloneStrings(spec.Metadata.Labels), Annotations: cloneStrings(spec.Metadata.Annotations)}
	if metadata.Annotations == nil {
		metadata.Annotations = make(map[string]string)
	}
	metadata.Annotations[kube.AnnotationRestoreRequest] = spec.CanonicalRequest
	spec.Metadata = metadata
	environment := []corev1.EnvVar{{Name: "RESTIC_SNAPSHOT_ID", Value: spec.ResticSnapshotID}}
	if spec.Bootstrap {
		environment = append(environment, corev1.EnvVar{Name: "BOOTSTRAP_RESTORE", Value: "true"})
	}
	return renderRunnerJob(spec.RunnerJob, pipeline.StageRestore, environment, map[role]string{
		roleRestoreTarget: spec.TargetPVC, roleNFS: kube.NFSClaimName,
	}, false)
}

func BuildBootstrapProbeJob(spec BootstrapProbeJob) (*batchv1.Job, error) {
	if spec.RepositoryLayout != repository.LayoutV2 {
		return nil, fmt.Errorf("bootstrap probe requires v2 repository layout")
	}
	if spec.Metadata.Annotations[kube.AnnotationRepositoryScope] != string(spec.RepositoryScope) {
		return nil, fmt.Errorf("bootstrap probe metadata does not match repository scope")
	}
	return renderRunnerJob(spec.RunnerJob, pipeline.StageBootstrapProbe, nil, map[role]string{
		roleRestoreTarget: spec.TargetPVC, roleNFS: kube.NFSClaimName,
	}, false)
}

func BuildRepositoryStateJob(spec RepositoryStateJob) (*batchv1.Job, error) {
	stage := spec.Request.Operation.Stage()
	if stage == "" {
		return nil, fmt.Errorf("repository-state request has unsupported operation %q", spec.Request.Operation)
	}
	if err := validateRepositoryStateImage(spec.Image); err != nil {
		return nil, err
	}
	requestData, err := repositorystate.MarshalRequest(spec.Request)
	if err != nil {
		return nil, err
	}
	if spec.Namespace != spec.Request.Namespace || spec.TargetPVC != spec.Request.PVC {
		return nil, fmt.Errorf("repository-state runner namespace and target PVC must match its structured request")
	}
	if spec.Metadata.Labels[kube.LabelPipelineID] != kube.SafeLabelValue(spec.Request.PipelineID) || spec.Metadata.Annotations[kube.AnnotationSourcePVC] != spec.Request.PVC {
		return nil, fmt.Errorf("repository-state runner metadata does not match its structured request identity")
	}
	metadata := kube.Metadata{Labels: cloneStrings(spec.Metadata.Labels), Annotations: cloneStrings(spec.Metadata.Annotations)}
	if metadata.Annotations == nil {
		metadata.Annotations = make(map[string]string)
	}
	metadata.Annotations[kube.AnnotationRepositoryStateInput] = string(requestData)
	metadata.Annotations[kube.AnnotationRepositoryStateImage] = spec.Image
	spec.Metadata = metadata
	environment := []corev1.EnvVar{
		{Name: repositorystate.InputEnvironment, Value: string(requestData)},
		{Name: repositorystate.MountRootEnvironment, Value: NFSMountPath},
		{Name: repositorystate.JobNameEnvironment, Value: spec.Name},
		{
			Name: repositorystate.JobUIDEnvironment,
			ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{
				FieldPath: "metadata.labels['batch.kubernetes.io/controller-uid']",
			}},
		},
		{
			Name: "RESTIC_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: kube.RunnerCredentialSecretName},
				Key:                  kube.RunnerCredentialSecretKey,
			}},
		},
	}
	return renderRunnerJob(spec.RunnerJob, stage, environment, map[role]string{roleNFS: kube.NFSClaimName}, false)
}

func cloneStrings(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}

var semanticImageTag = regexp.MustCompile(`^v?[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.-]+)?$`)

const LocalRunnerImage = "homelab/backup-orchestrator:local"

// ValidateRunnerImage requires the combined project runner image to be pinned
// to an immutable semantic-version tag or digest. The local tag exists only
// for the minikube development harness.
func ValidateRunnerImage(image string) error {
	if image != strings.TrimSpace(image) || strings.ContainsAny(image, " \t\r\n") {
		return fmt.Errorf("combined runner image reference is malformed")
	}
	if strings.Contains(image, "@sha256:") {
		parts := strings.Split(image, "@sha256:")
		if len(parts) == 2 && parts[0] != "" && lowerHex64(parts[1]) {
			return nil
		}
		return fmt.Errorf("combined runner image digest is malformed")
	}
	lastSlash := strings.LastIndex(image, "/")
	lastColon := strings.LastIndex(image, ":")
	if lastColon <= lastSlash || lastColon == len(image)-1 {
		return fmt.Errorf("combined runner image must use an immutable semantic-version tag or digest")
	}
	tag := image[lastColon+1:]
	if tag == "local" {
		if image != LocalRunnerImage {
			return fmt.Errorf("the local tag is reserved for the minikube combined runner image %s", LocalRunnerImage)
		}
		return nil
	}
	if !semanticImageTag.MatchString(tag) {
		return fmt.Errorf("combined runner image tag %q is not an immutable semantic version", tag)
	}
	return nil
}

func validateRepositoryStateImage(image string) error {
	return ValidateRunnerImage(image)
}

func renderRunnerJob(spec RunnerJob, stage pipeline.Stage, environment []corev1.EnvVar, claims map[role]string, mutateSnapshot bool) (*batchv1.Job, error) {
	contract, supported := contractForStage(stage)
	if !supported {
		return nil, fmt.Errorf("unsupported runner stage %q", stage)
	}
	if spec.Name == "" || spec.Namespace == "" || spec.TargetPVC == "" {
		return nil, fmt.Errorf("runner name, namespace, and target PVC are required")
	}
	if spec.Image == "" {
		return nil, fmt.Errorf("runner image is required")
	}
	if metadataStage := spec.Metadata.Labels[kube.LabelStage]; metadataStage != string(stage) {
		return nil, fmt.Errorf("runner stage %q does not match metadata stage %q", stage, metadataStage)
	}
	if !contract.repositoryState {
		environment = append(commonEnvironment(spec, contract.environment), environment...)
	}

	mounts := make([]corev1.VolumeMount, 0, len(contract.pvcs))
	volumes := make([]corev1.Volume, 0, len(contract.pvcs))
	for _, pvc := range contract.pvcs {
		claimName := claims[pvc.role]
		if claimName == "" {
			return nil, fmt.Errorf("runner stage %q requires logical PVC role %q", stage, pvc.role)
		}
		volumeReadOnly, mountReadOnly := pvc.volumeReadOnly, pvc.mountReadOnly
		if mutateSnapshot && pvc.role == roleClone {
			volumeReadOnly, mountReadOnly = false, false
		}
		mounts = append(mounts, corev1.VolumeMount{Name: pvc.volumeName, MountPath: pvc.mountPath, ReadOnly: mountReadOnly})
		volumes = append(volumes, pvcVolume(pvc.volumeName, claimName, volumeReadOnly))
	}

	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: spec.Namespace, Labels: spec.Metadata.Labels, Annotations: spec.Metadata.Annotations},
		Spec: batchv1.JobSpec{
			BackoffLimit: &contract.backoffLimit,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: spec.Metadata.Labels, Annotations: runnerPodAnnotations(spec.Metadata.Annotations, contract.repositoryState, stage)},
				Spec: corev1.PodSpec{
					RestartPolicy: contract.restartPolicy,
					Containers: []corev1.Container{{
						Name: contract.containerName, Image: spec.Image, ImagePullPolicy: corev1.PullIfNotPresent,
						Command: append([]string(nil), contract.command...), Args: append([]string(nil), contract.args...),
						Env: environment, VolumeMounts: mounts,
					}},
					Volumes: volumes,
				},
			},
		},
	}, nil
}

func runnerPodAnnotations(annotations map[string]string, repositoryState bool, stage pipeline.Stage) map[string]string {
	if stage == pipeline.StageRestore {
		return map[string]string{kube.AnnotationRestoreRequest: annotations[kube.AnnotationRestoreRequest]}
	}
	if !repositoryState {
		return nil
	}
	return map[string]string{
		kube.AnnotationRepositoryStateInput: annotations[kube.AnnotationRepositoryStateInput],
		kube.AnnotationRepositoryStateImage: annotations[kube.AnnotationRepositoryStateImage],
	}
}

func commonEnvironment(spec RunnerJob, contract environmentContract) []corev1.EnvVar {
	repositoryPath := contract.repositoryMountPath + "/" + spec.Namespace + "-" + spec.TargetPVC
	if spec.RepositoryLayout != "" || spec.RepositoryScope != "" {
		paths, err := repository.Resolve(contract.repositoryMountPath, repository.Source{
			Scope: spec.RepositoryScope, Namespace: spec.Namespace, PVC: spec.TargetPVC,
		}, spec.RepositoryLayout)
		if err != nil {
			// Stage builders validate these values before rendering. Keeping the
			// renderer total avoids introducing an untyped path fallback.
			repositoryPath = ""
		} else {
			repositoryPath = paths.Repository
		}
	}
	environment := []corev1.EnvVar{
		{Name: "TARGET_NS", Value: spec.Namespace},
		{Name: "TARGET_PVC", Value: spec.TargetPVC},
		{Name: "RESTIC_REPOSITORY", Value: repositoryPath},
		{
			Name: "RESTIC_PASSWORD",
			ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: contract.credentialName},
				Key:                  contract.credentialKey,
			}},
		},
	}
	if spec.RepositoryLayout == repository.LayoutV2 {
		environment = append(environment,
			corev1.EnvVar{Name: "REPOSITORY_SCOPE", Value: string(spec.RepositoryScope)},
			corev1.EnvVar{Name: "PIPELINE_ID", Value: spec.Metadata.Labels[kube.LabelPipelineID]},
		)
	}
	return append(environment, protocolEnvironment()...)
}

func protocolEnvironment() []corev1.EnvVar {
	return []corev1.EnvVar{
		{Name: "RESTIC_EXIT_SUCCESS", Value: strconv.Itoa(int(ExitCodeSuccess))},
		{Name: "RESTIC_EXIT_REPOSITORY_EXISTS_EMPTY", Value: strconv.Itoa(int(ExitCodeRepositoryExistsEmpty))},
		{Name: "RESTIC_EXIT_REPOSITORY_EXISTS_NOT_EMPTY", Value: strconv.Itoa(int(ExitCodeRepositoryExistsNotEmpty))},
		{Name: "RESTIC_EXIT_FAILURE", Value: strconv.Itoa(int(ExitCodeFailure))},
		{Name: "RESTIC_EXIT_VERIFICATION_MISMATCH", Value: strconv.Itoa(int(ExitCodeVerificationMismatch))},
	}
}

func pvcVolume(name, claimName string, readOnly bool) corev1.Volume {
	return corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
			ClaimName: claimName, ReadOnly: readOnly,
		}},
	}
}
