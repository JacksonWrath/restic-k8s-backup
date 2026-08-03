package restic

import (
	"fmt"
	"slices"
	"strings"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	corev1 "k8s.io/api/core/v1"
)

// DiscoveredRunnerContract identifies the immutable workflow relationships a
// previously created runner must prove before the orchestrator reattaches to
// it. Data-runner image and deployment defaults remain configuration choices;
// repository-state image and structured input are exact contracts.
type DiscoveredRunnerContract struct {
	Stage               pipeline.Stage
	Namespace           string
	SourcePVCName       string
	ClonePVCName        string
	VerificationPVCName string
	ResticSnapshotID    string
	Image               string
	RepositoryRequest   string
	JobName             string
	PipelineID          string
	RepositoryScope     string
}

// ValidateDiscoveredRunner checks the stage behavior and immutable PVC,
// repository, selector, and credential relationships rendered into a Job.
func ValidateDiscoveredRunner(runner *kube.RunnerDescription, contract DiscoveredRunnerContract) []string {
	if runner == nil {
		return []string{"runner description is missing"}
	}
	issues := make([]string, 0)
	if runner.BackoffLimit == nil || *runner.BackoffLimit != 0 {
		issues = append(issues, "runner backoffLimit must be 0")
	}
	if runner.RestartPolicy != corev1.RestartPolicyNever {
		issues = append(issues, fmt.Sprintf("runner restartPolicy is %q, expected %q", runner.RestartPolicy, corev1.RestartPolicyNever))
	}
	if runner.InitContainers != 0 {
		issues = append(issues, fmt.Sprintf("runner has %d unexpected init containers", runner.InitContainers))
	}
	if runner.ContainerCount != 1 {
		return append(issues, fmt.Sprintf("runner has %d containers, expected exactly one", runner.ContainerCount))
	}

	if runner.HasEnvironmentSources {
		issues = append(issues, "runner has unexpected envFrom sources")
	}
	stageContract, supported := contractForStage(contract.Stage)
	if !supported {
		return append(issues, fmt.Sprintf("runner has unsupported stage %q", contract.Stage))
	}
	if runner.Name != stageContract.containerName {
		issues = append(issues, fmt.Sprintf("runner container is %q, expected %q", runner.Name, stageContract.containerName))
	}
	if !slices.Equal(runner.Command, stageContract.command) {
		issues = append(issues, fmt.Sprintf("runner command is %q, expected %s", runner.Command, strings.Join(stageContract.command, " ")))
	}
	if !slices.Equal(runner.Args, stageContract.args) {
		if stageContract.repositoryState {
			issues = append(issues, fmt.Sprintf("runner args do not match the known %q stage contract", contract.Stage))
		} else {
			issues = append(issues, fmt.Sprintf("runner script does not match the known %q stage contract", contract.Stage))
		}
	}

	environment := make(map[string]kube.EnvironmentDescription, len(runner.Environment))
	for _, variable := range runner.Environment {
		if _, found := environment[variable.Name]; found {
			issues = append(issues, fmt.Sprintf("runner environment contains duplicate %s entries", variable.Name))
			continue
		}
		environment[variable.Name] = variable
	}
	if stageContract.repositoryState {
		issues = append(issues, validateRepositoryStateEnvironment(runner, environment, contract, stageContract)...)
		claims := map[role]string{roleNFS: kube.NFSClaimName}
		issues = append(issues, validatePVCMounts(runner, stageContract.pvcs, claims)...)
		return issues
	}
	issues = append(issues, validateLiteralEnvironment(environment, "TARGET_NS", contract.Namespace)...)
	issues = append(issues, validateLiteralEnvironment(environment, "TARGET_PVC", contract.SourcePVCName)...)
	repositoryPath := stageContract.environment.repositoryMountPath + "/" + contract.Namespace + "-" + contract.SourcePVCName
	if contract.Stage == pipeline.StageBackup || contract.Stage == pipeline.StageVerification || contract.Stage == pipeline.StageRestore || contract.Stage == pipeline.StageBootstrapProbe {
		source := repository.Source{Scope: repository.Scope(contract.RepositoryScope), Namespace: contract.Namespace, PVC: contract.SourcePVCName}
		paths, err := repository.Resolve(stageContract.environment.repositoryMountPath, source, repository.LayoutV2)
		if err != nil {
			issues = append(issues, fmt.Sprintf("runner repository identity is invalid: %v", err))
		} else {
			repositoryPath = paths.Repository
		}
		issues = append(issues, validateLiteralEnvironment(environment, "REPOSITORY_SCOPE", contract.RepositoryScope)...)
		issues = append(issues, validateLiteralEnvironment(environment, "PIPELINE_ID", contract.PipelineID)...)
		if contract.Stage == pipeline.StageBackup {
			tags, err := repository.SnapshotTags(source, contract.PipelineID)
			if err != nil {
				issues = append(issues, fmt.Sprintf("candidate snapshot tags are invalid: %v", err))
			} else {
				for index, name := range []string{"RESTIC_TAG_IDENTITY", "RESTIC_TAG_SCOPE", "RESTIC_TAG_NAMESPACE", "RESTIC_TAG_PVC", "RESTIC_TAG_PIPELINE"} {
					issues = append(issues, validateLiteralEnvironment(environment, name, tags[index])...)
				}
			}
		}
	}
	issues = append(issues, validateLiteralEnvironment(environment, "RESTIC_REPOSITORY", repositoryPath)...)
	password, found := environment["RESTIC_PASSWORD"]
	if !found {
		issues = append(issues, "runner environment is missing RESTIC_PASSWORD")
	} else if password.Value != "" || !password.FromSecretKey || password.OtherValueSource || password.SecretKeyRefName != stageContract.environment.credentialName || password.SecretKeyRefKey != stageContract.environment.credentialKey {
		issues = append(issues, fmt.Sprintf("RESTIC_PASSWORD must use SecretKeyRef %s/%s", stageContract.environment.credentialName, stageContract.environment.credentialKey))
	}
	for _, expected := range protocolEnvironment() {
		issues = append(issues, validateLiteralEnvironment(environment, expected.Name, expected.Value)...)
	}
	if stageContract.requiresSelector {
		issues = append(issues, validateLiteralEnvironment(environment, "RESTIC_SNAPSHOT_ID", contract.ResticSnapshotID)...)
	} else if _, found := environment["RESTIC_SNAPSHOT_ID"]; found {
		issues = append(issues, fmt.Sprintf("%q runner unexpectedly receives RESTIC_SNAPSHOT_ID", contract.Stage))
	}

	claims := map[role]string{
		roleClone: contract.ClonePVCName, roleVerificationTarget: contract.VerificationPVCName,
		roleRestoreTarget: contract.SourcePVCName, roleNFS: kube.NFSClaimName,
	}
	issues = append(issues, validatePVCMounts(runner, stageContract.pvcs, claims)...)
	return issues
}

func validateRepositoryStateEnvironment(runner *kube.RunnerDescription, environment map[string]kube.EnvironmentDescription, contract DiscoveredRunnerContract, stageContract runnerStageContract) []string {
	issues := make([]string, 0)
	if err := validateRepositoryStateImage(contract.Image); err != nil {
		issues = append(issues, fmt.Sprintf("repository-state image is not immutable: %v", err))
	}
	request, err := repositorystate.ParseRequest([]byte(contract.RepositoryRequest))
	if err != nil {
		issues = append(issues, fmt.Sprintf("repository-state annotation is not a canonical request: %v", err))
	} else if request.Operation.Stage() != contract.Stage || request.Namespace != contract.Namespace || request.PVC != contract.SourcePVCName || request.PipelineID != contract.PipelineID {
		issues = append(issues, "repository-state request disagrees with Job workflow metadata")
	}
	if runner.Image != contract.Image {
		issues = append(issues, fmt.Sprintf("repository-state image is %q, expected immutable image %q", runner.Image, contract.Image))
	}
	issues = append(issues, validateLiteralEnvironment(environment, repositorystate.InputEnvironment, contract.RepositoryRequest)...)
	issues = append(issues, validateLiteralEnvironment(environment, repositorystate.MountRootEnvironment, stageContract.environment.repositoryMountPath)...)
	issues = append(issues, validateLiteralEnvironment(environment, repositorystate.JobNameEnvironment, contract.JobName)...)
	uid, found := environment[repositorystate.JobUIDEnvironment]
	if !found {
		issues = append(issues, "runner environment is missing "+repositorystate.JobUIDEnvironment)
	} else if uid.Value != "" || !uid.FieldRef || uid.FieldPath != "metadata.labels['batch.kubernetes.io/controller-uid']" || uid.FromSecretKey || uid.OtherValueSource {
		issues = append(issues, repositorystate.JobUIDEnvironment+" must use the Job controller UID downward-API label")
	}
	password, found := environment["RESTIC_PASSWORD"]
	if !found {
		issues = append(issues, "runner environment is missing RESTIC_PASSWORD")
	} else if password.Value != "" || !password.FromSecretKey || password.OtherValueSource || password.FieldRef || password.SecretKeyRefName != stageContract.environment.credentialName || password.SecretKeyRefKey != stageContract.environment.credentialKey {
		issues = append(issues, fmt.Sprintf("RESTIC_PASSWORD must use SecretKeyRef %s/%s", stageContract.environment.credentialName, stageContract.environment.credentialKey))
	}
	expectedNames := map[string]bool{
		repositorystate.InputEnvironment: true, repositorystate.MountRootEnvironment: true,
		repositorystate.JobNameEnvironment: true, repositorystate.JobUIDEnvironment: true,
		"RESTIC_PASSWORD": true,
	}
	for name := range environment {
		if !expectedNames[name] {
			issues = append(issues, fmt.Sprintf("repository-state runner has unexpected environment variable %s", name))
		}
	}
	return issues
}

func validateLiteralEnvironment(environment map[string]kube.EnvironmentDescription, name, expected string) []string {
	variable, found := environment[name]
	if !found {
		return []string{fmt.Sprintf("runner environment is missing %s", name)}
	}
	if variable.FromSecretKey || variable.OtherValueSource || variable.FieldRef || variable.Value != expected {
		return []string{fmt.Sprintf("runner environment has %s=%q, expected literal %q", name, variable.Value, expected)}
	}
	return nil
}

func validatePVCMounts(runner *kube.RunnerDescription, expected []pvcContract, claims map[role]string) []string {
	issues := make([]string, 0)
	volumes := make(map[string]kube.PVCVolumeDescription, len(runner.PVCVolumes))
	for _, volume := range runner.PVCVolumes {
		if _, found := volumes[volume.Name]; found {
			issues = append(issues, fmt.Sprintf("runner declares duplicate PVC volume %q", volume.Name))
			continue
		}
		volumes[volume.Name] = volume
	}
	mounts := make(map[string]kube.VolumeMountDescription, len(runner.VolumeMounts))
	for _, mount := range runner.VolumeMounts {
		if _, found := mounts[mount.Name]; found {
			issues = append(issues, fmt.Sprintf("runner declares duplicate volume mount %q", mount.Name))
			continue
		}
		mounts[mount.Name] = mount
	}

	expectedNames := make(map[string]struct{}, len(expected))
	for _, want := range expected {
		claimName := claims[want.role]
		expectedNames[want.volumeName] = struct{}{}
		volume, found := volumes[want.volumeName]
		if !found {
			issues = append(issues, fmt.Sprintf("runner is missing PVC volume %q", want.volumeName))
		} else {
			if volume.ClaimName != claimName {
				issues = append(issues, fmt.Sprintf("runner PVC volume %q uses claim %q, expected %q", want.volumeName, volume.ClaimName, claimName))
			}
			if volume.ReadOnly != want.volumeReadOnly {
				issues = append(issues, fmt.Sprintf("runner PVC volume %q readOnly=%t, expected %t", want.volumeName, volume.ReadOnly, want.volumeReadOnly))
			}
		}
		mount, found := mounts[want.volumeName]
		if !found {
			issues = append(issues, fmt.Sprintf("runner is missing volume mount %q", want.volumeName))
		} else {
			if mount.MountPath != want.mountPath {
				issues = append(issues, fmt.Sprintf("runner volume mount %q uses path %q, expected %q", want.volumeName, mount.MountPath, want.mountPath))
			}
			if mount.ReadOnly != want.mountReadOnly {
				issues = append(issues, fmt.Sprintf("runner volume mount %q readOnly=%t, expected %t", want.volumeName, mount.ReadOnly, want.mountReadOnly))
			}
		}
	}
	for name := range volumes {
		if _, found := expectedNames[name]; !found {
			issues = append(issues, fmt.Sprintf("runner has unexpected PVC volume %q", name))
		}
	}
	for name := range mounts {
		if _, found := expectedNames[name]; !found {
			issues = append(issues, fmt.Sprintf("runner has unexpected volume mount %q", name))
		}
	}
	return issues
}
