package restic

import (
	"fmt"
	"slices"
	"strings"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
)

// DiscoveredRunnerContract identifies the immutable workflow relationships a
// previously created runner must prove before the orchestrator reattaches to
// it. It deliberately excludes mutable defaults such as image and retention.
type DiscoveredRunnerContract struct {
	Stage               pipeline.Stage
	Namespace           string
	SourcePVCName       string
	ClonePVCName        string
	VerificationPVCName string
	ResticSnapshotID    string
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
	if len(runner.Args) != 1 || runner.Args[0] != stageContract.script {
		issues = append(issues, fmt.Sprintf("runner script does not match the known %q stage contract", contract.Stage))
	}

	environment := make(map[string]kube.EnvironmentDescription, len(runner.Environment))
	for _, variable := range runner.Environment {
		if _, found := environment[variable.Name]; found {
			issues = append(issues, fmt.Sprintf("runner environment contains duplicate %s entries", variable.Name))
			continue
		}
		environment[variable.Name] = variable
	}
	issues = append(issues, validateLiteralEnvironment(environment, "TARGET_NS", contract.Namespace)...)
	issues = append(issues, validateLiteralEnvironment(environment, "TARGET_PVC", contract.SourcePVCName)...)
	issues = append(issues, validateLiteralEnvironment(environment, "RESTIC_REPOSITORY", stageContract.environment.repositoryMountPath+"/"+contract.Namespace+"-"+contract.SourcePVCName)...)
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

func validateLiteralEnvironment(environment map[string]kube.EnvironmentDescription, name, expected string) []string {
	variable, found := environment[name]
	if !found {
		return []string{fmt.Sprintf("runner environment is missing %s", name)}
	}
	if variable.FromSecretKey || variable.OtherValueSource || variable.Value != expected {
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
