package restic

import (
	"fmt"
	"slices"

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

type expectedPVCMount struct {
	volumeName     string
	claimName      string
	mountPath      string
	volumeReadOnly bool
	mountReadOnly  bool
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
	if len(runner.Containers) != 1 {
		return append(issues, fmt.Sprintf("runner has %d containers, expected exactly one", len(runner.Containers)))
	}

	container := runner.Containers[0]
	if container.HasEnvironmentSources {
		issues = append(issues, "runner has unexpected envFrom sources")
	}
	expectedName, expectedMounts, selectorRequired := discoveredStageContract(contract)
	if expectedName == "" {
		return append(issues, fmt.Sprintf("runner has unsupported stage %q", contract.Stage))
	}
	if container.Name != expectedName {
		issues = append(issues, fmt.Sprintf("runner container is %q, expected %q", container.Name, expectedName))
	}
	if !slices.Equal(container.Command, []string{"/bin/sh", "-c"}) {
		issues = append(issues, fmt.Sprintf("runner command is %q, expected /bin/sh -c", container.Command))
	}
	if len(container.Args) != 1 || container.Args[0] != Script(contract.Stage) {
		issues = append(issues, fmt.Sprintf("runner script does not match the known %q stage contract", contract.Stage))
	}

	environment := make(map[string]kube.EnvironmentDescription, len(container.Environment))
	for _, variable := range container.Environment {
		if _, found := environment[variable.Name]; found {
			issues = append(issues, fmt.Sprintf("runner environment contains duplicate %s entries", variable.Name))
			continue
		}
		environment[variable.Name] = variable
	}
	issues = append(issues, validateLiteralEnvironment(environment, "TARGET_NS", contract.Namespace)...)
	issues = append(issues, validateLiteralEnvironment(environment, "TARGET_PVC", contract.SourcePVCName)...)
	issues = append(issues, validateLiteralEnvironment(environment, "RESTIC_REPOSITORY", NFSMountPath+"/"+contract.Namespace+"-"+contract.SourcePVCName)...)
	password, found := environment["RESTIC_PASSWORD"]
	if !found {
		issues = append(issues, "runner environment is missing RESTIC_PASSWORD")
	} else if password.Value != "" || !password.FromSecretKey || password.OtherValueSource || password.SecretKeyRefName != kube.RunnerCredentialSecretName || password.SecretKeyRefKey != kube.RunnerCredentialSecretKey {
		issues = append(issues, fmt.Sprintf("RESTIC_PASSWORD must use SecretKeyRef %s/%s", kube.RunnerCredentialSecretName, kube.RunnerCredentialSecretKey))
	}
	if selectorRequired {
		issues = append(issues, validateLiteralEnvironment(environment, "RESTIC_SNAPSHOT_ID", contract.ResticSnapshotID)...)
	} else if _, found := environment["RESTIC_SNAPSHOT_ID"]; found {
		issues = append(issues, fmt.Sprintf("%q runner unexpectedly receives RESTIC_SNAPSHOT_ID", contract.Stage))
	}

	issues = append(issues, validatePVCMounts(container, expectedMounts)...)
	return issues
}

func discoveredStageContract(contract DiscoveredRunnerContract) (string, []expectedPVCMount, bool) {
	nfs := expectedPVCMount{
		volumeName: NFSVolumeName, claimName: kube.NFSClaimName, mountPath: NFSMountPath,
	}
	switch contract.Stage {
	case pipeline.StageBackup:
		return "restic", []expectedPVCMount{
			{volumeName: "clone-data", claimName: contract.ClonePVCName, mountPath: "/data", volumeReadOnly: true, mountReadOnly: true},
			nfs,
		}, false
	case pipeline.StageVerification:
		return "verify-restore", []expectedPVCMount{
			{volumeName: "clone-data", claimName: contract.ClonePVCName, mountPath: "/snapshot", volumeReadOnly: true, mountReadOnly: true},
			{volumeName: "restore-data", claimName: contract.VerificationPVCName, mountPath: "/restore-target"},
			nfs,
		}, true
	case pipeline.StageRestore:
		return "restic", []expectedPVCMount{
			{volumeName: "target-data", claimName: contract.SourcePVCName, mountPath: "/target"},
			nfs,
		}, true
	case pipeline.StageBootstrapProbe:
		return "restic-probe", []expectedPVCMount{
			{volumeName: "target-data", claimName: contract.SourcePVCName, mountPath: "/data", volumeReadOnly: true, mountReadOnly: true},
			nfs,
		}, false
	default:
		return "", nil, false
	}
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

func validatePVCMounts(container kube.RunnerContainerDescription, expected []expectedPVCMount) []string {
	issues := make([]string, 0)
	volumes := make(map[string]kube.PVCVolumeDescription, len(container.PVCVolumes))
	for _, volume := range container.PVCVolumes {
		if _, found := volumes[volume.Name]; found {
			issues = append(issues, fmt.Sprintf("runner declares duplicate PVC volume %q", volume.Name))
			continue
		}
		volumes[volume.Name] = volume
	}
	mounts := make(map[string]kube.VolumeMountDescription, len(container.VolumeMounts))
	for _, mount := range container.VolumeMounts {
		if _, found := mounts[mount.Name]; found {
			issues = append(issues, fmt.Sprintf("runner declares duplicate volume mount %q", mount.Name))
			continue
		}
		mounts[mount.Name] = mount
	}

	expectedNames := make(map[string]struct{}, len(expected))
	for _, want := range expected {
		expectedNames[want.volumeName] = struct{}{}
		volume, found := volumes[want.volumeName]
		if !found {
			issues = append(issues, fmt.Sprintf("runner is missing PVC volume %q", want.volumeName))
		} else {
			if volume.ClaimName != want.claimName {
				issues = append(issues, fmt.Sprintf("runner PVC volume %q uses claim %q, expected %q", want.volumeName, volume.ClaimName, want.claimName))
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
