package restic

import (
	"strconv"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

func TestTypedRunnerBuildersApplyStageContract(t *testing.T) {
	t.Parallel()

	common := RunnerJob{
		Name: "runner", Namespace: "apps", Image: "restic:test", TargetPVC: "data",
	}
	tests := []struct {
		stage     pipeline.Stage
		container string
		mounts    map[string]struct {
			path, claim string
			readOnly    bool
		}
		build func(RunnerJob) (*batchv1.Job, error)
	}{
		{stage: pipeline.StageBackup, container: "restic", mounts: map[string]struct {
			path, claim string
			readOnly    bool
		}{"clone-data": {path: "/data", claim: "clone", readOnly: true}, NFSVolumeName: {path: NFSMountPath, claim: kube.NFSClaimName}}, build: func(job RunnerJob) (*batchv1.Job, error) {
			return BuildBackupJob(BackupJob{RunnerJob: job, ClonePVCName: "clone", ResticHost: "cluster", KeepDaily: 7, KeepWeekly: 4})
		}},
		{stage: pipeline.StageVerification, container: "verify-restore", mounts: map[string]struct {
			path, claim string
			readOnly    bool
		}{"clone-data": {path: "/snapshot", claim: "clone", readOnly: true}, "restore-data": {path: "/restore-target", claim: "verify"}, NFSVolumeName: {path: NFSMountPath, claim: kube.NFSClaimName}}, build: func(job RunnerJob) (*batchv1.Job, error) {
			return BuildVerificationJob(VerificationJob{RunnerJob: job, ClonePVCName: "clone", VerificationPVCName: "verify", ResticSnapshotID: "abc123"})
		}},
		{stage: pipeline.StageRestore, container: "restic", mounts: map[string]struct {
			path, claim string
			readOnly    bool
		}{"target-data": {path: "/target", claim: "data"}, NFSVolumeName: {path: NFSMountPath, claim: kube.NFSClaimName}}, build: func(job RunnerJob) (*batchv1.Job, error) {
			return BuildRestoreJob(RestoreJob{RunnerJob: job, ResticSnapshotID: "abc123"})
		}},
		{stage: pipeline.StageBootstrapProbe, container: "restic-probe", mounts: map[string]struct {
			path, claim string
			readOnly    bool
		}{"target-data": {path: "/data", claim: "data", readOnly: true}, NFSVolumeName: {path: NFSMountPath, claim: kube.NFSClaimName}}, build: func(job RunnerJob) (*batchv1.Job, error) {
			return BuildBootstrapProbeJob(BootstrapProbeJob{RunnerJob: job})
		}},
	}
	for _, test := range tests {
		test := test
		t.Run(string(test.stage), func(t *testing.T) {
			t.Parallel()
			runner := common
			runner.Metadata = kube.Metadata{Labels: map[string]string{kube.LabelStage: string(test.stage)}}
			job, err := test.build(runner)
			if err != nil {
				t.Fatalf("typed runner builder returned error: %v", err)
			}
			if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 {
				t.Fatalf("backoff limit = %#v, want 0", job.Spec.BackoffLimit)
			}
			if job.Spec.TTLSecondsAfterFinished != nil {
				t.Fatalf("TTL = %#v, want nil so evidence persists until finalization", job.Spec.TTLSecondsAfterFinished)
			}
			pod := job.Spec.Template.Spec
			if pod.RestartPolicy != corev1.RestartPolicyNever || len(pod.Containers) != 1 {
				t.Fatalf("unexpected common pod policy: %#v", pod)
			}
			if got := pod.Containers[0].Command; len(got) != 2 || got[0] != "/bin/sh" || got[1] != "-c" {
				t.Fatalf("command = %#v, want /bin/sh -c", got)
			}
			container := pod.Containers[0]
			if container.Name != test.container || len(container.Args) != 1 || container.Args[0] != Script(test.stage) {
				t.Fatalf("container contract = name %q args %#v, want %q and embedded %q script", container.Name, container.Args, test.container, test.stage)
			}
			if len(container.VolumeMounts) != len(test.mounts) || len(pod.Volumes) != len(test.mounts) {
				t.Fatalf("mount/volume counts = %d/%d, want %d", len(container.VolumeMounts), len(pod.Volumes), len(test.mounts))
			}
			for index, mount := range container.VolumeMounts {
				want, found := test.mounts[mount.Name]
				if !found {
					t.Fatalf("unexpected mount %q", mount.Name)
				}
				volume := pod.Volumes[index].PersistentVolumeClaim
				if mount.MountPath != want.path || mount.ReadOnly != want.readOnly || volume == nil || volume.ClaimName != want.claim || volume.ReadOnly != want.readOnly {
					t.Errorf("mount/volume %q = path %q mountRO=%t volume=%#v, want path %q claim %q readOnly=%t", mount.Name, mount.MountPath, mount.ReadOnly, volume, want.path, want.claim, want.readOnly)
				}
			}
		})
	}
}

func TestPrivateRendererRejectsUnsupportedStage(t *testing.T) {
	t.Parallel()

	_, err := renderRunnerJob(RunnerJob{
		Name: "runner", Namespace: "apps", Image: "restic:test", TargetPVC: "data",
		Metadata: kube.Metadata{Labels: map[string]string{kube.LabelStage: string(pipeline.StageClone)}},
	}, pipeline.StageClone, nil, nil, false)
	if err == nil || !strings.Contains(err.Error(), "unsupported runner stage") {
		t.Fatalf("BuildRunnerJob error = %v, want unsupported runner stage", err)
	}
}

func TestEmbeddedScriptsUseEnvironmentForDynamicValues(t *testing.T) {
	t.Parallel()

	backup := Script(pipeline.StageBackup)
	for _, variable := range []string{"$RESTIC_HOST", "$TARGET_NS", "$TARGET_PVC", "$KEEP_DAILY", "$KEEP_WEEKLY"} {
		if !strings.Contains(backup, variable) {
			t.Errorf("backup script does not reference %s", variable)
		}
	}
	if strings.Contains(backup, "RESTORE_ONLY") {
		t.Errorf("backup script still contains restore-only no-op behavior")
	}
	restore := Script(pipeline.StageRestore)
	if !strings.Contains(restore, `SNAPSHOT_ID="$RESTIC_SNAPSHOT_ID"`) {
		t.Errorf("restore script does not read the validated selector from RESTIC_SNAPSHOT_ID")
	}
	if strings.Contains(restore, `SNAPSHOT_ID="latest"`) {
		t.Errorf("restore script contains an interpolated selector")
	}
	verification := Script(pipeline.StageVerification)
	if strings.Contains(verification, "restore latest") || !strings.Contains(verification, `restore "$RESTIC_SNAPSHOT_ID"`) {
		t.Errorf("verification script does not restore the exact pipeline snapshot ID")
	}
	for stage, script := range map[pipeline.Stage]string{
		pipeline.StageBackup:         Script(pipeline.StageBackup),
		pipeline.StageVerification:   verification,
		pipeline.StageRestore:        restore,
		pipeline.StageBootstrapProbe: Script(pipeline.StageBootstrapProbe),
	} {
		if !strings.Contains(script, "/dev/termination-log") {
			t.Errorf("%s script does not write a structured termination result", stage)
		}
	}
}

func TestBootstrapProbeScriptIsNonMutatingAndStructured(t *testing.T) {
	t.Parallel()

	probe := Script(pipeline.StageBootstrapProbe)
	for _, forbidden := range []string{"restic backup", "restic init", "mkdir -p \"$RESTIC_REPOSITORY\""} {
		if strings.Contains(probe, forbidden) {
			t.Errorf("bootstrap probe contains repository mutation %q:\n%s", forbidden, probe)
		}
	}
	for _, status := range []BootstrapProbeStatus{
		BootstrapProbeRepositoryMissing,
		BootstrapProbeEligible,
		BootstrapProbeSafetyLockRejected,
		BootstrapProbeFailed,
	} {
		if !strings.Contains(probe, `"probeStatus":"`+string(status)+`"`) {
			t.Errorf("bootstrap probe script does not emit status %q", status)
		}
	}
	if !strings.Contains(probe, `[ ! -f "$RESTIC_REPOSITORY/config" ]`) {
		t.Errorf("bootstrap probe does not distinguish a missing repository before invoking Restic")
	}
}

func TestRestoreScriptRestoresDataSubtreeWithoutMutatingSnapshot(t *testing.T) {
	t.Parallel()

	restore := Script(pipeline.StageRestore)
	if !strings.Contains(restore, `restore "${SNAPSHOT_ID}:/data" --target /target`) {
		t.Errorf("restore script does not restore the backed-up /data subtree into the target root:\n%s", restore)
	}
	if strings.Contains(restore, " tag ") {
		t.Errorf("restore script mutates the snapshot after resolving its durable identity:\n%s", restore)
	}
	if strings.Contains(restore, "--delete") {
		t.Errorf("restore script unexpectedly enables destructive in-place deletion:\n%s", restore)
	}
}

func TestCommonEnvironmentUsesNamedProtocolExitCodes(t *testing.T) {
	t.Parallel()

	contract, _ := contractForStage(pipeline.StageBackup)
	environment := commonEnvironment(RunnerJob{}, contract.environment)
	foundPassword := false
	for _, env := range environment {
		if env.Name != "RESTIC_PASSWORD" {
			continue
		}
		foundPassword = true
		if env.Value != "" || env.ValueFrom == nil || env.ValueFrom.SecretKeyRef == nil {
			t.Fatalf("RESTIC_PASSWORD is not sourced from a Secret key: %#v", env)
		}
		if got := env.ValueFrom.SecretKeyRef.Name; got != kube.RunnerCredentialSecretName {
			t.Fatalf("RESTIC_PASSWORD Secret name = %q, want %q", got, kube.RunnerCredentialSecretName)
		}
		if got := env.ValueFrom.SecretKeyRef.Key; got != kube.RunnerCredentialSecretKey {
			t.Fatalf("RESTIC_PASSWORD Secret key = %q, want %q", got, kube.RunnerCredentialSecretKey)
		}
	}
	if !foundPassword {
		t.Fatal("RESTIC_PASSWORD environment variable is missing")
	}
	want := map[string]string{
		"RESTIC_EXIT_SUCCESS":                     strconv.Itoa(int(ExitCodeSuccess)),
		"RESTIC_EXIT_REPOSITORY_EXISTS_EMPTY":     strconv.Itoa(int(ExitCodeRepositoryExistsEmpty)),
		"RESTIC_EXIT_REPOSITORY_EXISTS_NOT_EMPTY": strconv.Itoa(int(ExitCodeRepositoryExistsNotEmpty)),
		"RESTIC_EXIT_FAILURE":                     strconv.Itoa(int(ExitCodeFailure)),
		"RESTIC_EXIT_VERIFICATION_MISMATCH":       strconv.Itoa(int(ExitCodeVerificationMismatch)),
	}
	for _, env := range environment {
		if value, found := want[env.Name]; found {
			if env.Value != value {
				t.Errorf("%s = %q, want %q", env.Name, env.Value, value)
			}
			delete(want, env.Name)
		}
	}
	if len(want) != 0 {
		t.Errorf("missing protocol environment variables: %v", want)
	}
}
