package restic

import (
	"strconv"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
)

func TestBuildRunnerJobAppliesCommonPolicy(t *testing.T) {
	t.Parallel()

	tests := []pipeline.Stage{
		pipeline.StageBackup,
		pipeline.StageVerification,
		pipeline.StageRestore,
		pipeline.StageBootstrapProbe,
	}
	for _, test := range tests {
		test := test
		t.Run(string(test), func(t *testing.T) {
			t.Parallel()
			job, err := BuildRunnerJob(RunnerSpec{
				Name: "runner", Namespace: "apps", Image: "restic:test", ContainerName: "restic",
				Stage: test, Metadata: kube.Metadata{Labels: map[string]string{kube.LabelStage: string(test)}},
				Script: Script(test),
			})
			if err != nil {
				t.Fatalf("BuildRunnerJob returned error: %v", err)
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
		})
	}
}

func TestBuildRunnerJobRejectsUnsupportedStage(t *testing.T) {
	t.Parallel()

	_, err := BuildRunnerJob(RunnerSpec{
		Name: "runner", Namespace: "apps", Image: "restic:test", ContainerName: "restic",
		Stage: pipeline.StageClone, Metadata: kube.Metadata{Labels: map[string]string{kube.LabelStage: string(pipeline.StageClone)}},
		Script: "true",
	})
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

	environment := CommonEnvironment(EnvironmentSpec{})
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
