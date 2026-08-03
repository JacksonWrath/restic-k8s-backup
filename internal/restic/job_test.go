package restic

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

const repositoryJobPipelineID = "20260802t120000.000000000z-0123456789abcdef"
const testPipelineIDThree = "20260802t130000.000000000z-fedcba9876543210"

func TestTypedRunnerBuildersApplyStageContract(t *testing.T) {
	t.Parallel()

	common := RunnerJob{
		Name: "runner", Namespace: "apps", Image: "restic:test", TargetPVC: "data",
	}
	fullSnapshotID := strings.Repeat("a", 64)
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
			job.RepositoryScope, job.RepositoryLayout = "homelab-primary", repository.LayoutV2
			return BuildBackupJob(BackupJob{RunnerJob: job, ClonePVCName: "clone", ResticHost: "cluster"})
		}},
		{stage: pipeline.StageVerification, container: "verify-restore", mounts: map[string]struct {
			path, claim string
			readOnly    bool
		}{"clone-data": {path: "/snapshot", claim: "clone", readOnly: true}, "restore-data": {path: "/restore-target", claim: "verify"}, NFSVolumeName: {path: NFSMountPath, claim: kube.NFSClaimName}}, build: func(job RunnerJob) (*batchv1.Job, error) {
			job.RepositoryScope, job.RepositoryLayout = "homelab-primary", repository.LayoutV2
			return BuildVerificationJob(VerificationJob{RunnerJob: job, ClonePVCName: "clone", VerificationPVCName: "verify", ResticSnapshotID: fullSnapshotID})
		}},
		{stage: pipeline.StageRestore, container: "restic", mounts: map[string]struct {
			path, claim string
			readOnly    bool
		}{"target-data": {path: "/target", claim: "data"}, NFSVolumeName: {path: NFSMountPath, claim: kube.NFSClaimName}}, build: func(job RunnerJob) (*batchv1.Job, error) {
			job.RepositoryScope, job.RepositoryLayout = "homelab-primary", repository.LayoutV2
			job.Metadata.Annotations = map[string]string{kube.AnnotationRepositoryScope: "homelab-primary"}
			job.Metadata.Labels[kube.LabelOperation] = string(pipeline.OperationRestore)
			return BuildRestoreJob(RestoreJob{RunnerJob: job, ResticSnapshotID: fullSnapshotID, CanonicalRequest: testCanonicalRestoreRequest(t, job, fullSnapshotID)})
		}},
		{stage: pipeline.StageBootstrapProbe, container: "restic-probe", mounts: map[string]struct {
			path, claim string
			readOnly    bool
		}{"target-data": {path: "/data", claim: "data", readOnly: true}, NFSVolumeName: {path: NFSMountPath, claim: kube.NFSClaimName}}, build: func(job RunnerJob) (*batchv1.Job, error) {
			job.RepositoryScope, job.RepositoryLayout = "homelab-primary", repository.LayoutV2
			job.Metadata.Annotations = map[string]string{kube.AnnotationRepositoryScope: "homelab-primary"}
			return BuildBootstrapProbeJob(BootstrapProbeJob{RunnerJob: job})
		}},
	}
	for _, test := range tests {
		test := test
		t.Run(string(test.stage), func(t *testing.T) {
			t.Parallel()
			runner := common
			runner.Metadata = kube.Metadata{Labels: map[string]string{kube.LabelStage: string(test.stage), kube.LabelPipelineID: repositoryJobPipelineID}}
			if test.stage == pipeline.StageBackup || test.stage == pipeline.StageVerification {
				runner.Metadata.Annotations = map[string]string{kube.AnnotationRepositoryScope: "homelab-primary"}
			}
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

func TestRepositoryStateBuildersApplyCanonicalImmutableContract(t *testing.T) {
	t.Parallel()

	for _, request := range repositoryStateRequests(t) {
		request := request
		stage := request.Operation.Stage()
		t.Run(string(stage), func(t *testing.T) {
			t.Parallel()
			workflowOperation := pipeline.OperationBackup
			if request.Restore != nil {
				workflowOperation = request.Restore.Operation
			}
			metadata := kube.MetadataBuilder{Now: func() time.Time { return time.Unix(0, 0) }}.Build(
				pipeline.Identity{SourcePVC: request.PVC, PipelineID: request.PipelineID, Operation: workflowOperation}, stage, kube.Relationships{},
			)
			job, err := BuildRepositoryStateJob(RepositoryStateJob{RunnerJob: RunnerJob{
				Name: "repository-state-job", Namespace: request.Namespace, Image: "example.test/runner:v1.2.3",
				Metadata: metadata, TargetPVC: request.PVC,
			}, Request: request})
			if err != nil {
				t.Fatalf("BuildRepositoryStateJob(): %v", err)
			}
			container := job.Spec.Template.Spec.Containers[0]
			if container.Name != "repository-state" || len(container.Command) != 1 || container.Command[0] != "/usr/local/bin/backup-orchestrator" || len(container.Args) != 1 || container.Args[0] != "repository-state" {
				t.Fatalf("repository-state command contract = name %q command %#v args %#v", container.Name, container.Command, container.Args)
			}
			if len(container.VolumeMounts) != 1 || len(job.Spec.Template.Spec.Volumes) != 1 {
				t.Fatalf("repository-state mount counts = %d/%d, want 1/1", len(container.VolumeMounts), len(job.Spec.Template.Spec.Volumes))
			}
			wantReadOnly := stage == pipeline.StageRepositoryInspect || stage == pipeline.StageRepositoryRestoreResolve || stage == pipeline.StageRepositoryRestoreValidate
			mount := container.VolumeMounts[0]
			volume := job.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim
			if mount.Name != NFSVolumeName || mount.MountPath != NFSMountPath || mount.ReadOnly != wantReadOnly || volume == nil || volume.ClaimName != kube.NFSClaimName || volume.ReadOnly != wantReadOnly {
				t.Fatalf("repository-state NFS contract = mount %#v volume %#v, want readOnly=%t", mount, volume, wantReadOnly)
			}
			input := job.Annotations[kube.AnnotationRepositoryStateInput]
			if input == "" || input != job.Spec.Template.Annotations[kube.AnnotationRepositoryStateInput] {
				t.Fatal("canonical repository-state input is not carried identically by Job and Pod template")
			}
			if _, err := repositorystate.ParseRequest([]byte(input)); err != nil {
				t.Fatalf("rendered repository-state input is not canonical: %v", err)
			}
			runner := describeRunnerForContract(job)
			issues := ValidateDiscoveredRunner(runner, DiscoveredRunnerContract{
				Stage: stage, Namespace: request.Namespace, SourcePVCName: request.PVC,
				Image: job.Annotations[kube.AnnotationRepositoryStateImage], RepositoryRequest: input,
				JobName: job.Name, PipelineID: request.PipelineID,
			})
			if len(issues) != 0 {
				t.Fatalf("rendered repository-state Job failed discovery contract: %v", issues)
			}
			runner.Image = "example.test/runner:latest"
			issues = ValidateDiscoveredRunner(runner, DiscoveredRunnerContract{
				Stage: stage, Namespace: request.Namespace, SourcePVCName: request.PVC,
				Image: runner.Image, RepositoryRequest: input, JobName: job.Name, PipelineID: request.PipelineID,
			})
			if !containsIssue(issues, "image is not immutable") {
				t.Fatalf("discovery accepted floating repository-state image: %v", issues)
			}
		})
	}
}

func TestRepositoryStateBuilderRejectsUnsupportedImagePins(t *testing.T) {
	request := repositoryStateRequests(t)[0]
	metadata := kube.MetadataBuilder{}.Build(
		pipeline.Identity{SourcePVC: request.PVC, PipelineID: request.PipelineID, Operation: pipeline.OperationBackup},
		request.Operation.Stage(), kube.Relationships{},
	)
	for _, test := range []struct {
		name, image, want string
	}{
		{name: "floating", image: "example.test/runner:latest", want: "immutable semantic version"},
		{name: "reserved local", image: "example.test/runner:local", want: "reserved for the minikube"},
		{name: "malformed whitespace", image: "example.test/bad image:v1.2.3", want: "malformed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := BuildRepositoryStateJob(RepositoryStateJob{RunnerJob: RunnerJob{
				Name: "repository-state-job", Namespace: request.Namespace, Image: test.image,
				Metadata: metadata, TargetPVC: request.PVC,
			}, Request: request})
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("BuildRepositoryStateJob() error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestRetentionDiscoveryRejectsChangedCanonicalAuthorization(t *testing.T) {
	request := repositoryStateRequests(t)[3]
	metadata := kube.MetadataBuilder{}.Build(
		pipeline.Identity{SourcePVC: request.PVC, PipelineID: request.PipelineID, Operation: pipeline.OperationBackup},
		pipeline.StageRetention, kube.Relationships{},
	)
	job, err := BuildRepositoryStateJob(RepositoryStateJob{RunnerJob: RunnerJob{
		Name: "repository-state-job", Namespace: request.Namespace, Image: "example.test/runner:v1.2.3",
		Metadata: metadata, TargetPVC: request.PVC,
	}, Request: request})
	if err != nil {
		t.Fatal(err)
	}
	wantInput := job.Annotations[kube.AnnotationRepositoryStateInput]
	mutations := map[string]func(*repositorystate.RetentionInput){
		"policy":        func(input *repositorystate.RetentionInput) { input.Policy.KeepDaily++ },
		"HEAD proof":    func(input *repositorystate.RetentionInput) { input.HEADGeneration++ },
		"repository ID": func(input *repositorystate.RetentionInput) { input.RepositoryID = strings.Repeat("d", 64) },
		"snapshot ID":   func(input *repositorystate.RetentionInput) { input.SnapshotID = strings.Repeat("e", 64) },
		"maintenance ID": func(input *repositorystate.RetentionInput) {
			input.MaintenanceID = repository.MaintenanceID(testPipelineIDThree)
		},
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			changed := request
			input := *request.Retention
			changed.Retention = &input
			mutate(changed.Retention)
			if name == "maintenance ID" {
				changed.PipelineID = string(changed.Retention.MaintenanceID)
			}
			changedBytes, err := repositorystate.MarshalRequest(changed)
			if err != nil {
				t.Fatal(err)
			}
			mutatedJob := job.DeepCopy()
			for index := range mutatedJob.Spec.Template.Spec.Containers[0].Env {
				if mutatedJob.Spec.Template.Spec.Containers[0].Env[index].Name == repositorystate.InputEnvironment {
					mutatedJob.Spec.Template.Spec.Containers[0].Env[index].Value = string(changedBytes)
				}
			}
			issues := ValidateDiscoveredRunner(describeRunnerForContract(mutatedJob), DiscoveredRunnerContract{
				Stage: pipeline.StageRetention, Namespace: request.Namespace, SourcePVCName: request.PVC,
				Image: job.Annotations[kube.AnnotationRepositoryStateImage], RepositoryRequest: wantInput,
				JobName: job.Name, PipelineID: request.PipelineID,
			})
			if !containsIssue(issues, repositorystate.InputEnvironment) {
				t.Fatalf("discovery accepted changed %s: %v", name, issues)
			}
		})
	}
}

func repositoryStateRequests(t *testing.T) []repositorystate.Request {
	t.Helper()
	createdAt := repository.Timestamp("2026-08-02T12:00:00Z")
	completedAt := repository.Timestamp("2026-08-02T12:05:00Z")
	acceptedAt := repository.Timestamp("2026-08-02T12:06:00Z")
	snapshotID := strings.Repeat("b", 64)
	commit := repository.Commit{
		Version: repository.RecordVersion, RepositoryScope: "homelab-primary", Namespace: "apps", PVC: "data",
		CommitID: repositoryJobPipelineID, BackupPipelineID: stringPointer(repositoryJobPipelineID),
		AcceptanceMode: repository.AcceptancePipelinePolicy, SnapshotIdentityVersion: repository.SnapshotIdentityTypedV1,
		SnapshotID: snapshotID, BackupCompletedAt: completedAt, AcceptedAt: acceptedAt,
		Verification: repository.CommitVerification{Status: repository.VerificationNotRequired},
	}
	base := repositorystate.Request{
		Version: repositorystate.RequestVersion, RepositoryScope: "homelab-primary", Namespace: "apps", PVC: "data",
		Layout: repository.LayoutV2, PipelineID: repositoryJobPipelineID,
	}
	inspect := base
	inspect.Operation = repositorystate.OperationInspect
	initialize := base
	initialize.Operation, initialize.CreatedAt = repositorystate.OperationInitialize, &createdAt
	commitRequest := base
	commitRequest.Operation, commitRequest.Commit, commitRequest.ExpectedHEAD = repositorystate.OperationCommit, &commit, &repositorystate.ExpectedHEAD{Generation: 0}
	retention := base
	retention.Operation = repositorystate.OperationRetention
	retention.Retention = &repositorystate.RetentionInput{
		MaintenanceID: repository.MaintenanceID(repositoryJobPipelineID), Attempt: 1, StartedAt: acceptedAt,
		RepositoryID: strings.Repeat("a", 64), HEADGeneration: 1, CommitID: repositoryJobPipelineID,
		CommitSHA256: strings.Repeat("c", 64), SnapshotID: snapshotID,
		Policy: repository.RetentionPolicy{KeepDaily: 7, KeepWeekly: 4},
	}
	restoreResolve := base
	restoreResolve.Operation = repositorystate.OperationRestoreResolve
	restoreResolve.Restore = &repositorystate.RestoreInput{
		Operation: pipeline.OperationRestore, SelectorKind: repositorystate.RestoreSelectorHEAD, RequestedSelector: "latest",
	}
	durable := repositorystate.RestoreRequest{
		Version: repositorystate.RestoreRequestVersion, RequestID: base.PipelineID, Operation: pipeline.OperationRestore,
		SelectorKind: repositorystate.RestoreSelectorHEAD, RequestedSelector: "latest",
		RepositoryScope: base.RepositoryScope, Namespace: base.Namespace, PVC: base.PVC,
		RepositoryID: strings.Repeat("a", 64), HEADGeneration: 1, CommitID: base.PipelineID,
		CommitSHA256: strings.Repeat("c", 64), HEADSnapshotID: snapshotID, SnapshotID: snapshotID,
	}
	canonical, err := repositorystate.MarshalRestoreRequest(durable)
	if err != nil {
		t.Fatal(err)
	}
	canonicalString := string(canonical)
	restoreValidate := base
	restoreValidate.Operation = repositorystate.OperationRestoreValidate
	restoreValidate.Restore = &repositorystate.RestoreInput{
		Operation: pipeline.OperationRestore, SelectorKind: repositorystate.RestoreSelectorHEAD,
		RequestedSelector: "latest", CanonicalRequest: &canonicalString,
	}
	return []repositorystate.Request{inspect, initialize, commitRequest, retention, restoreResolve, restoreValidate}
}

func describeRunnerForContract(job *batchv1.Job) *kube.RunnerDescription {
	container := job.Spec.Template.Spec.Containers[0]
	description := &kube.RunnerDescription{
		BackoffLimit: job.Spec.BackoffLimit, RestartPolicy: job.Spec.Template.Spec.RestartPolicy,
		ContainerCount: 1, Name: container.Name, Image: container.Image,
		Command: append([]string(nil), container.Command...), Args: append([]string(nil), container.Args...),
	}
	for _, variable := range container.Env {
		environment := kube.EnvironmentDescription{Name: variable.Name, Value: variable.Value}
		if variable.ValueFrom != nil && variable.ValueFrom.SecretKeyRef != nil {
			environment.FromSecretKey = true
			environment.SecretKeyRefName = variable.ValueFrom.SecretKeyRef.Name
			environment.SecretKeyRefKey = variable.ValueFrom.SecretKeyRef.Key
		}
		if variable.ValueFrom != nil && variable.ValueFrom.FieldRef != nil {
			environment.FieldRef = true
			environment.FieldPath = variable.ValueFrom.FieldRef.FieldPath
		}
		description.Environment = append(description.Environment, environment)
	}
	for _, mount := range container.VolumeMounts {
		description.VolumeMounts = append(description.VolumeMounts, kube.VolumeMountDescription{Name: mount.Name, MountPath: mount.MountPath, ReadOnly: mount.ReadOnly})
	}
	for _, volume := range job.Spec.Template.Spec.Volumes {
		if volume.PersistentVolumeClaim != nil {
			description.PVCVolumes = append(description.PVCVolumes, kube.PVCVolumeDescription{
				Name: volume.Name, ClaimName: volume.PersistentVolumeClaim.ClaimName, ReadOnly: volume.PersistentVolumeClaim.ReadOnly,
			})
		}
	}
	return description
}

func stringPointer(value string) *string { return &value }

func containsIssue(issues []string, fragment string) bool {
	for _, issue := range issues {
		if strings.Contains(issue, fragment) {
			return true
		}
	}
	return false
}

func TestEmbeddedScriptsUseEnvironmentForDynamicValues(t *testing.T) {
	t.Parallel()

	backup := Script(pipeline.StageBackup)
	for _, variable := range []string{"$RESTIC_HOST", "$TARGET_NS", "$TARGET_PVC", "$RESTIC_TAG_IDENTITY", "$RESTIC_TAG_SCOPE", "$RESTIC_TAG_NAMESPACE", "$RESTIC_TAG_PVC", "$RESTIC_TAG_PIPELINE"} {
		if !strings.Contains(backup, variable) {
			t.Errorf("backup script does not reference %s", variable)
		}
	}
	for _, forbidden := range []string{"restic forget", "restic prune", "restic init"} {
		if strings.Contains(backup, forbidden) {
			t.Errorf("candidate backup script contains pre-acceptance mutation %q", forbidden)
		}
	}
	for _, removedCompatibilityTag := range []string{`--tag "$TARGET_NS"`, `--tag "$TARGET_PVC"`} {
		if strings.Contains(backup, removedCompatibilityTag) {
			t.Errorf("candidate backup script still writes raw compatibility tag %q", removedCompatibilityTag)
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
