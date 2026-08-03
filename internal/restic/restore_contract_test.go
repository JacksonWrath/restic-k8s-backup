package restic

import (
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/repositorystate"
)

func TestRestoreBuilderRequiresFullSnapshotIDAndV2Layout(t *testing.T) {
	t.Parallel()

	validID := strings.Repeat("a", repository.FullResticIDLength)
	tests := []struct {
		name     string
		snapshot string
		layout   repository.Layout
		want     string
	}{
		{name: "empty selector", layout: repository.LayoutV2, want: "full 64-character"},
		{name: "raw latest", snapshot: "latest", layout: repository.LayoutV2, want: "full 64-character"},
		{name: "hexadecimal prefix", snapshot: "abc123", layout: repository.LayoutV2, want: "full 64-character"},
		{name: "uppercase full ID", snapshot: strings.Repeat("A", repository.FullResticIDLength), layout: repository.LayoutV2, want: "full 64-character"},
		{name: "missing layout", snapshot: validID, want: "v2 repository layout"},
		{name: "unsupported layout", snapshot: validID, layout: repository.Layout("v1"), want: "v2 repository layout"},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			spec := restoreRunnerSpec()
			spec.RepositoryLayout = test.layout
			_, err := BuildRestoreJob(RestoreJob{RunnerJob: spec, ResticSnapshotID: test.snapshot})
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("BuildRestoreJob error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestRestoreBuilderPassesOnlyResolvedFullIDIntoV2Repository(t *testing.T) {
	t.Parallel()

	fullID := strings.Repeat("b", repository.FullResticIDLength)
	spec := restoreRunnerSpec()
	job, err := BuildRestoreJob(RestoreJob{RunnerJob: spec, ResticSnapshotID: fullID, CanonicalRequest: testCanonicalRestoreRequest(t, spec, fullID)})
	if err != nil {
		t.Fatalf("BuildRestoreJob: %v", err)
	}

	environment := make(map[string]string)
	for _, variable := range job.Spec.Template.Spec.Containers[0].Env {
		if variable.ValueFrom == nil {
			environment[variable.Name] = variable.Value
		}
	}
	if got := environment["RESTIC_SNAPSHOT_ID"]; got != fullID {
		t.Fatalf("RESTIC_SNAPSHOT_ID = %q, want exact full ID %q", got, fullID)
	}
	if got, want := environment["RESTIC_REPOSITORY"], "/mnt/restic-nfs/restic-k8s-backup/v2/homelab-primary/apps/data/repository"; got != want {
		t.Fatalf("RESTIC_REPOSITORY = %q, want v2 path %q", got, want)
	}
}

func TestRestoreScriptNeverResolvesLatestOrSnapshotPrefixes(t *testing.T) {
	t.Parallel()

	restore := Script(pipeline.StageRestore)
	if !strings.Contains(restore, `SNAPSHOT_ID="$RESTIC_SNAPSHOT_ID"`) {
		t.Fatal("restore script does not consume the builder-validated exact snapshot ID")
	}
	if !strings.Contains(restore, `restore "${SNAPSHOT_ID}:/data" --target /target`) {
		t.Fatal("restore script does not pass the exact snapshot ID directly to Restic")
	}
	for _, forbidden := range []string{"latest", " snapshots ", "--latest", `snapshots "$SNAPSHOT_ID"`, "grep -o", "cut -d"} {
		if strings.Contains(restore, forbidden) {
			t.Errorf("restore script contains selector-resolution fragment %q:\n%s", forbidden, restore)
		}
	}
}

func restoreRunnerSpec() RunnerJob {
	return RunnerJob{
		Name: "restore-job", Namespace: "apps", Image: "example.test/runner:v1.2.3", TargetPVC: "data",
		RepositoryScope: "homelab-primary", RepositoryLayout: repository.LayoutV2,
		Metadata: kube.Metadata{
			Labels: map[string]string{
				kube.LabelStage:      string(pipeline.StageRestore),
				kube.LabelPipelineID: repositoryJobPipelineID,
				kube.LabelOperation:  string(pipeline.OperationRestore),
			},
			Annotations: map[string]string{kube.AnnotationRepositoryScope: "homelab-primary"},
		},
	}
}

func testCanonicalRestoreRequest(t *testing.T, spec RunnerJob, snapshotID string) string {
	t.Helper()
	request := repositorystate.RestoreRequest{
		Version: repositorystate.RestoreRequestVersion, RequestID: spec.Metadata.Labels[kube.LabelPipelineID],
		Operation: pipeline.Operation(spec.Metadata.Labels[kube.LabelOperation]), SelectorKind: repositorystate.RestoreSelectorHEAD,
		RequestedSelector: "latest", RepositoryScope: spec.RepositoryScope, Namespace: spec.Namespace, PVC: spec.TargetPVC,
		RepositoryID: strings.Repeat("c", 64), HEADGeneration: 1, CommitID: repositoryJobPipelineID,
		CommitSHA256: strings.Repeat("d", 64), HEADSnapshotID: snapshotID, SnapshotID: snapshotID,
	}
	canonical, err := repositorystate.MarshalRestoreRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	return string(canonical)
}
