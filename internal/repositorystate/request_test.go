package repositorystate

import (
	"bytes"
	"strings"
	"testing"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

func TestParseRequestRequiresCanonicalStrictJSON(t *testing.T) {
	canonical, err := MarshalRequest(initializeRequest(testPipelineOne))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseRequest(canonical); err != nil {
		t.Fatalf("ParseRequest(canonical): %v", err)
	}
	for name, malformed := range map[string][]byte{
		"whitespace": append([]byte(" "), canonical...),
		"unknown":    append(canonical[:len(canonical)-1], []byte(",\"path\":\"/tmp/other\"}")...),
		"trailing":   append(append([]byte(nil), canonical...), []byte("{}")...),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseRequest(malformed); err == nil {
				t.Fatalf("ParseRequest(%s) accepted malformed input", malformed)
			}
		})
	}
}

func TestDurableRestoreRequestCanonicalContract(t *testing.T) {
	request := testDurableRestoreRequest()
	canonical, err := MarshalRestoreRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"version":1,"requestId":"` + testPipelineTwo + `","operation":"restore","selectorKind":"head","requestedSelector":"latest","repositoryScope":"homelab-primary","namespace":"apps","pvc":"postgres-data","repositoryId":"` + testRepositoryID + `","headGeneration":7,"commitId":"` + testPipelineOne + `","commitSha256":"` + strings.Repeat("d", 64) + `","headSnapshotId":"` + testSnapshotOne + `","snapshotId":"` + testSnapshotOne + `"}`
	if string(canonical) != want {
		t.Fatalf("canonical restore request = %s, want %s", canonical, want)
	}
	parsed, err := ParseRestoreRequest(canonical)
	if err != nil {
		t.Fatal(err)
	}
	if parsed != request {
		t.Fatalf("parsed restore request = %#v, want %#v", parsed, request)
	}

	for name, malformed := range map[string][]byte{
		"whitespace": append([]byte(" "), canonical...),
		"unknown":    append(canonical[:len(canonical)-1], []byte(`,"path":"/tmp/other"}`)...),
		"duplicate":  bytes.Replace(canonical, []byte(`"version":1`), []byte(`"version":1,"version":1`), 1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseRestoreRequest(malformed); err == nil {
				t.Fatalf("ParseRestoreRequest accepted malformed bytes %s", malformed)
			}
		})
	}
}

func TestRestoreRepositoryStateRequestBindsCanonicalDurableRequest(t *testing.T) {
	resolve := restoreResolveRequest(RestoreSelectorExplicitSnapshot, "bbbb")
	if _, err := MarshalRequest(resolve); err != nil {
		t.Fatalf("marshal resolve request: %v", err)
	}

	durable := testDurableRestoreRequest()
	canonical, err := MarshalRestoreRequest(durable)
	if err != nil {
		t.Fatal(err)
	}
	canonicalString := string(canonical)
	validate := Request{
		Version: RequestVersion, Operation: OperationRestoreValidate, RepositoryScope: testSource().Scope,
		Namespace: testSource().Namespace, PVC: testSource().PVC, Layout: repository.LayoutV2,
		PipelineID: durable.RequestID,
		Restore:    &RestoreInput{Operation: durable.Operation, SelectorKind: durable.SelectorKind, RequestedSelector: durable.RequestedSelector, CanonicalRequest: &canonicalString},
	}
	if _, err := MarshalRequest(validate); err != nil {
		t.Fatalf("marshal validate request: %v", err)
	}

	changed := validate
	changed.Restore = &RestoreInput{Operation: durable.Operation, SelectorKind: RestoreSelectorExplicitSnapshot, RequestedSelector: "bbbb", CanonicalRequest: &canonicalString}
	if _, err := MarshalRequest(changed); err == nil {
		t.Fatal("validate request accepted selector that disagrees with canonical durable request")
	}
	noncanonical := " " + canonicalString
	changed.Restore = &RestoreInput{Operation: durable.Operation, SelectorKind: durable.SelectorKind, RequestedSelector: durable.RequestedSelector, CanonicalRequest: &noncanonical}
	if _, err := MarshalRequest(changed); err == nil {
		t.Fatal("validate request accepted noncanonical durable request bytes")
	}

	bootstrapExplicit := restoreResolveRequest(RestoreSelectorExplicitSnapshot, "bbbb")
	bootstrapExplicit.Restore.Operation = pipeline.OperationBootstrapRestore
	if _, err := MarshalRequest(bootstrapExplicit); err == nil {
		t.Fatal("resolve request accepted an explicit selector for bootstrap restore")
	}
	crossOperation := validate
	crossOperation.Restore = &RestoreInput{Operation: pipeline.OperationBootstrapRestore, SelectorKind: durable.SelectorKind, RequestedSelector: durable.RequestedSelector, CanonicalRequest: &canonicalString}
	if _, err := MarshalRequest(crossOperation); err == nil {
		t.Fatal("validate request accepted a cross-operation durable request")
	}
}

func testDurableRestoreRequest() RestoreRequest {
	return RestoreRequest{
		Version: RestoreRequestVersion, RequestID: testPipelineTwo, Operation: pipeline.OperationRestore,
		SelectorKind: RestoreSelectorHEAD, RequestedSelector: "latest", RepositoryScope: testSource().Scope,
		Namespace: testSource().Namespace, PVC: testSource().PVC, RepositoryID: testRepositoryID,
		HEADGeneration: 7, CommitID: testPipelineOne, CommitSHA256: strings.Repeat("d", 64),
		HEADSnapshotID: testSnapshotOne, SnapshotID: testSnapshotOne,
	}
}

func restoreResolveRequest(kind RestoreSelectorKind, selector string) Request {
	return Request{
		Version: RequestVersion, Operation: OperationRestoreResolve, RepositoryScope: testSource().Scope,
		Namespace: testSource().Namespace, PVC: testSource().PVC, Layout: repository.LayoutV2,
		PipelineID: testPipelineTwo, Restore: &RestoreInput{Operation: pipeline.OperationRestore, SelectorKind: kind, RequestedSelector: selector},
	}
}

func TestRetentionRequestCarriesExactAttemptAuthorization(t *testing.T) {
	_, _, head := initializedCommittedFixture(t)
	request := retentionRequest(head, testPipelineTwo, 1, nil)
	canonical, err := MarshalRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseRequest(canonical)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Retention.MaintenanceID != request.Retention.MaintenanceID || parsed.Retention.CommitSHA256 != head.CommitSHA256 || parsed.Retention.Policy != request.Retention.Policy {
		t.Fatalf("retention request lost exact authorization: %#v", parsed.Retention)
	}

	for name, mutate := range map[string]func(*Request){
		"maintenance differs from job identity": func(changed *Request) { changed.Retention.MaintenanceID = testPipelineOne },
		"missing repository proof":              func(changed *Request) { changed.Retention.RepositoryID = "" },
		"malformed HEAD proof":                  func(changed *Request) { changed.Retention.CommitSHA256 = "bad" },
		"zero policy":                           func(changed *Request) { changed.Retention.Policy = repository.RetentionPolicy{} },
		"attempt 2 without prior result":        func(changed *Request) { changed.Retention.Attempt = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			changed := request
			retention := *request.Retention
			changed.Retention = &retention
			mutate(&changed)
			if _, err := MarshalRequest(changed); err == nil {
				t.Fatal("invalid retention request was accepted")
			}
		})
	}

	obsolete := bytes.Replace(canonical, []byte(`"maintenanceId":"`+testPipelineTwo+`",`), nil, 1)
	if _, err := ParseRequest(obsolete); err == nil {
		t.Fatal("obsolete planning-only retention request was accepted")
	}
}

func TestRunFromEnvironmentRejectsArbitraryMountRoot(t *testing.T) {
	canonical, err := MarshalRequest(initializeRequest(testPipelineOne))
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]string{
		InputEnvironment: string(canonical), MountRootEnvironment: "/tmp/operator-selected",
		JobNameEnvironment: "repository-state-job", JobUIDEnvironment: testJobUID,
	}
	resultPath := t.TempDir() + "/result"
	if code := RunFromEnvironment(t.Context(), func(name string) (string, bool) { value, found := values[name]; return value, found }, resultPath); code == 0 {
		t.Fatal("RunFromEnvironment accepted an arbitrary repository mount root")
	}
}

func TestRunFromEnvironmentDoesNotTrimMalformedCanonicalInput(t *testing.T) {
	canonical, err := MarshalRequest(initializeRequest(testPipelineOne))
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]string{
		InputEnvironment: " " + string(canonical), MountRootEnvironment: DefaultMountRoot,
		JobNameEnvironment: "repository-state-job", JobUIDEnvironment: testJobUID,
	}
	resultPath := t.TempDir() + "/result"
	if code := RunFromEnvironment(t.Context(), func(name string) (string, bool) { value, found := values[name]; return value, found }, resultPath); code == 0 {
		t.Fatal("RunFromEnvironment accepted noncanonical input after trimming")
	}
}
