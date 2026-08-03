package repositorystate

import (
	"bytes"
	"testing"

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
