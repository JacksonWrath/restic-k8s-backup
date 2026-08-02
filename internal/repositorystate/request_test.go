package repositorystate

import "testing"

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
