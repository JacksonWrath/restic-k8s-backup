package orchestrator

import "testing"

func TestResourceNameCarriesRunSuffix(t *testing.T) {
	id := testRunID(t, "0123456789abcdef")
	if got := resourceName("backup", "data", id); got != "backup-data-0123456789abcdef" {
		t.Fatal(got)
	}
}
