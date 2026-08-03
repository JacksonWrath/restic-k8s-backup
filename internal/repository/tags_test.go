package repository

import "testing"

func TestSnapshotTagsRequireExactTypedIdentity(t *testing.T) {
	t.Parallel()

	tags, err := SnapshotTags(testSource, testPipelineID)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateSnapshotTags(tags, testSource, testPipelineID); err != nil {
		t.Fatalf("ValidateSnapshotTags rejected exact typed tags: %v", err)
	}

	for _, mutate := range []func([]string) []string{
		func(values []string) []string { return values[1:] },
		func(values []string) []string { return append(values, values[1]) },
		func(values []string) []string { return append(values, "scope:other") },
		func(values []string) []string { values[4] = "pipeline:wrong"; return values },
	} {
		candidate := append([]string(nil), tags...)
		if err := ValidateSnapshotTags(mutate(candidate), testSource, testPipelineID); err == nil {
			t.Fatal("ValidateSnapshotTags accepted missing, duplicate, or contradictory tags")
		}
	}
}
