package repository

import (
	"bytes"
	"strings"
	"testing"
)

const (
	maintenanceID  = "20260802t121000.000000000z-fedcba9876543210"
	secondSnapshot = "1123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

func TestRetentionIntentAndResultsRoundTripCanonical(t *testing.T) {
	t.Parallel()
	intent := testRetentionIntent(t)
	intentData, err := MarshalCanonical(intent)
	if err != nil {
		t.Fatal(err)
	}
	parsedIntent, err := ParseRetentionIntent(intentData)
	if err != nil {
		t.Fatal(err)
	}
	if !equalCanonical(t, intent, parsedIntent) {
		t.Fatal("retention intent changed during round trip")
	}
	hash, err := HashRetentionIntent(intent)
	if err != nil || len(hash) != 64 {
		t.Fatalf("HashRetentionIntent() = %q, %v", hash, err)
	}
	if hashAgain, _ := HashRetentionIntent(intent); hashAgain != hash {
		t.Fatalf("intent hash is unstable: %q != %q", hashAgain, hash)
	}
	mutated := intent
	mutated.StartedAt = "2026-08-02T12:10:00.000000001Z"
	if mutatedHash, _ := HashRetentionIntent(mutated); mutatedHash == hash {
		t.Fatal("one-byte intent mutation did not change hash")
	}

	completed := Timestamp("2026-08-02T12:11:00Z")
	rediscovered := true
	generation := intent.HEADGeneration
	commitHash := intent.CommitSHA256
	snapshotID := intent.SnapshotID
	success := RetentionResult{
		Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC,
		MaintenanceID: intent.MaintenanceID, Attempt: intent.Attempt, CommitID: intent.CommitID,
		Status: RetentionSucceeded, IntentSHA256: hash, CompletedAt: completed, RepositoryID: intent.RepositoryID,
		PostHEADGeneration: &generation, PostCommitSHA256: &commitHash, PostSnapshotID: &snapshotID, HEADSnapshotRediscovered: &rediscovered,
	}
	successData, err := MarshalCanonical(success)
	if err != nil {
		t.Fatal(err)
	}
	parsedSuccess, err := ParseRetentionResult(successData)
	if err != nil {
		t.Fatal(err)
	}
	if err := parsedSuccess.VerifyIntent(intent); err != nil {
		t.Fatalf("successful result does not verify intent: %v", err)
	}

	errorText := "forget failed after intent publication"
	uncertain := (*bool)(nil)
	failure := RetentionResult{
		Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC,
		MaintenanceID: intent.MaintenanceID, Attempt: intent.Attempt, CommitID: intent.CommitID,
		Status: RetentionFailed, IntentSHA256: hash, CompletedAt: completed, Error: &errorText,
		RepositoryID: intent.RepositoryID, HEADSnapshotRediscovered: uncertain,
	}
	failureData, err := MarshalCanonical(failure)
	if err != nil {
		t.Fatal(err)
	}
	parsedFailure, err := ParseRetentionResult(failureData)
	if err != nil {
		t.Fatal(err)
	}
	if err := parsedFailure.VerifyIntent(intent); err != nil {
		t.Fatalf("failed result does not verify intent: %v", err)
	}
}

func TestRetentionIntentRejectsUnsafePlanSets(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*RetentionIntent)
	}{
		{name: "partial ID", mutate: func(intent *RetentionIntent) { intent.RemovedSnapshotIDs = []string{"abcd"} }},
		{name: "duplicate considered", mutate: func(intent *RetentionIntent) {
			intent.ConsideredSnapshotIDs = append(intent.ConsideredSnapshotIDs, intent.ConsideredSnapshotIDs[1])
		}},
		{name: "unsorted considered", mutate: func(intent *RetentionIntent) {
			intent.ConsideredSnapshotIDs[0], intent.ConsideredSnapshotIDs[1] = intent.ConsideredSnapshotIDs[1], intent.ConsideredSnapshotIDs[0]
		}},
		{name: "overlap", mutate: func(intent *RetentionIntent) { intent.RemovedSnapshotIDs = []string{intent.SnapshotID} }},
		{name: "incomplete union", mutate: func(intent *RetentionIntent) { intent.RemovedSnapshotIDs = []string{} }},
		{name: "HEAD removed", mutate: func(intent *RetentionIntent) {
			intent.KeptSnapshotIDs = []string{secondSnapshot}
			intent.RemovedSnapshotIDs = []string{testSnapshotID}
		}},
		{name: "changed filter", mutate: func(intent *RetentionIntent) { intent.SnapshotFilter.Tags[1] = "scope:other" }},
		{name: "zero policy", mutate: func(intent *RetentionIntent) { intent.Policy = RetentionPolicy{} }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			intent := testRetentionIntent(t)
			test.mutate(&intent)
			if _, err := MarshalCanonical(intent); err == nil {
				t.Fatal("unsafe retention intent was accepted")
			}
		})
	}
}

func TestRetentionParsersRejectObsoleteAndNoncanonicalShapes(t *testing.T) {
	t.Parallel()
	obsolete := []byte(`{"version":1,"repositoryScope":"homelab-primary","namespace":"apps","pvc":"postgres-data","commitId":"` + testPipelineID + `","attempt":1,"status":"planned","startedAt":"2026-08-02T12:09:00Z","completedAt":null,"error":null}`)
	if _, err := ParseRetentionIntent(obsolete); err == nil {
		t.Fatal("intent parser accepted obsolete fixed-record shape")
	}
	intent := testRetentionIntent(t)
	data, err := MarshalCanonical(intent)
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range [][]byte{
		append(append([]byte(nil), data...), '\n'),
		bytes.Replace(data, []byte(`"version":1`), []byte(`"version":2`), 1),
		bytes.Replace(data, []byte(`"version":1`), []byte(`"version":1,"extra":true`), 1),
		bytes.Replace(data, []byte(`"maintenanceId":"`+maintenanceID+`"`), []byte(`"maintenanceId":"../escape"`), 1),
	} {
		if _, err := ParseRetentionIntent(invalid); err == nil {
			t.Errorf("intent parser accepted %q", invalid)
		}
	}
}

func testRetentionIntent(t *testing.T) RetentionIntent {
	t.Helper()
	filter, err := NewRetentionSnapshotFilter(testSource)
	if err != nil {
		t.Fatal(err)
	}
	return RetentionIntent{
		Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC,
		MaintenanceID: maintenanceID, Attempt: 1, RepositoryID: testRepositoryID, HEADGeneration: 3,
		CommitID: testPipelineID, CommitSHA256: strings.Repeat("c", 64), SnapshotID: testSnapshotID,
		Policy: RetentionPolicy{KeepDaily: 7, KeepWeekly: 4}, SnapshotFilter: filter,
		ConsideredSnapshotIDs: []string{testSnapshotID, secondSnapshot}, KeptSnapshotIDs: []string{testSnapshotID},
		RemovedSnapshotIDs: []string{secondSnapshot}, StartedAt: "2026-08-02T12:10:00Z",
	}
}

func equalCanonical(t *testing.T, left, right Record) bool {
	t.Helper()
	leftData, leftErr := MarshalCanonical(left)
	rightData, rightErr := MarshalCanonical(right)
	return leftErr == nil && rightErr == nil && bytes.Equal(leftData, rightData)
}
