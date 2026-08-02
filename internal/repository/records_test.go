package repository

import (
	"bytes"
	"strings"
	"testing"
)

const (
	testPipelineID   = "20260802t120000.000000000z-0123456789abcdef"
	testSnapshotID   = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	testRepositoryID = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
)

var testSource = Source{Scope: Scope("homelab-primary"), Namespace: "apps", PVC: "postgres-data"}

func TestVersionOneRecordsRoundTripCanonicalJSON(t *testing.T) {
	t.Parallel()

	completed := Timestamp("2026-08-02T12:08:00Z")
	actor := "operator@example"
	reason := "cluster metadata was lost"
	errorText := "retention command failed"
	records := []struct {
		name   string
		record Record
		parse  func([]byte) error
	}{
		{
			name:   "repository identity",
			record: RepositoryIdentity{Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC, Layout: LayoutV2, ResticRepositoryID: testRepositoryID, CreatedAt: "2026-08-02T12:00:00Z"},
			parse:  func(data []byte) error { _, err := ParseRepositoryIdentity(data); return err },
		},
		{
			name:   "initialization intent",
			record: InitializationIntent{Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC, Layout: LayoutV2, InitializationID: testPipelineID, CreatedAt: "2026-08-02T12:00:00Z"},
			parse:  func(data []byte) error { _, err := ParseInitializationIntent(data); return err },
		},
		{
			name:   "pipeline commit",
			record: testCommit(&completed),
			parse:  func(data []byte) error { _, err := ParseCommit(data); return err },
		},
		{
			name: "operator registration commit",
			record: Commit{
				Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC,
				CommitID: "registration-" + testPipelineID, BackupPipelineID: nil,
				AcceptanceMode: AcceptanceLegacyOperator, SnapshotIdentityVersion: SnapshotIdentityLegacyV1,
				SnapshotID: testSnapshotID, BackupCompletedAt: "2026-07-31T10:00:00Z", AcceptedAt: "2026-08-02T12:08:00Z",
				Verification:       CommitVerification{Status: VerificationNotRecordedLegacy, CompletedAt: nil},
				LegacyRegistration: &LegacyRegistration{Source: RegistrationSourceOperator, Actor: &actor, Reason: &reason},
			},
			parse: func(data []byte) error { _, err := ParseCommit(data); return err },
		},
		{
			name:   "HEAD",
			record: testHEAD(t, testCommit(&completed)),
			parse:  func(data []byte) error { _, err := ParseHEAD(data); return err },
		},
		{
			name:   "writer lock",
			record: WriterLock{Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC, Operation: LockCommit, PipelineID: stringPointer(testPipelineID), JobNamespace: "apps", JobName: "repository-commit", JobUID: "01234567-89ab-cdef-0123-456789abcdef", AcquiredAt: "2026-08-02T12:07:00Z"},
			parse:  func(data []byte) error { _, err := ParseWriterLock(data); return err },
		},
		{
			name:   "planned retention",
			record: RetentionMaintenance{Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC, CommitID: testPipelineID, Attempt: 1, Status: MaintenancePlanned, StartedAt: "2026-08-02T12:09:00Z"},
			parse:  func(data []byte) error { _, err := ParseRetentionMaintenance(data); return err },
		},
		{
			name:   "failed retention",
			record: RetentionMaintenance{Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC, CommitID: testPipelineID, Attempt: 2, Status: MaintenanceFailed, StartedAt: "2026-08-02T12:07:00Z", CompletedAt: &completed, Error: &errorText},
			parse:  func(data []byte) error { _, err := ParseRetentionMaintenance(data); return err },
		},
	}

	for _, test := range records {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			data, err := MarshalCanonical(test.record)
			if err != nil {
				t.Fatalf("MarshalCanonical returned error: %v", err)
			}
			if bytes.ContainsAny(data, "\n\r\t") || bytes.HasSuffix(data, []byte(" ")) {
				t.Fatalf("canonical JSON contains whitespace: %q", data)
			}
			if err := test.parse(data); err != nil {
				t.Fatalf("parse canonical record: %v\n%s", err, data)
			}
		})
	}
}

func TestCanonicalParserRejectsUnknownMissingMalformedAndNoncanonicalData(t *testing.T) {
	t.Parallel()

	identity := RepositoryIdentity{Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC, Layout: LayoutV2, ResticRepositoryID: testRepositoryID, CreatedAt: "2026-08-02T12:00:00Z"}
	canonical, err := MarshalCanonical(identity)
	if err != nil {
		t.Fatal(err)
	}

	tests := [][]byte{
		append(append([]byte(nil), canonical...), '\n'),
		bytes.Replace(canonical, []byte(`{"version":1`), []byte(`{"version":2`), 1),
		bytes.Replace(canonical, []byte(`{"version":1`), []byte(`{"version":1,"extra":true`), 1),
		bytes.Replace(canonical, []byte(`"repositoryScope":"homelab-primary",`), nil, 1),
		bytes.Replace(canonical, []byte(`"layout":"v2"`), []byte(`"layout":"future"`), 1),
		[]byte(`{"version":1,"version":1}`),
		[]byte(`not-json`),
	}
	for _, data := range tests {
		if _, err := ParseRepositoryIdentity(data); err == nil {
			t.Errorf("ParseRepositoryIdentity unexpectedly accepted %q", data)
		}
	}
}

func TestCommitHashAndHEADCrossCheckDetectMutation(t *testing.T) {
	t.Parallel()

	completed := Timestamp("2026-08-02T12:08:00Z")
	commit := testCommit(&completed)
	canonical, err := MarshalCanonical(commit)
	if err != nil {
		t.Fatal(err)
	}
	wantCanonical := `{"version":1,"repositoryScope":"homelab-primary","namespace":"apps","pvc":"postgres-data","commitId":"20260802t120000.000000000z-0123456789abcdef","backupPipelineId":"20260802t120000.000000000z-0123456789abcdef","acceptanceMode":"pipeline-policy","snapshotIdentityVersion":"typed-v1","snapshotId":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","backupCompletedAt":"2026-08-02T12:05:00Z","acceptedAt":"2026-08-02T12:08:00Z","verification":{"status":"succeeded","completedAt":"2026-08-02T12:08:00Z"},"legacyRegistration":null}`
	if string(canonical) != wantCanonical {
		t.Fatalf("canonical commit changed:\n got %s\nwant %s", canonical, wantCanonical)
	}
	hash1, err := HashCommit(commit)
	if err != nil {
		t.Fatal(err)
	}
	hash2, err := HashCommit(commit)
	if err != nil {
		t.Fatal(err)
	}
	if hash1 != hash2 || len(hash1) != 64 {
		t.Fatalf("unstable canonical commit hash: %q vs %q", hash1, hash2)
	}

	head := testHEAD(t, commit)
	if err := head.VerifyCommit(commit); err != nil {
		t.Fatalf("VerifyCommit returned error: %v", err)
	}
	mutated := commit
	mutated.SnapshotID = strings.Repeat("0", 64)
	if err := head.VerifyCommit(mutated); err == nil {
		t.Fatal("VerifyCommit accepted a mutated commit")
	}
}

func TestCommitRejectsContradictoryModes(t *testing.T) {
	t.Parallel()

	completed := Timestamp("2026-08-02T12:08:00Z")
	commit := testCommit(&completed)
	commit.Verification = CommitVerification{Status: VerificationNotRecordedLegacy}
	if _, err := MarshalCanonical(commit); err == nil {
		t.Fatal("pipeline commit accepted legacy verification status")
	}
	commit = testCommit(&completed)
	commit.BackupPipelineID = nil
	if _, err := MarshalCanonical(commit); err == nil {
		t.Fatal("pipeline commit accepted missing pipeline ID")
	}
}

func TestHEADValidatesGenerationAndVerificationHistory(t *testing.T) {
	t.Parallel()

	completed := Timestamp("2026-08-02T12:08:00Z")
	verified := testCommit(&completed)
	head := testHEAD(t, verified)
	if err := head.VerifySuccessor(nil); err != nil {
		t.Fatalf("first HEAD: %v", err)
	}
	if err := head.VerifySuccessfulVerificationCommit(verified); err != nil {
		t.Fatalf("verification commit: %v", err)
	}

	nextPipeline := "20260803t120000.000000000z-fedcba9876543210"
	next := testCommit(nil)
	next.CommitID = nextPipeline
	next.BackupPipelineID = &nextPipeline
	next.BackupCompletedAt = "2026-08-03T12:05:00Z"
	next.AcceptedAt = "2026-08-03T12:08:00Z"
	next.Verification = CommitVerification{Status: VerificationNotRequired}
	nextHEAD := testHEADForCommit(t, next)
	nextHEAD.Generation = 2
	nextHEAD.LatestSuccessfulVerification = head.LatestSuccessfulVerification
	if err := nextHEAD.VerifySuccessor(&head); err != nil {
		t.Fatalf("HEAD successor: %v", err)
	}
	if err := nextHEAD.VerifyCommit(next); err != nil {
		t.Fatalf("carried verification: %v", err)
	}
	if err := nextHEAD.VerifySuccessfulVerificationCommit(verified); err != nil {
		t.Fatalf("historical verification commit: %v", err)
	}

	nextHEAD.Generation = 3
	if err := nextHEAD.VerifySuccessor(&head); err == nil {
		t.Fatal("HEAD accepted a skipped generation")
	}
	nextHEAD.Generation = 2
	nextHEAD.LatestSuccessfulVerification = &SuccessfulVerification{CommitID: next.CommitID, CompletedAt: Timestamp("2026-08-03T12:07:00Z")}
	if err := nextHEAD.VerifyCommit(next); err == nil {
		t.Fatal("HEAD identified not-required commit as successfully verified")
	}
	nextHEAD.LatestSuccessfulVerification = &SuccessfulVerification{CommitID: verified.CommitID, CompletedAt: Timestamp("2026-08-02T12:07:00Z")}
	if err := nextHEAD.VerifySuccessor(&head); err == nil {
		t.Fatal("HEAD changed carried verification history")
	}
}

func testCommit(completed *Timestamp) Commit {
	pipelineID := testPipelineID
	return Commit{
		Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC,
		CommitID: testPipelineID, BackupPipelineID: &pipelineID,
		AcceptanceMode: AcceptancePipelinePolicy, SnapshotIdentityVersion: SnapshotIdentityTypedV1,
		SnapshotID: testSnapshotID, BackupCompletedAt: "2026-08-02T12:05:00Z", AcceptedAt: "2026-08-02T12:08:00Z",
		Verification: CommitVerification{Status: VerificationSucceeded, CompletedAt: completed}, LegacyRegistration: nil,
	}
}

func testHEAD(t *testing.T, commit Commit) HEAD {
	t.Helper()
	head := testHEADForCommit(t, commit)
	head.LatestSuccessfulVerification = &SuccessfulVerification{CommitID: commit.CommitID, CompletedAt: *commit.Verification.CompletedAt}
	return head
}

func testHEADForCommit(t *testing.T, commit Commit) HEAD {
	t.Helper()
	hash, err := HashCommit(commit)
	if err != nil {
		t.Fatal(err)
	}
	return HEAD{
		Version: 1, RepositoryScope: testSource.Scope, Namespace: testSource.Namespace, PVC: testSource.PVC,
		Generation: 1, CommitID: commit.CommitID, SnapshotID: commit.SnapshotID, CommitSHA256: hash,
	}
}

func stringPointer(value string) *string { return &value }
