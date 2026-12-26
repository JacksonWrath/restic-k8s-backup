package metrics

import (
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

func policyArgs() []string {
	return []string{
		"--cluster-name=demo", "--namespace=", "--backup-interval=24h", "--verification-interval=48h",
		"--prune-interval=168h", "--worker-active-deadline=30m", "--schedule=0 2 * * *",
		"--time-zone=UTC", "--scan-interval=1m", "--completion-grace=1h",
	}
}

func testPolicy(t *testing.T, overrides ...string) Policy {
	t.Helper()
	p, err := ParsePolicy(append(policyArgs(), overrides...), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPolicyFlags(t *testing.T) {
	for i, arg := range policyArgs() {
		if _, err := ParsePolicy(slices.Delete(policyArgs(), i, i+1), io.Discard); err == nil {
			t.Errorf("accepted missing %q", arg)
		}
	}
	for _, invalid := range []string{
		"--cluster-name=", "--cluster-name=bad.scope", "--namespace=bad.scope", "--namespace= ",
		"--backup-interval=0", "--verification-interval=-1s", "--prune-interval=0", "--worker-active-deadline=-1h",
		"--schedule=bad", "--schedule=0 2 31 2 *", "--schedule=CRON_TZ=UTC", "--schedule=TZ=UTC 0 0 * * *",
		"--schedule=@every 1h", "--time-zone=", "--time-zone=Local", "--time-zone=not-a-zone",
		"--scan-interval=0", "--completion-grace=-1s", "--record-backup-problems", "extra",
	} {
		if _, err := ParsePolicy(append(policyArgs(), invalid), io.Discard); err == nil {
			t.Errorf("accepted %q", invalid)
		}
	}
	testPolicy(t, "--namespace=apps", "--verification-interval=0s", "--schedule=@daily")
}

const (
	backupID   = "20250101t020000.000000000z-123456789abcdef0"
	backupRun  = run.AnnotationLastBackupRun
	backupTime = run.AnnotationLastBackupCompletedAt
	verifyTime = run.AnnotationLastVerificationCompletedAt
	pruneTime  = run.AnnotationLastPruneCompletedAt
	marker     = run.AnnotationBackupProblems
	fresh      = "2025-01-01T02:00:00Z"
)

func healthy() map[string]string {
	return map[string]string{backupRun: backupID, backupTime: fresh, verifyTime: fresh, pruneTime: fresh}
}

func instant(t *testing.T, value string) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		t.Fatal(err)
	}
	return at
}

func TestMilestoneState(t *testing.T) {
	now := instant(t, fresh)
	for _, tc := range []struct {
		name                string
		annotations         map[string]string
		disableVerification bool
		want                []string
	}{
		{"nothing recorded", nil, false, []string{"backup_missing"}},
		{"restore alone", map[string]string{run.AnnotationLastRestoreSnapshot: strings.Repeat("a", 64), run.AnnotationLastRestoreCompletedAt: fresh}, false, []string{"backup_missing"}},
		{"failed preflight", map[string]string{marker: `{"reasons":["clone_failed"]}`}, false, []string{"backup_missing", "clone_failed"}},
		{"both components missing", map[string]string{backupRun: backupID, backupTime: fresh}, false, []string{"prune_missing", "verification_missing"}},
		{"verification disabled", map[string]string{backupRun: backupID, backupTime: fresh, pruneTime: fresh}, true, nil},
		{"old verification disabled", map[string]string{backupRun: backupID, backupTime: fresh, verifyTime: "2020-01-01T00:00:00Z", pruneTime: fresh}, true, nil},
		{"future within skew", map[string]string{backupRun: backupID, backupTime: "2025-01-01T02:05:00Z", verifyTime: fresh, pruneTime: fresh}, false, nil},
		{"incomplete backup", map[string]string{backupRun: backupID}, false, []string{"invalid_state"}},
		{"no backup ID", map[string]string{backupTime: fresh}, false, []string{"invalid_state"}},
		{"invalid backup ID", map[string]string{backupTime: fresh, backupRun: "bad"}, false, []string{"invalid_state"}},
		{"orphan component", map[string]string{verifyTime: fresh}, false, []string{"backup_missing", "invalid_state"}},
		{"malformed component independent of prune", map[string]string{backupRun: backupID, backupTime: fresh, verifyTime: "bad"}, false, []string{"invalid_state", "prune_missing"}},
		{"malformed marker", map[string]string{marker: ""}, false, []string{"backup_missing", "invalid_state"}},
		{"partially unknown marker", map[string]string{marker: `{"reasons":["backup_failed","bad","backup_failed","prune_overdue"]}`}, false, []string{"backup_failed", "backup_missing", "invalid_state"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testPolicy(t)
			if tc.disableVerification {
				p.backup.VerificationInterval = 0
			}
			got := slices.Sorted(maps.Keys(p.problems(tc.annotations, now)))
			if !slices.Equal(got, tc.want) {
				t.Fatalf("problems = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestInvalidStatePreservesFailures(t *testing.T) {
	p := testPolicy(t)
	for _, bad := range []map[string]string{
		{backupTime: "2025-01-01T02:05:00.000000001Z"},
		{verifyTime: "2025-01-02T02:00:00Z"},
		{pruneTime: "2025-01-01T02:00:00+00:00"},
		{verifyTime: ""},
		{run.AnnotationCurrentRun: "bad"},
		{run.AnnotationLastRestoreCompletedAt: fresh},
		{run.AnnotationLastRestoreSnapshot: strings.Repeat("a", 64)},
		{run.AnnotationLastRestoreSnapshot: "invalid", run.AnnotationLastRestoreCompletedAt: fresh},
		{run.AnnotationLastRestoreSnapshot: strings.Repeat("a", 64), run.AnnotationLastRestoreCompletedAt: "2026-01-01T00:00:00Z"},
	} {
		a := healthy()
		a[marker] = `{"reasons":["retention_failed"]}`
		maps.Copy(a, bad)
		got := p.problems(a, instant(t, fresh))
		if len(got) != 2 || !got["invalid_state"] || !got["retention_failed"] {
			t.Errorf("%v: problems = %v", bad, got)
		}
	}
}

func TestFreshnessDeadlines(t *testing.T) {
	for _, tc := range []struct {
		name, last, deadline string
		flags                []string
	}{
		{"due exactly at wake", fresh, "2025-01-02T03:00:00Z", nil},
		{"one nanosecond late", "2025-01-01T02:00:00.000000001Z", "2025-01-03T03:00:00Z", nil},
		{"daily five minutes late", "2025-01-01T02:05:00Z", "2025-01-03T03:00:00Z", nil},
		{"Friday to Monday", "2025-01-03T01:00:00Z", "2025-01-06T03:00:00Z", []string{"--schedule=0 2 * * MON-FRI", "--verification-interval=168h"}},
		{"spring skips 02:00", "2025-03-08T06:00:00Z", "2025-03-10T07:00:00Z", []string{"--time-zone=America/New_York"}},
		{"fall repeats 01:30", "2025-11-01T06:00:00Z", "2025-11-02T07:30:00Z", []string{"--time-zone=America/New_York", "--schedule=30 1 * * *"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testPolicy(t, tc.flags...)
			at := instant(t, tc.deadline)
			a := map[string]string{backupRun: backupID, backupTime: tc.last, verifyTime: tc.last, pruneTime: tc.last}
			if got := p.problems(a, at); len(got) != 0 {
				t.Fatalf("at deadline = %v", got)
			}
			if got := p.problems(a, at.Add(time.Nanosecond)); len(got) != 1 || !got["backup_overdue"] {
				t.Fatalf("after deadline = %v", got)
			}
		})
	}
}

func TestComponentFreshnessAllowsNextBackupWindow(t *testing.T) {
	p := testPolicy(t)
	a := healthy()
	a[verifyTime] = "2024-12-29T02:00:00Z" // 48h verification + 24h backup.
	a[pruneTime] = "2024-12-23T02:05:00Z"  // 168h prune + 24h backup, just misses the wake.
	deadline := instant(t, "2025-01-01T03:00:00Z")
	if got := p.problems(a, deadline); len(got) != 0 {
		t.Fatalf("at deadline = %v", got)
	}
	if got := p.problems(a, deadline.Add(time.Nanosecond)); len(got) != 2 || !got["verification_overdue"] || !got["prune_overdue"] {
		t.Fatalf("after deadline = %v", got)
	}
}
