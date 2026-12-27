package restic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestRestoreErrorsRequireExactItemAndEnvelope(t *testing.T) {
	t.Parallel()
	const item = `{"message_type":"error","error":{"message":"write /verify/retry/data: no space left on device"},"during":"restore","item":"/data"}` + "\n"
	envelope := func(n int) string {
		return fmt.Sprintf(`{"message_type":"exit_error","code":1,"message":"Fatal: There were %d errors\n"}`+"\n", n)
	}
	const n = 3000
	many := strings.Repeat(item, n)
	for _, tc := range []struct {
		name, text string
		want       bool
	}{
		{"complete", item + envelope(1), true},
		{"after sample limit", many + envelope(n), true},
		{"colon in filename", strings.ReplaceAll(item, "/data", "/nested/name: no space left on device") + envelope(1), true},
		{"long path", strings.ReplaceAll(item, "/data", "/"+strings.Repeat("dir/", 900)+"data") + envelope(1), true},
		{"no error", envelope(0), false},
		{"truncated", strings.TrimSuffix(item+envelope(1), "\n"), false},
		{"missing final", item, false},
		{"wrong count", item + envelope(2), false},
		{"wrong code", item + strings.Replace(envelope(1), `"code":1`, `"code":3`, 1), false},
		{"duplicate final", item + envelope(1) + envelope(1), false},
		{"trailing error", item + envelope(1) + item, false},
		{"ignored backend warning", many + "Load(<data>) failed: file is too short\n" + envelope(n), false},
		{"oversized", many + strings.Repeat("x", maxRestoreRecordBytes+1) + "\n" + envelope(n), false},
		{"mixed", many + strings.Replace(item, "write ", "lchown ", 1) + envelope(n+1), false},
		{"wrong stage", strings.Replace(item, `"restore"`, `"backup"`, 1) + envelope(1), false},
		{"backend", strings.Replace(item, "/verify/retry", "/repo/locks", 1) + envelope(1), false},
		{"neighbor target", strings.Replace(item, "/verify/retry", "/verify/retry2", 1) + envelope(1), false},
		{"wrong item", strings.Replace(item, `"/data"`, `"/elsewhere"`, 1) + envelope(1), false},
		{"relative", strings.Replace(item, `"/data"`, `"data"`, 1) + envelope(1), false},
		{"escaping item", strings.ReplaceAll(item, "/data", "/../data") + envelope(1), false},
		{"ambiguous item", strings.Replace(item, `"item":`, `"item":"/other","item":`, 1) + envelope(1), false},
		{"ambiguous message", strings.Replace(item, `"message":`, `"message":"oops","message":`, 1) + envelope(1), false},
		{"quota", strings.Replace(item, "no space left on device", "disk quota exceeded", 1) + envelope(1), false},
		{"unsupported operation", strings.Replace(item, "write ", "open ", 1) + envelope(1), false},
		{"invalid UTF8", strings.ReplaceAll(item, "data", "\xff") + envelope(1), false},
		{"blank line", "\n" + item + envelope(1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := restoreFailures{target: "/verify/retry"}
			r := strings.NewReader(tc.text)
			out := readRestoreStream(r, f.record)
			if got := out.valid && f.final; got != tc.want || len(out.line) > maxRestoreRecordBytes || r.Len() != 0 {
				t.Fatalf("classified=%t, sample=%d, remaining=%d", got, len(out.line), r.Len())
			}
		})
	}
}

func TestRestoreOutputAndBlockEvidence(t *testing.T) {
	t.Parallel()
	const status = `{"message_type":"status","seconds_elapsed":3,"percent_done":0.5,"total_files":1,"total_bytes":2,"bytes_restored":1}` + "\n"
	const summary = `{"message_type":"summary","total_files":1,"files_restored":1,"total_bytes":2,"bytes_restored":2}` + "\n"
	for input, want := range map[string]bool{
		summary: true, status + summary: true, status: false, "": false, "warning\n" + summary: false,
		summary + status: false, summary + summary: false, strings.TrimSuffix(summary, "\n"): false,
		strings.Replace(status, "0.5", "null", 1) + summary:        false,
		strings.Replace(status, "0.5", "2", 1) + summary:           false,
		strings.Replace(summary, "total_files", "unrecognized", 1): false,
	} {
		var progress restoreProgress
		sample := readRestoreStream(strings.NewReader(input), progress.record)
		if (sample.valid && progress.summary) != want {
			t.Errorf("accepted=%t for %q", !want, input)
		}
	}
	full := unix.Statfs_t{Blocks: 200, Files: 20, Ffree: 2}
	if !targetOutOfBlocks(full) {
		t.Fatal("rejected full target with free inodes")
	}
	for _, s := range []unix.Statfs_t{
		{}, {Blocks: 100, Files: 10}, {Blocks: 200, Bavail: 1, Files: 10, Ffree: 1}, {Blocks: 20, Ffree: 1},
	} {
		if targetOutOfBlocks(s) {
			t.Errorf("accepted inconclusive filesystem evidence: %+v", s)
		}
	}
}

func TestRestoreProcessDrainsBothStreamsAndRedacts(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	binary := filepath.Join(dir, "restic")
	const script = `#!/bin/sh
printf '%s\n' "$RESTIC_PASSWORD" >&2
i=0
while [ "$i" -lt 3000 ]; do
	printf '{"message_type":"status","percent_done":0.5}\n'
	printf 'backend failure during restore with password %s\n' "$RESTIC_PASSWORD" >&2
	i=$((i+1))
done
exit 1
`
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := ExecCommand{Binary: binary, Env: []string{"RESTIC_PASSWORD=hidden-test-string"}}
	out, err := cmd.Run(ctx, restoreArguments("/repo", strings.Repeat("f", 64), BackupSourcePath, dir)...)
	var exit *exec.ExitError
	if len(out) != 0 || !errors.As(err, &exit) || exit.ExitCode() != 1 || errors.Is(err, errTargetENOSPC) || len(exit.Stderr) > 0 || len(err.Error()) > maxCommandDiagnosticBytes || strings.Contains(err.Error(), "hidden-test-string") || !strings.Contains(err.Error(), "[redacted]") || !strings.Contains(err.Error(), "free_inodes=") ||
		!strings.Contains(err.Error(), "matched_write_errors=0 complete_evidence=false") {
		t.Fatalf("unexpected command output %d and error %v", len(out), err)
	}
}

func TestRestoreRedactsPasswordFragments(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	binary := filepath.Join(dir, "restic")
	const script = `#!/bin/sh
[ "$RESTIC_PASSWORD" = "$EXPECTED" ] || exit 2
case "$SAMPLE" in
    raw) printf '%s\n' "$RESTIC_PASSWORD" >&2 ;;
    stdout) printf '%s\n' "$LAST_LINE" ;;
    json)
        printf '%s\n' '{"message_type":"summary"}'
        printf '%s\n' "$ITEM" '{"message_type":"exit_error","code":1,"message":"Fatal: There were 1 errors\n"}' >&2
        ;;
esac
exit 1
`
	if err := os.WriteFile(binary, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	const first = "synthetic-diagnostic"
	const last = first + "-suffix"
	const filename = first + `&"suffix`
	writeError, _ := json.Marshal("write " + filepath.Join(dir, filename) + ": no space left on device")
	path, _ := json.Marshal("/" + filename)
	item := fmt.Sprintf(`{"message_type":"error","error":{"message":%s},"during":"restore","item":%s}`, writeError, path)
	for _, tc := range []struct {
		name, password, sample string
	}{
		{"trailing LF", first + "\n", "raw"},
		{"multiline CRLF", first + "\r\n" + last, "raw"},
		{"overlapping lines on stdout", first + "\n" + last, "stdout"},
		{"escaped JSON line", "prefix\n" + filename, "json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := ExecCommand{Binary: binary, Env: []string{
				"RESTIC_PASSWORD=" + tc.password, "EXPECTED=" + tc.password,
				"SAMPLE=" + tc.sample, "LAST_LINE=" + last, "ITEM=" + item,
			}}
			out, err := cmd.Run(t.Context(), restoreArguments("/repo", strings.Repeat("f", 64), BackupSourcePath, dir)...)
			var exit *exec.ExitError
			if len(out) != 0 || !errors.As(err, &exit) || exit.ExitCode() != 1 || len(exit.Stderr) != 0 {
				t.Fatal("mock did not receive the exact password or returned raw output")
			}
			message := err.Error()
			if strings.Contains(message, first) || strings.Contains(message, "suffix") || !strings.Contains(message, "[redacted]") {
				t.Error("restore sample failed to redact the password fragment")
			}
			evidence := "matched_write_errors=0 complete_evidence=false"
			if tc.sample == "json" {
				evidence = "matched_write_errors=1 complete_evidence=true"
			}
			if !strings.Contains(message, evidence) {
				t.Error("unexpected restore evidence")
			}
		})
	}
}
