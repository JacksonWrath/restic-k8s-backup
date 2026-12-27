package restic

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"golang.org/x/sys/unix"
)

var errTargetENOSPC = errors.New("restore target out of blocks")

// Restic 0.18.1 emits progress on stdout and writes item errors and the
// final error to stderr. Its summary can report all bytes restored even on
// failure. Neither a summary nor the process exit code proves the cause.
func runRestoreCommand(ctx context.Context, cmd *exec.Cmd, target string) error {
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("restic restore stdout: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		stdout.Close()
		return fmt.Errorf("restic restore stderr: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("restic restore: %w", err)
	}

	var progress restoreProgress
	failures := restoreFailures{target: target}
	done := make(chan streamSample, 1)
	go func() { done <- readRestoreStream(stdout, progress.record) }()
	errSample := readRestoreStream(stderr, failures.record)
	outSample := <-done
	err = cmd.Wait()
	if err == nil {
		return nil
	}

	var stats unix.Statfs_t
	statErr := unix.Statfs(target, &stats)
	var exited *exec.ExitError
	complete := outSample.valid && progress.summary && errSample.valid && failures.final
	full := runtime.GOOS == "linux" && ctx.Err() == nil &&
		errors.As(err, &exited) && exited.ExitCode() == 1 &&
		complete && statErr == nil && targetOutOfBlocks(stats)

	sample := errSample.line
	if len(sample) == 0 {
		sample = outSample.line
	}
	for _, value := range cmd.Environ() {
		if password, ok := strings.CutPrefix(value, "RESTIC_PASSWORD="); ok && password != "" {
			sample = redactRestoreSample(sample, password)
		}
	}
	failure := fmt.Errorf("restic restore: %w: %s (matched_write_errors=%d complete_evidence=%t)",
		err, diagnosticText(string(sample), maxCommandDiagnosticBytes), failures.count, complete)
	if statErr != nil {
		return fmt.Errorf("%w (target statfs: %v)", failure, statErr)
	}
	failure = fmt.Errorf("%w (target blocks=%d available=%d inodes=%d free_inodes=%d)", failure, stats.Blocks, stats.Bavail, stats.Files, stats.Ffree)
	if full {
		return fmt.Errorf("%w: %w", failure, errTargetENOSPC)
	}
	return failure
}

func redactRestoreSample(sample []byte, password string) []byte {
	encoded, _ := json.Marshal(password)
	sample = bytes.ReplaceAll(sample, encoded[1:len(encoded)-1], []byte("[redacted]"))
	if !strings.ContainsAny(password, "\r\n") {
		return bytes.ReplaceAll(sample, []byte(password), []byte("[redacted]"))
	}

	// A single record can contain just one line of the password. Suppress
	// the sample on a match because overlapping lines can leak a suffix.
	for part := range strings.FieldsFuncSeq(password, func(r rune) bool { return r == '\r' || r == '\n' }) {
		encoded, _ := json.Marshal(part)
		if bytes.Contains(sample, []byte(part)) || bytes.Contains(sample, encoded[1:len(encoded)-1]) {
			return []byte("[redacted]")
		}
	}
	return sample
}

func targetOutOfBlocks(stats unix.Statfs_t) bool {
	return stats.Blocks > 0 && stats.Bavail == 0 && stats.Ffree > 0 && stats.Ffree <= stats.Files
}

const maxRestoreRecordBytes = 64 << 10

type streamSample struct {
	line  []byte
	valid bool
}

// Keep the first diagnostic, preferring a contradictory record over a
// matching one. Even malformed or oversized output must not block the child.
func readRestoreStream(r io.Reader, accept func([]byte) bool) streamSample {
	reader := bufio.NewReaderSize(r, maxRestoreRecordBytes)
	sample := streamSample{valid: true}
	for {
		line, err := reader.ReadSlice('\n')
		if err == io.EOF && len(line) == 0 {
			return sample
		}
		if err != nil {
			sample.valid = false
			if len(sample.line) == 0 && err == io.EOF {
				sample.line = bytes.Clone(line)
			}
			_, _ = io.Copy(io.Discard, reader)
			return sample
		}
		line = line[:len(line)-1]
		valid := accept(line)
		if len(sample.line) == 0 || sample.valid && !valid {
			sample.line = bytes.Clone(line)
		}
		sample.valid = sample.valid && valid
	}
}

// Match the pinned binary's wire format, including field names and order.
// Re-encoding rejects duplicate fields, unexpected fields, nulls, ambiguous
// escapes and partial records that a permissive JSON decoder might accept.
// Recheck these records against real failures on every Restic upgrade.
func canonicalRestoreRecord(line []byte, obj any) bool {
	if json.Unmarshal(line, obj) != nil {
		return false
	}
	encoded, err := json.Marshal(obj)
	return err == nil && bytes.Equal(line, encoded)
}

type restoreProgress struct{ summary bool }

func (p *restoreProgress) record(line []byte) bool {
	if p.summary {
		return false
	}
	var r struct {
		Type          string   `json:"message_type"`
		Seconds       uint64   `json:"seconds_elapsed,omitempty"`
		Percent       *float64 `json:"percent_done,omitempty"`
		TotalFiles    uint64   `json:"total_files,omitempty"`
		FilesRestored uint64   `json:"files_restored,omitempty"`
		FilesSkipped  uint64   `json:"files_skipped,omitempty"`
		FilesDeleted  uint64   `json:"files_deleted,omitempty"`
		TotalBytes    uint64   `json:"total_bytes,omitempty"`
		BytesRestored uint64   `json:"bytes_restored,omitempty"`
		BytesSkipped  uint64   `json:"bytes_skipped,omitempty"`
	}
	if !canonicalRestoreRecord(line, &r) {
		return false
	}
	if r.Type == "summary" && r.Percent == nil {
		p.summary = true
		return true
	}
	return r.Type == "status" && r.Percent != nil && *r.Percent >= 0 && *r.Percent <= 1
}

type restoreFailures struct {
	target string
	count  uint64
	final  bool
}

func (f *restoreFailures) record(line []byte) bool {
	if f.final {
		return false
	}
	if f.count > 0 && string(line) == fmt.Sprintf(`{"message_type":"exit_error","code":1,"message":"Fatal: There were %d errors\n"}`, f.count) {
		f.final = true
		return true
	}
	var r struct {
		Type  string `json:"message_type"`
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
		During string `json:"during"`
		Item   string `json:"item"`
	}
	if !canonicalRestoreRecord(line, &r) || r.Type != "error" || r.During != "restore" {
		return false
	}
	// An item is a path relative to the snapshot root, with a leading slash.
	// A filename can itself contain a colon or even an entire error message.
	if !filepath.IsAbs(r.Item) || r.Item == "/" || filepath.Clean(r.Item) != r.Item || strings.ContainsAny(r.Item, "\x00\uFFFD") {
		return false
	}
	if r.Error.Message != "write "+filepath.Join(f.target, r.Item)+": no space left on device" {
		return false
	}
	f.count++
	return true
}
