package run

import (
	"strings"
	"testing"
	"time"
)

func TestIDSourceUsesUTCClockAndValidatedSuffix(t *testing.T) {
	t.Parallel()

	source := IDSource{
		Now: func() time.Time {
			return time.Date(2026, time.July, 22, 18, 30, 12, 345, time.FixedZone("test", -7*60*60))
		},
		NewID: func() (string, error) { return "0123456789abcdef", nil },
	}
	id, err := source.New()
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if got, want := string(id), "20260723t013012.000000345z-0123456789abcdef"; got != want {
		t.Fatalf("New() = %q, want %q", got, want)
	}
}

func TestIDValidationRejectsNonCanonicalValues(t *testing.T) {
	t.Parallel()

	valid := "20260804t123456.123456789z-0123456789abcdef"
	for _, value := range []string{"", strings.ToUpper(valid), "20260804t123456.123456789z-0123456789abcdeg", valid[:len(valid)-1]} {
		if err := ValidateID(value); err == nil {
			t.Errorf("ValidateID(%q) unexpectedly succeeded", value)
		}
	}
	if _, err := ParseID(valid); err != nil {
		t.Fatalf("ParseID(%q) error = %v", valid, err)
	}
}

func TestSnapshotIDValidationRequiresFullLowercaseID(t *testing.T) {
	t.Parallel()

	valid := strings.Repeat("a", FullSnapshotIDLength)
	for _, value := range []string{"", "latest", valid[:63], strings.ToUpper(valid)} {
		if err := ValidateSnapshotID(value); err == nil {
			t.Errorf("ValidateSnapshotID(%q) unexpectedly succeeded", value)
		}
	}
	if err := ValidateSnapshotID(valid); err != nil {
		t.Fatalf("ValidateSnapshotID(%q) error = %v", valid, err)
	}
}
