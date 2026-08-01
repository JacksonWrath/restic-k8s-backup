package pipeline

import (
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestIdentitySourceUsesInjectedClockAndID(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.July, 22, 18, 30, 12, 345, time.FixedZone("test", -7*60*60))
	source := IdentitySource{
		Now:   func() time.Time { return now },
		NewID: func() (string, error) { return "abc123", nil },
	}

	identity, err := source.New("data-volume", OperationBackup)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	if got, want := identity.PipelineID, "20260723t013012.000000345z-abc123"; got != want {
		t.Fatalf("PipelineID = %q, want %q", got, want)
	}
}

func TestDefaultIdentitySourceProducesUniqueLabelSafeIDs(t *testing.T) {
	t.Parallel()

	source := NewIdentitySource()
	first, err := source.New("data-volume", OperationBackup)
	if err != nil {
		t.Fatalf("first New returned error: %v", err)
	}
	second, err := source.New("data-volume", OperationBackup)
	if err != nil {
		t.Fatalf("second New returned error: %v", err)
	}
	if first.PipelineID == second.PipelineID {
		t.Fatalf("successive identities share pipeline ID %q", first.PipelineID)
	}
	labelSafe := regexp.MustCompile(`^[a-z0-9]([a-z0-9._-]*[a-z0-9])?$`)
	for _, id := range []string{first.PipelineID, second.PipelineID} {
		if len(id) > 63 || !labelSafe.MatchString(id) {
			t.Errorf("pipeline ID %q is not label-safe", id)
		}
	}
}

func TestResourceNameIsDeterministicBoundedAndPipelineSpecific(t *testing.T) {
	t.Parallel()

	longPVC := strings.Repeat("data-volume-", 12)
	first := ResourceName("backup-snap", longPVC, "pipeline-one")
	if len(first) > 63 {
		t.Fatalf("ResourceName length = %d, want <= 63: %q", len(first), first)
	}
	if got := ResourceName("backup-snap", longPVC, "pipeline-one"); got != first {
		t.Fatalf("ResourceName is not deterministic: %q != %q", got, first)
	}
	if got := ResourceName("backup-snap", longPVC, "pipeline-two"); got == first {
		t.Fatalf("different pipeline IDs produced the same resource name %q", got)
	}
}
