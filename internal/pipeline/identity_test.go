package pipeline

import (
	"strings"
	"testing"
	"time"
)

type fixedClock struct {
	value time.Time
}

func (c fixedClock) Now() time.Time {
	return c.value
}

type fixedIDSource struct {
	value string
}

func (s fixedIDSource) NewID() (string, error) {
	return s.value, nil
}

func TestIdentitySourceUsesInjectedClockAndID(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.July, 22, 18, 30, 12, 345, time.FixedZone("test", -7*60*60))
	source := IdentitySource{Clock: fixedClock{value: now}, IDs: fixedIDSource{value: "abc123"}}

	identity, err := source.New("data-volume", OperationBackup)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	if got, want := identity.PipelineID, "20260723t013012.000000345z-abc123"; got != want {
		t.Fatalf("PipelineID = %q, want %q", got, want)
	}
	if !identity.StartedAt.Equal(now) || identity.StartedAt.Location() != time.UTC {
		t.Fatalf("StartedAt = %v, want UTC time %v", identity.StartedAt, now.UTC())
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
