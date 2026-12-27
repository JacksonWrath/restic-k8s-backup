package run

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
)

func TestConfiguredCapacity(t *testing.T) {
	if got, err := ConfiguredCapacity(nil); got != "" || err != nil {
		t.Fatalf("automatic = %q, %v", got, err)
	}
	for raw, want := range map[string]string{
		"122880Mi": "120Gi", "1.5Gi": "1536Mi", "1000m": "1", "1k": "1k",
		"1E": "1E", "7Ei": "7Ei", "9223372036854775807": "9223372036854775807",
	} {
		got, err := ConfiguredCapacity(map[string]string{AnnotationRestoreCapacity: raw})
		if err != nil || got != want || !SameCapacity(raw, got) {
			t.Errorf("configured %q = %q, %v, want %q", raw, got, err, want)
		}
	}
	for _, invalid := range []string{"", " 1Gi", "0", "-1Gi", "1Gib", "1m", "1.01Ki",
		"9223372036854775808", "8Ei", "9e19", "1e4294967296", "1e-2147483648", "1e2147483647"} {
		if got, err := ConfiguredCapacity(map[string]string{AnnotationRestoreCapacity: invalid}); err == nil || got != "" {
			t.Errorf("accepted capacity %q as %q", invalid, got)
		}
	}
	for _, test := range []struct {
		a, b  string
		equal bool
	}{
		{"", "", true}, {"", "1Gi", false}, {"1Gi", "", false}, {"1G", "1Gi", false},
		{"120Gi", "122880Mi", true}, {"1e9", "1G", true}, {"bad", "bad", false},
	} {
		if SameCapacity(test.a, test.b) != test.equal {
			t.Errorf("SameCapacity(%q, %q) want %t", test.a, test.b, test.equal)
		}
	}
}

func TestRetryCapacity(t *testing.T) {
	for raw, want := range map[string]string{
		"1": "9Mi", "8Mi": "16Mi", "40Mi": "48Mi", "41943041": "49Mi",
		"64Mi": "77Mi", "100Gi": "120Gi", "1.5Gi": "1844Mi",
		"7686143364044772693": "8796093022207Mi", // Last request whose rounded retry fits.
	} {
		got, err := RetryCapacity(resource.MustParse(raw))
		if err != nil || got.String() != want {
			t.Errorf("retry %q = %s, %v, want %s", raw, got.String(), err, want)
		}
	}
	for _, raw := range []string{"0", "-1", "0.1", "9223372036854775807", "9223372036854775808", "7Ei", "7686143364044772694"} {
		if _, err := RetryCapacity(resource.MustParse(raw)); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
}

func TestCapacityWarning(t *testing.T) {
	w := CapacityWarning{
		RunID: testRunID, Initial: "64Mi", Bound: "100Mi", Retry: "120Mi", SnapshotID: strings.Repeat("a", 64),
	}
	roundTrip := func(w CapacityWarning, reason string) string {
		t.Helper()
		raw, err := w.Encode()
		if err != nil {
			t.Fatal(err)
		}
		got, err := ParseCapacityWarning(raw)
		if err != nil || got != w || got.Reason() != reason {
			t.Fatalf("parsed %q as %+v, %v", raw, got, err)
		}
		return raw
	}
	raw := roundTrip(w, RestoreTargetENOSPC)
	for _, bad := range []string{"", raw + " ", raw + "{}", "{}", "null", strings.Repeat("x", maxCapacityWarningBytes+1),
		strings.Replace(raw, "{", `{"other":0,`, 1), strings.Replace(raw, "{", `{"configured":"",`, 1)} {
		if _, err := ParseCapacityWarning(bad); err == nil {
			t.Errorf("accepted malformed warning %q", bad)
		}
	}
	w.Configured = "65536Ki"
	w.Verified = "128Mi"
	w.SnapshotID = strings.Repeat("b", 64)
	roundTrip(w, VerificationLargerTargetUsed)
	for _, invalidate := range []func(*CapacityWarning){
		func(w *CapacityWarning) { w.RunID = "bad" },
		func(w *CapacityWarning) { w.SnapshotID = "latest" },
		func(w *CapacityWarning) { w.Configured = "100Mi" },
		func(w *CapacityWarning) { w.Initial = "" },
		func(w *CapacityWarning) { w.Bound = "32Mi" },
		func(w *CapacityWarning) { w.Retry = "" },
		func(w *CapacityWarning) { w.Retry = "77Mi" },
		func(w *CapacityWarning) { w.Verified = "119Mi" },
		func(w *CapacityWarning) { w.Bound = "7Ei"; w.Retry = "" },
	} {
		bad := w
		invalidate(&bad)
		if raw, err := bad.Encode(); err == nil || raw != "" {
			t.Errorf("accepted invalid warning %+v", bad)
		}
	}
	w.Bound, w.Retry, w.Verified = "7Ei", "", ""
	roundTrip(w, RestoreTargetENOSPC)
}
