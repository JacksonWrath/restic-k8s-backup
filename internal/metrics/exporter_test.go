package metrics

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

type issue struct{ namespace, pvc, reason string }

// Scrape the public HTTP handler, including Prometheus encoding and registration.
func assertScrape(t *testing.T, h http.Handler, at time.Time, enabled, unhealthy int, want ...issue) {
	t.Helper()
	res := httptest.NewRecorder()
	h.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if res.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d: %s", res.Code, res.Body)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	gauges := map[string]float64{"restic_backup_last_scan_timestamp_seconds": 0}
	if !at.IsZero() {
		gauges["restic_backup_last_scan_timestamp_seconds"] = float64(at.Unix())
		gauges["restic_backup_enabled_pvcs"] = float64(enabled)
		gauges["restic_backup_unhealthy_pvcs"] = float64(unhealthy)
	}
	wantIssues := make(map[issue]bool)
	for _, i := range want {
		wantIssues[i] = true
	}
	gotIssues := make(map[issue]bool)
	gotGauges := make(map[string]float64)
	for name, family := range families {
		if family.GetType() != dto.MetricType_GAUGE {
			t.Fatalf("%s is not a gauge", name)
		}
		for _, metric := range family.Metric {
			labels := make(map[string]string)
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["backup_instance"] != "demo" || len(labels) != len(metric.Label) {
				t.Fatalf("unexpected labels for %s: %v", name, metric.Label)
			}
			value := metric.GetGauge().GetValue()
			if name == "restic_backup_problem" {
				i := issue{labels["pvc_namespace"], labels["pvc"], labels["reason"]}
				if len(labels) != 4 || gotIssues[i] || value != 1 {
					t.Fatalf("unexpected problem: %v", metric)
				}
				gotIssues[i] = true
			} else {
				if _, duplicate := gotGauges[name]; duplicate || len(labels) != 1 {
					t.Fatalf("unexpected sample for %s: %v", name, metric)
				}
				gotGauges[name] = value
			}
		}
	}
	if !maps.Equal(gotGauges, gauges) || !maps.Equal(gotIssues, wantIssues) {
		t.Fatalf("scrape = %v %v, want %v %v", gotGauges, gotIssues, gauges, wantIssues)
	}
}

func claim(ns, name string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Namespace: ns, Name: name, Labels: map[string]string{run.LabelEnabled: "true"}, Annotations: healthy(),
	}}
}

func TestScanAndScrapeLifecycle(t *testing.T) {
	ctx := t.Context()
	now := instant(t, fresh)
	data, other := claim("apps", "data"), claim("other", "data")
	data.Annotations[marker] = `{"reasons":["verification_failed"]}`
	other.Annotations[marker] = `{"reasons":["not_a_metric_label","cleanup_failed"]}`
	client := fake.NewSimpleClientset(data, other)
	p := testPolicy(t)
	list := kube.NewClient(client, nil).ListEnabledPVCs
	blocked := true
	start := func() *Exporter {
		e := New(p, func(ctx context.Context, namespace string) ([]corev1.PersistentVolumeClaim, error) {
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > listTimeout {
				t.Fatal("unbounded list")
			}
			pvcs, err := list(ctx, namespace)
			if blocked {
				return pvcs, errors.New("incomplete scan")
			}
			return pvcs, err
		})
		e.now = func() time.Time { return now }
		return e
	}
	e := start()
	handler := e.Handler()
	scan := func() {
		t.Helper()
		before := len(client.Actions())
		err := e.scan(ctx)
		if (err != nil) != blocked {
			t.Fatalf("blocked = %t, scan error = %v", blocked, err)
		}
		actions := client.Actions()[before:]
		if len(actions) != 1 || !actions[0].Matches("list", "persistentvolumeclaims") || actions[0].GetNamespace() != "" ||
			actions[0].(k8stesting.ListAction).GetListRestrictions().Labels.String() != run.LabelEnabled+"=true" {
			t.Fatalf("unexpected Kubernetes actions: %v", actions)
		}
	}
	scan()
	assertScrape(t, handler, time.Time{}, 0, 0)
	blocked = false
	scan()
	verification := issue{"apps", "data", "verification_failed"}
	invalid := issue{"other", "data", "invalid_state"}
	cleanup := issue{"other", "data", "cleanup_failed"}
	for range 2 {
		assertScrape(t, handler, now, 2, 2, verification, invalid, cleanup)
	}
	if len(client.Actions()) != 2 {
		t.Fatalf("scrapes triggered Kubernetes actions: %v", client.Actions())
	}

	// A fresh process must reconstruct all problems without any prior memory.
	e = start()
	handler = e.Handler()
	assertScrape(t, handler, time.Time{}, 0, 0)
	scan()
	assertScrape(t, handler, now, 2, 2, verification, invalid, cleanup)
	claims := client.CoreV1().PersistentVolumeClaims("apps")
	update := func() {
		t.Helper()
		if _, err := claims.Update(ctx, data, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	delete(data.Labels, run.LabelEnabled)
	update()
	if err := client.CoreV1().PersistentVolumeClaims("other").Delete(ctx, "data", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	previous := now
	now = now.Add(time.Minute)
	blocked = true
	scan()
	assertScrape(t, handler, previous, 2, 2, verification, invalid, cleanup)
	blocked = false
	scan()
	assertScrape(t, handler, now, 0, 0)
	data.Labels[run.LabelEnabled] = "true"
	update()
	scan()
	assertScrape(t, handler, now, 1, 1, verification)
	data.Annotations[marker] = `{"reasons":["retention_failed","verification_failed"]}`
	update()
	scan()
	assertScrape(t, handler, now, 1, 1, verification, issue{"apps", "data", "retention_failed"})
	delete(data.Annotations, marker)
	update()
	scan()
	assertScrape(t, handler, now, 1, 0)
}

func TestSingleNamespaceAllStoredFailures(t *testing.T) {
	data := claim("apps", "data")
	reasons := []run.ProblemReason{
		"pvc_validation_failed", "repository_inspection_failed", "baseline_check_failed", "snapshot_failed",
		"clone_failed", "verification_volume_failed", "repository_setup_failed", "backup_failed",
		"verification_failed", "retention_failed", "prune_failed", "worker_failed", "worker_result_failed",
		"milestone_recording_failed", "cleanup_failed",
	}
	raw, err := (run.BackupProblems{Reasons: reasons, BlockedRun: backupID}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	data.Annotations[marker] = raw
	client := fake.NewSimpleClientset(data, claim("other", "data"))
	e := New(testPolicy(t, "--namespace=apps"), kube.NewClient(client, nil).ListEnabledPVCs)
	now := instant(t, fresh)
	e.now = func() time.Time { return now }
	if err := e.scan(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := client.Actions(); len(got) != 1 || got[0].GetNamespace() != "apps" {
		t.Fatalf("unexpected scope: %v", got)
	}
	var want []issue
	for _, reason := range reasons {
		want = append(want, issue{"apps", "data", string(reason)})
	}
	assertScrape(t, e.Handler(), now, 1, 1, want...)
}

func TestSlowScansAreSerialAndDoNotBlockScrapes(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	listing := make(chan struct{})
	release := make(chan struct{})
	now := instant(t, fresh)
	e := New(testPolicy(t, "--scan-interval=5ms"), func(ctx context.Context, _ string) ([]corev1.PersistentVolumeClaim, error) {
		select {
		case listing <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-release:
			return []corev1.PersistentVolumeClaim{*claim("apps", "data")}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	e.now = func() time.Time { return now }
	h := e.Handler()
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.Run(ctx)
	}()
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(3 * time.Second):
			t.Fatal("scan loop did not advance")
		}
	}
	wait(listing)
	assertScrape(t, h, time.Time{}, 0, 0)
	select {
	case <-listing:
		t.Fatal("second list started before the first completed")
	case <-time.After(3 * e.policy.scanInterval):
	}
	close(release)
	wait(listing)
	assertScrape(t, h, now, 1, 0)
	cancel()
	wait(done)
}
