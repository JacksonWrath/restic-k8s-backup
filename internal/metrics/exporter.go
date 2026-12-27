package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	corev1 "k8s.io/api/core/v1"
)

const listTimeout = 30 * time.Second

var (
	enabled          = prometheus.NewDesc("restic_backup_enabled_pvcs", "Enabled PVCs in scope.", []string{"backup_instance"}, nil)
	unhealthy        = prometheus.NewDesc("restic_backup_unhealthy_pvcs", "Enabled PVCs with one or more problems.", []string{"backup_instance"}, nil)
	lastScan         = prometheus.NewDesc("restic_backup_last_scan_timestamp_seconds", "Unix time of the last complete scan, or zero before the first success.", []string{"backup_instance"}, nil)
	problem          = prometheus.NewDesc("restic_backup_problem", "Unresolved backup problem on an enabled PVC.", []string{"backup_instance", "pvc_namespace", "pvc", "reason"}, nil)
	verifiedCapacity = prometheus.NewDesc("restic_backup_verified_capacity_bytes", "Bound capacity of the successful larger verification target while its warning remains.", []string{"backup_instance", "pvc_namespace", "pvc"}, nil)
)

type snapshot []prometheus.Metric

type Exporter struct {
	policy  Policy
	list    func(context.Context, string) ([]corev1.PersistentVolumeClaim, error)
	now     func() time.Time
	current atomic.Pointer[snapshot]
}

func New(policy Policy, list func(context.Context, string) ([]corev1.PersistentVolumeClaim, error)) *Exporter {
	e := &Exporter{policy: policy, list: list, now: time.Now}
	e.current.Store(&snapshot{prometheus.MustNewConstMetric(lastScan, prometheus.GaugeValue, 0, policy.backup.ClusterName)})
	return e
}

// Run scans serially. A slow list can delay the next tick but never overlaps it.
func (e *Exporter) Run(ctx context.Context) {
	ticker := time.NewTicker(e.policy.scanInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := e.scan(ctx); err != nil && ctx.Err() == nil {
			slog.Error("PVC scan failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (e *Exporter) scan(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	claims, err := e.list(ctx, e.policy.backup.Namespace)
	if err != nil {
		return err
	}
	now := e.now()
	instance := e.policy.backup.ClusterName
	next := snapshot{prometheus.MustNewConstMetric(enabled, prometheus.GaugeValue, float64(len(claims)), instance)}
	count := 0
	for i := range claims {
		claim := &claims[i]
		reasons := e.policy.problems(claim.Annotations, now)
		if verified := capacityProblems(claim.Annotations, reasons); verified > 0 {
			next = append(next, prometheus.MustNewConstMetric(verifiedCapacity, prometheus.GaugeValue, float64(verified), instance, claim.Namespace, claim.Name))
		}
		if len(reasons) > 0 {
			count++
		}
		for reason := range reasons {
			next = append(next, prometheus.MustNewConstMetric(problem, prometheus.GaugeValue, 1, instance, claim.Namespace, claim.Name, reason))
		}
	}
	next = append(next,
		prometheus.MustNewConstMetric(unhealthy, prometheus.GaugeValue, float64(count), instance),
		prometheus.MustNewConstMetric(lastScan, prometheus.GaugeValue, float64(e.now().Unix()), instance),
	)
	e.current.Store(&next)
	return nil
}

func (e *Exporter) Handler() http.Handler {
	registry := prometheus.NewRegistry()
	registry.MustRegister(e)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	return mux
}

func (*Exporter) Describe(ch chan<- *prometheus.Desc) {
	ch <- enabled
	ch <- unhealthy
	ch <- lastScan
	ch <- problem
	ch <- verifiedCapacity
}

func (e *Exporter) Collect(ch chan<- prometheus.Metric) {
	for _, metric := range *e.current.Load() {
		ch <- metric
	}
}
