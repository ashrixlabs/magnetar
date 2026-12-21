package metrics

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/background/cleanup"
	"github.com/ashrixlabs/magnetar/internal/background/reconciliation"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"github.com/ashrixlabs/magnetar/internal/ingestion/uploadcommit"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Label values are a closed set: unbounded labels (session id, path, sha) would
// create unbounded series. Add new values here, not at call sites.
var (
	rejectionReasons = []string{"upload_capacity", "session_busy", "staging_quota", "finalization_queue", "promotion_queue"}
	promotionResults = []string{"success", "retry", "rejected", "cancelled"}
	promotionCodes   = []string{"", uploadcommit.CodeInvalidSession, uploadcommit.CodeStagingMissing,
		uploadcommit.CodeStagingSizeMismatch, uploadcommit.CodeStagingHashMismatch,
		uploadcommit.CodePromotionConflict, uploadcommit.CodeObjectIntegrityConflict,
		uploadcommit.CodePromotionFailed, uploadcommit.CodePromotionPanic}
	issueKinds = []reconciliation.IssueKind{reconciliation.IssueMissingObject,
		reconciliation.IssueObjectSizeMismatch, reconciliation.IssueObjectHashMismatch,
		reconciliation.IssueOrphanObject}
)

type Metrics struct {
	Registry *prometheus.Registry
	f        promauto.Factory

	rejections    *prometheus.CounterVec
	chunkBytes    prometheus.Counter
	promotions    *prometheus.CounterVec
	promotionTime prometheus.Histogram

	cleanupPasses   *prometheus.CounterVec
	cleanupExpired  prometheus.Counter
	cleanupRemoved  prometheus.Counter
	cleanupReleased prometheus.Counter
	cleanupFailures prometheus.Counter

	reconcileRuns    *prometheus.CounterVec
	reconcileTime    prometheus.Histogram
	reconcileObjects *prometheus.GaugeVec
	reconcileIssues  *prometheus.GaugeVec

	heartbeat *prometheus.GaugeVec

	httpInFlight prometheus.Gauge
	httpRequests *prometheus.CounterVec
	httpDuration *prometheus.HistogramVec

	mu          sync.Mutex
	pendingKind map[string]int // issues seen during the CURRENT reconciliation run
}

// New builds a private registry. Never use the default global one: tests start
// many servers in one process and a second registration panics.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), // process_open_fds etc.
	)
	f := promauto.With(reg)
	m := &Metrics{Registry: reg, f: f, pendingKind: map[string]int{}}

	m.rejections = f.NewCounterVec(prometheus.CounterOpts{
		Name: "magnetar_admission_rejections_total",
		Help: "Requests rejected by admission control, by reason."}, []string{"reason"})
	m.chunkBytes = f.NewCounter(prometheus.CounterOpts{
		Name: "magnetar_chunk_bytes_total", Help: "Chunk bytes durably accepted."})
	m.promotions = f.NewCounterVec(prometheus.CounterOpts{
		Name: "magnetar_promotions_total", Help: "Promotion attempts by result and error code."},
		[]string{"result", "code"})
	m.promotionTime = f.NewHistogram(prometheus.HistogramOpts{
		Name: "magnetar_promotion_duration_seconds", Help: "Time to promote one staged upload.",
		Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120}})

	m.cleanupPasses = f.NewCounterVec(prometheus.CounterOpts{
		Name: "magnetar_cleanup_passes_total", Help: "Cleanup passes by result."}, []string{"result"})
	m.cleanupExpired = f.NewCounter(prometheus.CounterOpts{
		Name: "magnetar_cleanup_expired_sessions_total", Help: "Upload sessions expired."})
	m.cleanupRemoved = f.NewCounter(prometheus.CounterOpts{
		Name: "magnetar_cleanup_removed_files_total", Help: "Staging files removed."})
	m.cleanupReleased = f.NewCounter(prometheus.CounterOpts{
		Name: "magnetar_cleanup_released_bytes_total", Help: "Staging bytes freed by cleanup."})
	m.cleanupFailures = f.NewCounter(prometheus.CounterOpts{
		Name: "magnetar_cleanup_failures_total", Help: "Per-session cleanup failures (retried next pass)."})

	m.reconcileRuns = f.NewCounterVec(prometheus.CounterOpts{
		Name: "magnetar_reconciliation_runs_total", Help: "Reconciliation runs by result."}, []string{"result"})
	m.reconcileTime = f.NewHistogram(prometheus.HistogramOpts{
		Name: "magnetar_reconciliation_duration_seconds", Help: "Reconciliation run time.",
		Buckets: prometheus.ExponentialBuckets(0.1, 2, 12)})
	m.reconcileObjects = f.NewGaugeVec(prometheus.GaugeOpts{
		Name: "magnetar_reconciliation_objects_scanned", Help: "Objects scanned in the last successful run."},
		[]string{"side"})
	m.reconcileIssues = f.NewGaugeVec(prometheus.GaugeOpts{
		// A GAUGE: the same issue is re-reported every run, so a counter would
		// just count runs.
		Name: "magnetar_reconciliation_issues", Help: "Issues found in the last successful run, by kind."},
		[]string{"kind"})

	m.heartbeat = f.NewGaugeVec(prometheus.GaugeOpts{
		Name: "magnetar_worker_last_success_timestamp_seconds",
		Help: "Unix time of the last fully successful pass of a periodic worker."}, []string{"worker"})
	m.httpInFlight = f.NewGauge(prometheus.GaugeOpts{
		Name: "magnetar_http_in_flight", Help: "HTTP requests currently being handled."})
	m.httpRequests = f.NewCounterVec(prometheus.CounterOpts{
		Name: "magnetar_http_requests_total", Help: "HTTP requests completed by route and status."},
		[]string{"route", "status"})
	m.httpDuration = f.NewHistogramVec(prometheus.HistogramOpts{
		Name: "magnetar_http_request_duration_seconds", Help: "HTTP request duration."},
		[]string{"route"})

	// Create every series at zero so rate() and absent() alerts work before the first event.
	for _, r := range rejectionReasons {
		m.rejections.WithLabelValues(r)
	}
	for _, r := range promotionResults {
		for _, c := range promotionCodes {
			m.promotions.WithLabelValues(r, c)
		}
	}
	for _, r := range []string{"ok", "error"} {
		m.cleanupPasses.WithLabelValues(r)
		m.reconcileRuns.WithLabelValues(r)
	}
	for _, k := range issueKinds {
		m.reconcileIssues.WithLabelValues(string(k))
	}
	for _, s := range []string{"database", "s3"} {
		m.reconcileObjects.WithLabelValues(s)
	}
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{Registry: m.Registry})
}

// RegisterStagingQuota exposes quota usage, read at scrape time. Call once.
func (m *Metrics) RegisterStagingQuota(q interface {
	Snapshot() (used, available int64)
}) {
	m.f.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "magnetar_staging_quota_used_bytes", Help: "Staging bytes accounted against the quota."},
		func() float64 { used, _ := q.Snapshot(); return float64(used) })
	m.f.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "magnetar_staging_quota_available_bytes", Help: "Staging bytes still available."},
		func() float64 { _, avail := q.Snapshot(); return float64(avail) })
}

func (m *Metrics) RecordRejection(err error) {
	switch {
	case errors.Is(err, backpressure.ErrUploadSessionBusy):
		m.rejections.WithLabelValues("session_busy").Inc()
	case errors.Is(err, backpressure.ErrStagingQuotaExceeded):
		m.rejections.WithLabelValues("staging_quota").Inc()
	case errors.Is(err, ingestion.ErrFinalizationBackpressure):
		m.rejections.WithLabelValues("finalization_queue").Inc()
	case errors.Is(err, ingestion.ErrPromotionQueueFull):
		m.rejections.WithLabelValues("promotion_queue").Inc()
	case errors.Is(err, backpressure.ErrUploadBackpressure):
		m.rejections.WithLabelValues("upload_capacity").Inc() // global, per-agent and staging-IO slots share one sentinel
	}
}

func (m *Metrics) ChunkAccepted(bytes int64) { m.chunkBytes.Add(float64(bytes)) }

func (m *Metrics) CleanupObserver() cleanup.Observer { return cleanupObserver{m} }

type cleanupObserver struct{ m *Metrics }

func (o cleanupObserver) PassFinished(s cleanup.PassStats) {
	m := o.m
	m.cleanupExpired.Add(float64(s.Expired))
	m.cleanupRemoved.Add(float64(s.Removed))
	m.cleanupReleased.Add(float64(s.ReleasedBytes))
	m.cleanupFailures.Add(float64(s.Failures))
	if s.Err != nil {
		m.cleanupPasses.WithLabelValues("error").Inc()
		return
	}
	m.cleanupPasses.WithLabelValues("ok").Inc()
	if s.Failures == 0 {
		m.heartbeat.WithLabelValues("cleanup").SetToCurrentTime()
	}
}

// ---------- reconciliation ----------

// ReconciliationReporter counts issues per run and forwards each to next (the logger reporter).
func (m *Metrics) ReconciliationReporter(next reconciliation.Reporter) reconciliation.Reporter {
	return &issueReporter{m: m, next: next}
}

type issueReporter struct {
	m    *Metrics
	next reconciliation.Reporter
}

func (r *issueReporter) Report(ctx context.Context, i reconciliation.Issue) error {
	r.m.mu.Lock()
	r.m.pendingKind[string(i.Kind)]++
	r.m.mu.Unlock()
	if r.next == nil {
		return nil
	}
	return r.next.Report(ctx, i)
}

func (m *Metrics) ReconciliationObserver() reconciliation.RunObserver { return reconcileObserver{m} }

type reconcileObserver struct{ m *Metrics }

func (o reconcileObserver) RunFinished(res reconciliation.Result, took time.Duration, err error) {
	m := o.m
	m.mu.Lock()
	seen := m.pendingKind // take this run's counts and start the next run clean
	m.pendingKind = map[string]int{}
	m.mu.Unlock()

	m.reconcileTime.Observe(took.Seconds())
	if err != nil { // keep the last successful run's gauges
		m.reconcileRuns.WithLabelValues("error").Inc()
		return
	}
	m.reconcileRuns.WithLabelValues("ok").Inc()
	m.reconcileObjects.WithLabelValues("database").Set(float64(res.DatabaseObjectsScanned))
	m.reconcileObjects.WithLabelValues("s3").Set(float64(res.S3ObjectsScanned))
	for _, k := range issueKinds {
		m.reconcileIssues.WithLabelValues(string(k)).Set(float64(seen[string(k)]))
	}
	m.heartbeat.WithLabelValues("reconciliation").SetToCurrentTime()
}

// ---------- commit observer ----------

func (m *Metrics) CommitObserver() uploadcommit.CommitObserver { return commitObserver{m} }

type commitObserver struct{ m *Metrics }

func (o commitObserver) CommitFinished(result, code string, took time.Duration) {
	o.m.promotions.WithLabelValues(result, code).Inc()
	o.m.promotionTime.Observe(took.Seconds())
}

// ---------- test helper ----------

// Value returns one gathered sample (counter, gauge or histogram count).
func (m *Metrics) Value(name string, labels map[string]string) (float64, bool) {
	families, err := m.Registry.Gather()
	if err != nil {
		return 0, false
	}
	for _, fam := range families {
		if fam.GetName() != name {
			continue
		}
	next:
		for _, metric := range fam.GetMetric() {
			for _, lp := range metric.GetLabel() {
				if want, ok := labels[lp.GetName()]; ok && want != lp.GetValue() {
					continue next
				}
			}
			switch {
			case metric.GetCounter() != nil:
				return metric.GetCounter().GetValue(), true
			case metric.GetGauge() != nil:
				return metric.GetGauge().GetValue(), true
			case metric.GetHistogram() != nil:
				return float64(metric.GetHistogram().GetSampleCount()), true
			}
		}
	}
	return 0, false
}

func (m *Metrics) HTTPStart() { m.httpInFlight.Inc() }

func (m *Metrics) HTTPDone(route string, status int, took time.Duration) {
	m.httpInFlight.Dec()
	m.httpRequests.WithLabelValues(route, strconv.Itoa(status)).Inc()
	m.httpDuration.WithLabelValues(route).Observe(took.Seconds())
}
