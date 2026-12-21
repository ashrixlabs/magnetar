package reconciliation

// import (
// 	"context"
// 	"sync"
// 	"time"
// )

// // MetricsSnapshot is a point-in-time copy of reconciliation metrics.
// type MetricsSnapshot struct {
// 	RunsTotal              uint64
// 	RunErrorsTotal         uint64
// 	LastRunUnixSeconds     int64
// 	DatabaseObjectsScanned int
// 	S3ObjectsScanned       int
// 	IssuesFound            int
// 	IssuesByKind           map[IssueKind]uint64
// }

// // Metrics records storage reconciliation runs and reported issues in a
// // concurrency-safe manner, and implements Reporter.
// type Metrics struct {
// 	mu                     sync.RWMutex
// 	runsTotal              uint64
// 	runErrorsTotal         uint64
// 	lastRunAt              time.Time
// 	databaseObjectsScanned int
// 	s3ObjectsScanned       int
// 	issuesFound            int
// 	issuesByKind           map[IssueKind]uint64
// }

// func NewMetrics() *Metrics {
// 	return &Metrics{
// 		issuesByKind: map[IssueKind]uint64{
// 			IssueMissingObject:      0,
// 			IssueInvalidObjectKey:   0,
// 			IssueObjectSizeMismatch: 0,
// 			IssueObjectHashMismatch: 0,
// 			IssueObjectKeyMismatch:  0,
// 			IssueOrphanObject:       0,
// 		},
// 	}
// }

// // Report implements Reporter by incrementing the counter for issue.Kind.
// func (m *Metrics) Report(ctx context.Context, issue Issue) error {
// 	if err := ctx.Err(); err != nil {
// 		return err
// 	}
// 	m.mu.Lock()
// 	m.issuesByKind[issue.Kind]++
// 	m.mu.Unlock()
// 	return nil
// }

// // RecordRun records the outcome of a single reconciliation pass.
// func (m *Metrics) RecordRun(result Result, err error, at time.Time) {
// 	m.mu.Lock()
// 	defer m.mu.Unlock()

// 	m.runsTotal++
// 	m.lastRunAt = at.UTC()
// 	if err != nil {
// 		m.runErrorsTotal++
// 		return
// 	}
// 	m.databaseObjectsScanned = result.DatabaseObjectsScanned
// 	m.s3ObjectsScanned = result.S3ObjectsScanned
// 	m.issuesFound = result.IssuesFound
// }

// // Snapshot returns a copy of the current reconciliation metrics.
// func (m *Metrics) Snapshot() MetricsSnapshot {
// 	m.mu.RLock()
// 	defer m.mu.RUnlock()

// 	byKind := make(map[IssueKind]uint64, len(m.issuesByKind))
// 	for k, v := range m.issuesByKind {
// 		byKind[k] = v
// 	}

// 	var lastRun int64
// 	if !m.lastRunAt.IsZero() {
// 		lastRun = m.lastRunAt.Unix()
// 	}

// 	return MetricsSnapshot{
// 		RunsTotal:              m.runsTotal,
// 		RunErrorsTotal:         m.runErrorsTotal,
// 		LastRunUnixSeconds:     lastRun,
// 		DatabaseObjectsScanned: m.databaseObjectsScanned,
// 		S3ObjectsScanned:       m.s3ObjectsScanned,
// 		IssuesFound:            m.issuesFound,
// 		IssuesByKind:           byKind,
// 	}
// }

// // MultiReporter fans out reconciliation issues to multiple Reporters.
// type MultiReporter struct {
// 	reporters []Reporter
// }

// func NewMultiReporter(reporters ...Reporter) *MultiReporter {
// 	filtered := make([]Reporter, 0, len(reporters))
// 	for _, r := range reporters {
// 		if r != nil {
// 			filtered = append(filtered, r)
// 		}
// 	}
// 	return &MultiReporter{reporters: filtered}
// }

// func (m *MultiReporter) Report(ctx context.Context, issue Issue) error {
// 	for _, r := range m.reporters {
// 		if err := r.Report(ctx, issue); err != nil {
// 			return err
// 		}
// 	}
// 	return nil
// }
