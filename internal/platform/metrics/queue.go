package metrics

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"
)

// A Queue reads how much work is waiting, from Postgres, when Prometheus asks.
type Queue struct {
	// Set CacheTTL before registration. Zero only shares overlapping reads.
	CacheTTL time.Duration

	read    func() (queueSnapshot, error)
	flight  singleflight.Group
	cached  queueSnapshot
	expires time.Time

	jobs   *prometheus.Desc
	oldest *prometheus.Desc
	deltas *prometheus.Desc
	outbox *prometheus.Desc
}

type queueSnapshot struct {
	waiting, running, dead, oldest, deltas, outbox float64
}

func NewQueue(db *pgxpool.Pool) *Queue {
	return &Queue{
		read:   func() (queueSnapshot, error) { return readQueue(db) },
		jobs:   prometheus.NewDesc("pulsefeed_queue_jobs", "Jobs in the queue.", []string{"status"}, nil),
		oldest: prometheus.NewDesc("pulsefeed_queue_oldest_seconds", "The oldest job's wait.", nil, nil),
		deltas: prometheus.NewDesc("pulsefeed_like_deltas", "Likes not yet in a post's count.", nil, nil),
		outbox: prometheus.NewDesc("pulsefeed_outbox_pending", "Outbox events not yet processed.", nil, nil),
	}
}

func (q *Queue) Describe(ch chan<- *prometheus.Desc) {
	ch <- q.jobs
	ch <- q.oldest
	ch <- q.deltas
	ch <- q.outbox
}

func readQueue(db *pgxpool.Pool) (queueSnapshot, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var s queueSnapshot
	err := db.QueryRow(ctx, `
		select count(*) filter (where status = 'waiting'),
			count(*) filter (where status = 'running'),
			count(*) filter (where status = 'dead'),
			coalesce(extract(epoch from now() - min(created_at) filter (where status <> 'dead')), 0),
			(select count(*) from like_deltas),
			(select count(*) from like_outbox where processed_at is null)
		from jobs`).Scan(&s.waiting, &s.running, &s.dead, &s.oldest, &s.deltas, &s.outbox)
	return s, err
}

func (q *Queue) Collect(ch chan<- prometheus.Metric) {
	// Only the singleflight callback accesses the cache. Collectors get a copy.
	v, err, _ := q.flight.Do("queue", func() (any, error) {
		if q.CacheTTL > 0 && time.Now().Before(q.expires) {
			return q.cached, nil
		}
		s, err := q.read()
		if err == nil && q.CacheTTL > 0 {
			q.cached = s
			q.expires = time.Now().Add(q.CacheTTL)
		}
		return s, err
	})
	if err != nil {
		slog.Error("the queue was not measured", "error", err)
		return
	}
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	s := v.(queueSnapshot)
	gauge(q.jobs, s.waiting, "waiting")
	gauge(q.jobs, s.running, "running")
	gauge(q.jobs, s.dead, "dead")
	gauge(q.oldest, s.oldest)
	gauge(q.deltas, s.deltas)
	gauge(q.outbox, s.outbox)
}
