package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/jobs"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/likes"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/notify"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/outbox"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/health"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/metrics"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/postgres"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/redisx"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/tracing"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/timeline"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/users"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	private := cmp.Or(os.Getenv("PRIVATE_ADDR"), ":19101")
	if len(os.Args) > 1 && os.Args[1] == "ready" {
		if err := health.Probe(private); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if err := run(private); err != nil {
		slog.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

func run(private string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	closeTraces, err := tracing.Setup(ctx, "pulsefeed-worker")
	if err != nil {
		return err
	}
	defer closeTraces()

	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is not set")
	}
	workers, err := strconv.Atoi(cmp.Or(os.Getenv("WORKERS"), "4"))
	if err != nil || workers < 1 {
		return fmt.Errorf("WORKERS: %q is not a number of workers", os.Getenv("WORKERS"))
	}
	pool, err := postgres.Connect(ctx, url, workers+2)
	if err != nil {
		return fmt.Errorf("connect to postgres: %w", err)
	}
	defer pool.Close()
	reg := metrics.New()
	metrics.Pool(reg, pool)

	rdb, err := redisx.Connect(ctx, os.Getenv("REDIS_URL"))
	if err != nil {
		return fmt.Errorf("connect to redis: %w", err)
	}
	defer rdb.Close()
	metrics.Redis(reg, rdb)
	big, err := strconv.Atoi(cmp.Or(os.Getenv("BIG_ACCOUNT"), "1000"))
	if err != nil {
		return fmt.Errorf("BIG_ACCOUNT: %w", err)
	}
	timelines := timeline.New(pool, rdb, big)
	timeout, err := time.ParseDuration(cmp.Or(os.Getenv("JOB_TIMEOUT"), "1m"))
	if err != nil {
		return fmt.Errorf("JOB_TIMEOUT: %w", err)
	}
	grace, err := time.ParseDuration(cmp.Or(os.Getenv("JOB_GRACE"), "20s"))
	if err != nil {
		return fmt.Errorf("JOB_GRACE: %w", err)
	}

	w := jobs.NewWorker(pool)
	w.Ended = metrics.Jobs(reg)
	w.Handle(timeline.FanOut, timelines.RunFanOut)
	n := notify.New(pool, rdb)
	w.Handle(notify.Like, n.RunLike)
	var background sync.WaitGroup
	if url := os.Getenv("RABBITMQ_URL"); url != "" {
		background.Go(func() { outbox.Run(ctx, pool, n, url) })
	}
	background.Go(func() { likes.FoldEvery(ctx, pool, time.Second) })
	background.Go(func() { prune(ctx, pool) })
	hl := health.New(pool.Ping)
	background.Go(func() {
		if err := metrics.Serve(ctx, private, reg, hl.Routes); err != nil {
			slog.Error("the private port is closed", "error", err)
			stop()
		}
	})
	slog.Info("working", "workers", workers, "connections", pool.Config().MaxConns, "private", private)
	w.Run(ctx, workers, time.Second, timeout, grace)
	slog.Info("shutting down")
	stop()
	background.Wait()
	return nil
}

func prune(ctx context.Context, pool *pgxpool.Pool) {
	tick := time.NewTicker(5 * time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if _, err := users.PruneExpiredSessions(ctx, pool, 1000); err != nil && ctx.Err() == nil {
				slog.Warn("prune expired sessions", "error", err)
			}
			if ctx.Err() != nil {
				return
			}
			if _, err := outbox.PruneProcessed(ctx, pool, 7*24*time.Hour, 1000); err != nil && ctx.Err() == nil {
				slog.Warn("prune processed outbox events", "error", err)
			}
		}
	}
}
