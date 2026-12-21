// Package testdb gives integration tests a real Postgres database, and a real Redis.
package testdb

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/postgres"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/redisx"
)

// The Compose Postgres (make up). Tests get a database of their own, never the one the API uses.
const (
	adminURL = "postgres://pulsefeed:pulsefeed@localhost:15432/pulsefeed?sslmode=disable&connect_timeout=5"
	testURL  = "postgres://pulsefeed:pulsefeed@localhost:15432/pulsefeed_test?sslmode=disable&connect_timeout=5"
)

// New returns a pool on pulsefeed_test, migrated, with every table empty.
func New(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		t.Fatalf("connect to postgres (did you run make up?): %v", err)
	}
	defer admin.Close(ctx)
	_, err = admin.Exec(ctx, `create database pulsefeed_test`)
	var pgErr *pgconn.PgError
	if err != nil && !(errors.As(err, &pgErr) && pgErr.Code == "42P04") { // duplicate_database
		t.Fatalf("create pulsefeed_test: %v", err)
	}

	if err := postgres.Migrate(testURL); err != nil {
		t.Fatalf("migrate pulsefeed_test: %v", err)
	}
	pool, err := postgres.Connect(ctx, testURL, 0)
	if err != nil {
		t.Fatalf("connect to pulsefeed_test: %v", err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `
		truncate users, posts, follows, jobs, likes, like_deltas, notifications, sessions, drafts, like_outbox
		restart identity`); err != nil {
		t.Fatalf("empty the tables: %v", err)
	}
	return pool
}

// Redis clears only PulseFeed keys in the small test database. The API uses database 0.
func Redis(t *testing.T) *redis.Client {
	t.Helper()
	ctx := context.Background()
	rdb, err := redisx.Connect(ctx, "redis://localhost:16379/1")
	if err != nil {
		t.Fatalf("connect to redis (did you run make up?): %v", err)
	}
	t.Cleanup(func() { rdb.Close() })
	keys, err := rdb.Keys(ctx, "pulsefeed:*").Result()
	if err != nil {
		t.Fatalf("list test keys: %v", err)
	}
	if len(keys) > 0 {
		if err := rdb.Del(ctx, keys...).Err(); err != nil {
			t.Fatalf("clear test keys: %v", err)
		}
	}
	return rdb
}
