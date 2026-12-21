package replica

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
)

func TestWithoutRedis(t *testing.T) {
	primary, spare := &pgxpool.Pool{}, &pgxpool.Pool{}
	r := New(primary, nil, nil)
	r.Wrote(t.Context(), 7)
	if r.For(t.Context(), 7) != primary {
		t.Fatal("read without replica left the primary")
	}
	r = New(primary, spare, nil)
	r.usable.Store(true)
	if r.For(t.Context(), 7) != primary || r.For(t.Context(), 0) != spare {
		t.Fatal("only anonymous reads can use the replica without Redis")
	}
}

type markHook func(context.Context, redis.Cmder) error

func (h markHook) DialHook(next redis.DialHook) redis.DialHook     { return next }
func (h markHook) ProcessHook(redis.ProcessHook) redis.ProcessHook { return redis.ProcessHook(h) }
func (h markHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestMarkTimeout(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{})
	defer rdb.Close()
	var calls []string
	rdb.AddHook(markHook(func(ctx context.Context, cmd redis.Cmder) error {
		calls = append(calls, cmd.Name())
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 250*time.Millisecond {
			t.Errorf("%s missing short deadline", cmd.Name())
		}
		return context.DeadlineExceeded
	}))
	primary, spare := &pgxpool.Pool{}, &pgxpool.Pool{}
	r := New(primary, spare, rdb)
	r.usable.Store(true)
	r.Wrote(t.Context(), 7)
	if r.For(t.Context(), 7) != primary {
		t.Fatal("Redis timeout did not send read to primary")
	}
	if len(calls) != 2 || calls[0] != "set" || calls[1] != "exists" {
		t.Fatalf("unexpected Redis calls %v", calls)
	}
}

// Two pools on the one test database stand in for the primary and the replica.
// What matters is which of the two a read gets.
func TestFor(t *testing.T) {
	ctx := context.Background()
	primary, spare, rdb := testdb.New(t), testdb.New(t), testdb.Redis(t)
	r := New(primary, spare, rdb)
	r.usable.Store(true)
	for _, step := range []struct {
		name string
		do   func()
		user int64
		want *pgxpool.Pool
	}{
		{"nobody reads the replica", func() {}, 0, spare},
		{"so does a user who wrote nothing", func() {}, 7, spare},
		{"a user who just wrote reads the primary", func() { r.Wrote(ctx, 7) }, 7, primary},
		{"everybody else still reads the replica", func() {}, 8, spare},
		{"a replica that is behind is read by nobody", func() { r.usable.Store(false) }, 8, primary},
	} {
		step.do()
		if got := r.For(ctx, step.user); got != step.want {
			t.Errorf("%s: got the wrong pool", step.name)
		}
	}
}

// A database that is not a replica is never taken for one.
func TestCheck(t *testing.T) {
	primary := testdb.New(t)
	r := New(primary, primary, nil)
	r.usable.Store(true)
	r.check(context.Background())
	if r.usable.Load() {
		t.Error("the primary was taken for a replica")
	}
}
