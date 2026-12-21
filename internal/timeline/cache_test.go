package timeline

import (
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
)

func TestConcurrentColdRead(t *testing.T) {
	db, rdb := testdb.New(t), testdb.Redis(t)
	ctx := t.Context()
	if _, err := db.Exec(ctx, `insert into users(handle,token_hash) values ('reader','a'),('writer','b');
 insert into follows(follower_id,followee_id) values(1,2);
 insert into posts(user_id,body) select 2, 'post' from generate_series(1,5)`); err != nil {
		t.Fatal(err)
	}
	a, b := New(db, rdb, 100), New(db, rdb, 100)
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for i := range 32 {
		s := []*Store{a, b}[i%2]
		wg.Go(func() {
			<-gate
			ids, err := s.Page(ctx, 1, math.MaxInt64, 3)
			if err != nil || !slices.Equal(ids, []int64{5, 4, 3}) {
				t.Errorf("ids=%v err=%v", ids, err)
			}
		})
	}
	close(gate)
	wg.Wait()
	if n := a.Rebuilds.Load() + b.Rebuilds.Load(); n != 1 {
		t.Fatalf("got %d rebuilds, want one", n)
	}
	k := keys(1)
	for _, item := range k {
		if life := rdb.TTL(ctx, item).Val(); life < ttl-13*time.Hour || life > ttl {
			t.Fatalf("unexpected ttl %v", life)
		}
	}
	// Redis retained its keys while the worker lost its connection. A failed
	// fanout must invalidate the old snapshot even before a retry arrives.
	disconnected := redis.NewClient(rdb.Options())
	if err := disconnected.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "insert into posts(user_id,body) values(2,'six')"); err != nil {
		t.Fatal(err)
	}
	if err := New(db, disconnected, 100).Push(ctx, 2, 6); err == nil {
		t.Fatal("expected fanout error")
	}
	if got, err := a.Page(ctx, 1, math.MaxInt64, 2); err != nil || !slices.Equal(got, []int64{6, 5}) {
		t.Fatalf("lost post after reconnect: %v %v", got, err)
	}
	// A lost DEL, e.g. Redis was down during unfollow. Old IDs still exist.
	if _, err := db.Exec(ctx, `delete from follows; update users set feed_revision=nextval('feed_revision_seq') where id=1`); err != nil {
		t.Fatal(err)
	}
	ids, err := a.Page(ctx, 1, math.MaxInt64, 3)
	if err != nil || len(ids) > 0 {
		t.Fatalf("stale result: ids=%v err=%v", ids, err)
	}
	// Rebuild after eviction, then verify that a closed Redis client falls back to the primary.
	if err := rdb.Del(ctx, k[0]).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Page(ctx, 1, math.MaxInt64, 3); err != nil || a.Rebuilds.Load()+b.Rebuilds.Load() != 4 {
		t.Fatalf("eviction: %v", err)
	}
	if err := rdb.Close(); err != nil {
		t.Fatal(err)
	}
	ids, err = b.Page(ctx, 1, math.MaxInt64, 3)
	if err != nil || len(ids) > 0 || b.Fallbacks.Load() == 0 {
		t.Fatalf("fallback: %v %v", ids, err)
	}
}

func TestLateBuilderAndPush(t *testing.T) {
	r := testdb.Redis(t)
	ctx := t.Context()
	k := keys(1)
	for i := 1; i <= 2; i++ {
		v := strconv.Itoa(i)
		if won, err := beginBuild.Run(ctx, r, k, v, v+":nonce", 3000).Int(); err != nil || won != 1 {
			t.Fatalf("claim %d: %v %v", i, won, err)
		}
	}
	if err := add.Run(ctx, r, k, 7, Max, 2).Err(); err != nil {
		t.Fatal(err)
	}
	if err := add.Run(ctx, r, k, 8, Max, 1).Err(); err != nil {
		t.Fatal(err)
	}
	if ids, err := readPage.Run(ctx, r, k, 2, "(99", 3).Int64Slice(); err != nil || len(ids) != 0 {
		t.Fatalf("partial snapshot %v: %v", ids, err)
	}
	if ok, err := finishBuild.Run(ctx, r, k, "2:nonce", 2, 60000, Max, 4, 5, 6).Int(); err != nil || ok != 1 {
		t.Fatalf("new snapshot: %v %v", ok, err)
	}
	if ok, err := finishBuild.Run(ctx, r, k, "1:nonce", 1, 60000, Max, 9).Int(); err != nil || ok != 0 {
		t.Fatalf("late snapshot: %v %v", ok, err)
	}
	if ids, err := readPage.Run(ctx, r, k, 2, "(99", 4).Int64Slice(); err != nil || !slices.Equal(ids, []int64{7, 6, 5, 4}) {
		t.Fatalf("stale push or lost concurrent post: %v %v", ids, err)
	}
}
