// Package timeline keeps a ready-made home feed for every reader in Redis:
// a sorted set of post ids, written when somebody they follow posts.
package timeline

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/live"
)

// Max is how many posts one timeline keeps.
const Max = 800

// ttl is how long a timeline lives. After that, the next read builds a fresh one.
const ttl = 7 * 24 * time.Hour

type Store struct {
	builds                            singleflight.Group
	Hits, Misses, Rebuilds, Fallbacks atomic.Int64
	db                                *pgxpool.Pool
	rdb                               *redis.Client
	big                               int // followers that make an account big: its posts are pulled, not pushed
}

func New(db *pgxpool.Pool, rdb *redis.Client, big int) *Store {
	return &Store{db: db, rdb: rdb, big: big}
}

// key is where a reader's timeline lives in Redis.
func key(user int64) string {
	return "pulsefeed:timeline:" + strconv.FormatInt(user, 10)
}

// add puts a post into a timeline that exists. A reader without one gets none.
var add = redis.NewScript(`
local state = redis.call('GET', KEYS[2])
if not state or string.match(state, '^%d+') ~= ARGV[3] or redis.call('EXISTS', KEYS[1]) == 0 then
	return 0
end
redis.call('ZADD', KEYS[1], ARGV[1], ARGV[1])
return redis.call('ZREMRANGEBYRANK', KEYS[1], 1, -ARGV[2] - 1)`)

const pushBatchSize = 500

type follower struct{ ID, Revision int64 }

// Push notifies followers of a post and updates timelines for small authors.
func (s *Store) Push(ctx context.Context, author, post int64) error {
	var count int
	err := s.db.QueryRow(ctx, "select followers_count from users where id = $1", author).Scan(&count)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	news := live.Event{Kind: "post", Data: fmt.Appendf(nil, `{"post_id":%d}`, post)}
	if count >= s.big {
		return s.notifyFollowers(ctx, author, news)
	}

	rows, _ := s.db.Query(ctx, `
		select f.follower_id, reader.feed_revision
		from follows f join users reader on reader.id = f.follower_id
		where f.followee_id = $1
		order by f.follower_id`, author)
	followers, err := pgx.CollectRows(rows, pgx.RowToStructByPos[follower])
	if err != nil || len(followers) == 0 {
		return err
	}
	if err := add.Load(ctx, s.rdb).Err(); err != nil {
		return s.invalidate(ctx, followers, err)
	}
	for len(followers) > 0 {
		batch := followers[:min(pushBatchSize, len(followers))]
		pipe := s.rdb.Pipeline()
		for _, f := range batch {
			add.EvalSha(ctx, pipe, keys(f.ID), post, Max, f.Revision)
			live.Publish(ctx, pipe, f.ID, news)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return s.invalidate(ctx, followers, err)
		}
		followers = followers[len(batch):]
	}
	return nil
}

// A failed pipeline may have applied only some writes. Invalidate that batch
// and all pending batches, releasing row locks between updates.
func (s *Store) invalidate(ctx context.Context, pending []follower, cause error) error {
	for batch := range slices.Chunk(pending, pushBatchSize) {
		ids := make([]int64, len(batch))
		for i, f := range batch {
			ids[i] = f.ID
		}
		repair, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_, err := s.db.Exec(repair, "update users set feed_revision=nextval('feed_revision_seq') where id=any($1)", ids)
		cancel()
		if err != nil {
			cause = errors.Join(cause, err)
		}
	}
	return cause
}

// Big authors' posts are pulled on read. A missed live event needs no repair.
func (s *Store) notifyFollowers(ctx context.Context, author int64, news live.Event) error {
	var after int64
	for {
		rows, _ := s.db.Query(ctx, `
			select follower_id from follows
			where followee_id = $1 and follower_id > $2
			order by follower_id limit $3`, author, after, pushBatchSize)
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil || len(ids) == 0 {
			return err
		}
		pipe := s.rdb.Pipeline()
		for _, id := range ids {
			live.Publish(ctx, pipe, id, news)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			slog.Warn("failed to publish live post", "author", author, "followers", len(ids), "err", err)
		}
		if len(ids) < pushBatchSize {
			return nil
		}
		after = ids[len(ids)-1]
	}
}

// FanOut is the kind of job that pushes one post to its author's followers.
const FanOut = "fanout"

// FanOutArgs is that job's payload.
type FanOutArgs struct {
	Author int64 `json:"author"`
	Post   int64 `json:"post"`
}

// RunFanOut handles a FanOut job: it pushes the post in the payload.
func (s *Store) RunFanOut(ctx context.Context, payload []byte) error {
	var a FanOutArgs
	if err := json.Unmarshal(payload, &a); err != nil {
		return err
	}
	return s.Push(ctx, a.Author, a.Post)
}

// Page returns up to n post ids below cursor from a reader's feed, newest first.
// What Redis doesn't hold is read from the primary. A missing timeline is built on the primary.
func (s *Store) Page(ctx context.Context, user, cursor int64, n int) ([]int64, error) {
	// Follow changes commit a new revision even when Redis is unavailable.
	var revision int64
	var hasBig bool
	if err := s.db.QueryRow(ctx, `
		select u.feed_revision, exists (
			select 1 from follows f
			join users a on a.id = f.followee_id
			where f.follower_id = u.id and a.followers_count >= $2
		)
		from users u where u.id = $1`, user, s.big).Scan(&revision, &hasBig); err != nil {
		return nil, err
	}
	ids, err := s.cached(ctx, user, revision, cursor, n)
	if err != nil || len(ids) == 0 {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		s.Fallbacks.Add(1)
		return s.fromFollows(ctx, s.db, user, cursor, n, 0)
	}
	if len(ids) < n || ids[n-1] == 0 { // the timeline ends here: Postgres has the rest
		return s.fromFollows(ctx, s.db, user, cursor, n, 0)
	}
	if !hasBig {
		return ids[:min(n, len(ids))], nil
	}
	pulled, err := s.fromFollows(ctx, s.db, user, cursor, n, s.big)
	if err != nil {
		return nil, err
	}
	return merge(ids, pulled, n), nil
}

// merge joins two lists of post ids into one, newest first, n at most.
// A post that is in both lists comes out once.
func merge(a, b []int64, n int) []int64 {
	ids := slices.Concat(a, b)
	slices.SortFunc(ids, func(x, y int64) int { return cmp.Compare(y, x) })
	ids = slices.Compact(ids)
	return ids[:min(n, len(ids))]
}

// fromFollows is the slow way to a feed, straight from Postgres: the newest posts
// of every followed account with at least atLeast followers, sorted together.
func (s *Store) fromFollows(
	ctx context.Context, db *pgxpool.Pool, user, cursor int64, n, atLeast int,
) ([]int64, error) {
	rows, _ := db.Query(ctx, `
		select p.id
		from follows f
		join users u on u.id = f.followee_id and u.followers_count >= $4
		cross join lateral (
			select id
			from posts
			where user_id = f.followee_id and id < $2
			order by id desc
			limit $3
		) p
		where f.follower_id = $1
		order by p.id desc
		limit $3`, user, cursor, n, atLeast)
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

// BigThreshold is the fan-out boundary used when an unfollow moves an
// author from pull back to push. Remaining readers then need a fresh snapshot.
func (s *Store) BigThreshold() int { return s.big }

// Drop is an optimization. A stale version cannot be read even if DEL fails.
func (s *Store) Drop(ctx context.Context, user int64) error {
	return s.rdb.Del(ctx, keys(user)...).Err()
}
