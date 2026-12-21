package timeline

import (
	"context"
	"crypto/rand"
	"math"
	randv2 "math/rand/v2"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// State is either a complete revision, or revision:nonce while a builder owns it.
// Tag the state with the full timeline key so Lua and DEL share a Redis Cluster slot.
func keys(user int64) []string {
	k := key(user)
	return []string{k, "{" + k + "}:state"}
}

var readPage = redis.NewScript(`
if redis.call('GET', KEYS[2]) ~= ARGV[1] then return {} end
return redis.call('ZREVRANGEBYSCORE', KEYS[1], ARGV[2], 0, 'LIMIT', 0, ARGV[3])`)

// Install the marker before taking the SQL snapshot so concurrent pushes
// land in this set too. Readers must not see an incomplete set.
var beginBuild = redis.NewScript(`
local state=redis.call('GET', KEYS[2])
if state and redis.call('EXISTS', KEYS[1]) == 1 then
 if state == ARGV[1] then return 0 end
 if tonumber(string.match(state, '^%d+')) >= tonumber(ARGV[1]) then return -1 end
end
redis.call('DEL', KEYS[1])
redis.call('ZADD', KEYS[1], 0, '0')
redis.call('PEXPIRE', KEYS[1], ARGV[3])
redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3])
return 1`)

var finishBuild = redis.NewScript(`
if redis.call('GET', KEYS[2]) ~= ARGV[1] or redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
for i=5,#ARGV do redis.call('ZADD', KEYS[1], ARGV[i], ARGV[i]) end
redis.call('ZREMRANGEBYRANK', KEYS[1], 1, -ARGV[4] - 1)
redis.call('PEXPIRE', KEYS[1], ARGV[3])
redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3])
return 1`)

func (s *Store) cached(ctx context.Context, user, rev, cursor int64, n int) ([]int64, error) {
	k := keys(user)
	read := func() ([]int64, error) {
		brief, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		defer cancel()
		return readPage.Run(brief, s.rdb, k, rev, "("+strconv.FormatInt(cursor, 10), n).Int64Slice()
	}
	ids, err := read()
	if err != nil {
		return nil, err
	}
	if len(ids) > 0 {
		s.Hits.Add(1)
		return ids, nil
	}
	s.Misses.Add(1)
	// Collapse rebuilds locally. A single waiter cancelling must not stop the others.
	v := strconv.FormatInt(rev, 10)
	wait := s.builds.DoChan(k[0]+":"+v, func() (any, error) {
		shared, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		return nil, s.rebuild(shared, user, v)
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-wait:
		if result.Err != nil {
			return nil, result.Err
		}
		return read()
	}
}

func (s *Store) rebuild(ctx context.Context, user int64, rev string) error {
	k := keys(user)
	owner := rev + ":" + rand.Text()
	state, err := beginBuild.Run(ctx, s.rdb, k, rev, owner, 3000).Int()
	if err != nil {
		return err
	}
	if state < 0 {
		// Another API is rebuilding. Bound the wait, then Page falls back to SQL.
		for _, pause := range []time.Duration{5, 15, 40, 80} {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(pause * time.Millisecond):
			}
			active, err := s.rdb.Get(ctx, k[1]).Result()
			if err != nil || active == rev {
				return err
			}
		}
	}
	if state != 1 {
		return nil
	}
	s.Rebuilds.Add(1)
	ids, err := s.fromFollows(ctx, s.db, user, math.MaxInt64, Max, 0)
	if err != nil {
		return err
	}
	// Jitter keeps timelines populated together from expiring in one burst.
	lifetime := ttl - randv2.N(12*time.Hour)
	args := []any{owner, rev, lifetime.Milliseconds(), Max}
	for _, id := range ids {
		args = append(args, id)
	}
	return finishBuild.Run(ctx, s.rdb, k, args...).Err()
}
