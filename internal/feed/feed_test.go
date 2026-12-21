package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/jobs"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/likes"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/notify"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/replica"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/posts"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/timeline"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/users"
)

func TestPostCacheLRU(t *testing.T) {
	c := New(nil, nil).cache
	if _, ok := c.get(1); ok {
		t.Fatal("unexpected hit in empty cache")
	}
	// Fill one shard and leave an entry in its neighbor.
	c.put(cachedPost{ID: 2})
	for i := range postsPerShard {
		c.put(cachedPost{ID: 1 + int64(i)*postCacheShards})
	}
	// Refreshing an existing entry must not consume another slot.
	c.put(cachedPost{ID: 1 + (postsPerShard-1)*postCacheShards})
	if _, ok := c.get(1); !ok {
		t.Fatal("evicted before reaching capacity")
	}
	newest := cachedPost{
		ID: 1 + postsPerShard*postCacheShards, Handle: "alice", Body: "hello", CreatedAt: time.Unix(42, 0),
	}
	c.put(newest)
	if _, ok := c.get(1 + postCacheShards); ok {
		t.Fatal("least recently used post was not evicted")
	}
	for _, id := range []int64{1, 2} {
		if _, ok := c.get(id); !ok {
			t.Fatalf("unexpected eviction of post %d", id)
		}
	}
	if got, ok := c.get(newest.ID); !ok || got != newest {
		t.Fatalf("got %+v, want %+v", got, newest)
	}
	if _, ok := New(nil, nil).cache.get(newest.ID); ok {
		t.Fatal("post leaked to another handler")
	}
}

func TestPostCacheConcurrent(t *testing.T) {
	var c postCache
	var wg sync.WaitGroup
	for worker := range 16 {
		wg.Go(func() {
			for i := range 1000 {
				p := cachedPost{ID: int64((i+worker)%64 + 1), Body: "immutable"}
				c.put(p)
				if got, ok := c.get(p.ID); !ok || got != p {
					t.Errorf("got %+v, want %+v", got, p)
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestPostCacheEmptyPage(t *testing.T) {
	posts, err := New(nil, nil).hydrate(t.Context(), 1, nil)
	if err != nil || posts == nil || len(posts) != 0 {
		t.Fatalf("want an empty array without a database, got %#v, %v", posts, err)
	}
}

// client talks to a real server on a real database, for one test.
type client struct {
	t   *testing.T
	url string
	rdb *redis.Client
	w   *jobs.Worker
	db  *pgxpool.Pool
	tl  *timeline.Store
}

func newClient(t *testing.T) *client {
	db, rdb := testdb.New(t), testdb.Redis(t)
	tl := timeline.New(db, rdb, 2)
	reads := replica.New(db, nil, rdb) // no replica: every read goes to db
	u, p, f := users.New(db, tl), posts.New(db, reads), New(db, tl)
	w := jobs.NewWorker(db)
	w.Handle(timeline.FanOut, tl.RunFanOut)
	n := notify.New(db, rdb)
	w.Handle(notify.Like, n.RunLike)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /users", u.Create)
	mux.HandleFunc("POST /posts", u.Auth(p.Create))
	mux.HandleFunc("POST /users/{handle}/follow", u.Auth(u.Follow))
	mux.HandleFunc("DELETE /users/{handle}/follow", u.Auth(u.Unfollow))
	mux.HandleFunc("GET /feed", u.Auth(f.List))
	mux.HandleFunc("GET /users/{handle}/posts", u.Maybe(p.List))
	mux.HandleFunc("POST /posts/{id}/like", u.Auth(likes.New(db).Like))
	mux.HandleFunc("GET /notifications", u.Auth(n.List))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &client{t: t, url: srv.URL, rdb: rdb, w: w, tl: tl, db: db}
}

// call sends one request, checks the status, and decodes a JSON answer into out (unless out is nil).
func (c *client) call(method, path, token, body string, want int, out any) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.url+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	if token != "" { // no token: nobody
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != want {
		c.t.Fatalf("%s %s: status %d, want %d", method, path, res.StatusCode, want)
	}
	c.work() // run what this request queued
	if out == nil {
		return
	}
	if err := json.NewDecoder(res.Body).Decode(out); err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
}

// work runs the queue until it's empty, like the worker does, minus the sleep.
func (c *client) work() {
	c.t.Helper()
	for {
		ok, err := c.w.RunOne(context.Background())
		if err != nil {
			c.t.Fatal(err)
		}
		if !ok {
			return
		}
	}
}

// signUp creates a user and returns their token.
func (c *client) signUp(handle string) string {
	c.t.Helper()
	var out struct {
		Token string `json:"token"`
	}
	c.call("POST", "/users", "", fmt.Sprintf(`{"handle": %q}`, handle), http.StatusCreated, &out)
	return out.Token
}

func TestFeedPaging(t *testing.T) {
	c := newClient(t)
	alice, bob, carol := c.signUp("alice"), c.signUp("bob"), c.signUp("carol")
	c.call("POST", "/users/alice/follow", carol, "", http.StatusNoContent, nil)
	c.call("POST", "/users/bob/follow", carol, "", http.StatusNoContent, nil)
	for i, token := range []string{alice, bob, alice, bob, carol} {
		c.call("POST", "/posts", token, fmt.Sprintf(`{"body": "post %d"}`, i+1), http.StatusCreated, nil)
	}

	var got []int64
	path := "/feed?limit=2"
	for {
		var page Page
		c.call("GET", path, carol, "", http.StatusOK, &page)
		for _, p := range page.Posts {
			got = append(got, p.ID)
		}
		if page.NextCursor == nil {
			break
		}
		path = fmt.Sprintf("/feed?limit=2&cursor=%d", *page.NextCursor)
		c.call("POST", "/posts", bob, `{"body": "while you were reading"}`, http.StatusCreated, nil)
	}
	if want := []int64{4, 3, 2, 1}; !slices.Equal(got, want) {
		t.Fatalf("feed ids = %v, want %v", got, want)
	}
}

func TestTimeline(t *testing.T) {
	c := newClient(t)
	ctx := context.Background()
	alice, bob := c.signUp("alice"), c.signUp("bob")
	c.call("POST", "/users/alice/follow", bob, "", http.StatusNoContent, nil)
	post := func(token string) {
		c.call("POST", "/posts", token, `{"body": "hello"}`, http.StatusCreated, nil)
	}
	post(alice)
	post(alice)

	// Bob has never read his feed, so those two posts must not start a timeline for him.
	if n := c.rdb.Exists(ctx, "pulsefeed:timeline:2").Val(); n != 0 {
		t.Fatal("a post started a timeline for a reader who has none")
	}
	// His first read builds it, with both posts.
	var page Page
	c.call("GET", "/feed", bob, "", http.StatusOK, &page)
	if len(page.Posts) != 2 {
		t.Fatalf("first read: %d posts, want 2", len(page.Posts))
	}
	// From now on, a new post reaches it. The zero is the marker.
	post(alice)
	got := c.rdb.ZRange(ctx, "pulsefeed:timeline:2", 0, -1).Val()
	if want := []string{"0", "1", "2", "3"}; !slices.Equal(got, want) {
		t.Fatalf("cached timeline = %v, want %v", got, want)
	}
	// Reads come from Redis. To prove it, we plant one of bob's own posts.
	post(bob)
	c.rdb.ZAdd(ctx, "pulsefeed:timeline:2", redis.Z{Score: 4, Member: 4})
	c.call("GET", "/feed?limit=1", bob, "", http.StatusOK, &page)
	if len(page.Posts) != 1 || page.Posts[0].ID != 4 {
		t.Fatalf("page = %+v, want post 4: the read didn't come from Redis", page.Posts)
	}
}

func TestBigAccount(t *testing.T) {
	c := newClient(t) // in these tests, two followers make an account big
	ctx := context.Background()
	alice, bob, carol, dave := c.signUp("alice"), c.signUp("bob"), c.signUp("carol"), c.signUp("dave")
	c.call("POST", "/users/alice/follow", bob, "", http.StatusNoContent, nil)
	c.call("POST", "/users/alice/follow", carol, "", http.StatusNoContent, nil)
	// Bob follows dave twice. That must count once, or dave would be big too.
	c.call("POST", "/users/dave/follow", bob, "", http.StatusNoContent, nil)
	c.call("POST", "/users/dave/follow", bob, "", http.StatusNoContent, nil)
	// Bob reads once, so he has a timeline for posts to land in.
	c.call("GET", "/feed", bob, "", http.StatusOK, nil)
	for _, token := range []string{dave, alice, dave, alice} {
		c.call("POST", "/posts", token, `{"body": "hello"}`, http.StatusCreated, nil)
	}

	// Dave is small, so his posts were pushed. Alice is big, so hers were not.
	got := c.rdb.ZRange(ctx, "pulsefeed:timeline:2", 0, -1).Val()
	if want := []string{"0", "1", "3"}; !slices.Equal(got, want) {
		t.Fatalf("bob's timeline = %v, want %v", got, want)
	}
	// And still, alice's newest post is on top of bob's feed.
	var page Page
	c.call("GET", "/feed?limit=1", bob, "", http.StatusOK, &page)
	if len(page.Posts) != 1 || page.Posts[0].ID != 4 {
		t.Fatalf("page = %+v, want post 4, pulled from a big account", page.Posts)
	}
	// Alice falls below the threshold. Bob must not lose her previously pulled posts.
	c.call("DELETE", "/users/alice/follow", carol, "", http.StatusNoContent, nil)
	c.call("GET", "/feed?limit=1", bob, "", http.StatusOK, &page)
	if len(page.Posts) != 1 || page.Posts[0].ID != 4 {
		t.Fatalf("lost a post after the pull to push transition: %+v", page)
	}
	c.call("DELETE", "/users/alice/follow", bob, "", http.StatusNoContent, nil)
	c.call("GET", "/feed?limit=1", bob, "", http.StatusOK, &page)
	if len(page.Posts) != 1 || page.Posts[0].ID != 3 {
		t.Fatalf("unfollow did not invalidate the timeline: %+v", page)
	}
}

// A job can run twice. The second fan-out of a post must change nothing.
func TestFanOutTwice(t *testing.T) {
	c := newClient(t)
	ctx := context.Background()
	alice, bob := c.signUp("alice"), c.signUp("bob")
	c.call("POST", "/users/alice/follow", bob, "", http.StatusNoContent, nil)
	c.call("GET", "/feed", bob, "", http.StatusOK, nil) // bob has a timeline now
	c.call("POST", "/posts", alice, `{"body": "hello"}`, http.StatusCreated, nil)

	// The queue ran this job once. Now it runs a second time.
	if err := c.tl.RunFanOut(ctx, []byte(`{"author": 1, "post": 1}`)); err != nil {
		t.Fatal(err)
	}
	got := c.rdb.ZRange(ctx, "pulsefeed:timeline:2", 0, -1).Val()
	if want := []string{"0", "1"}; !slices.Equal(got, want) {
		t.Fatalf("bob's timeline = %v, want %v", got, want)
	}
}

// A list says how many like each post, and if the caller does. A profile pages like the feed.
func TestLiked(t *testing.T) {
	c := newClient(t)
	alice, bob := c.signUp("alice"), c.signUp("bob")
	c.call("POST", "/users/alice/follow", bob, "", http.StatusNoContent, nil)
	for i := range 3 {
		c.call("POST", "/posts", alice, fmt.Sprintf(`{"body": "hello %d"}`, i+1),
			http.StatusCreated, nil)
	}
	// Warm the content cache before the caller's like and the count change.
	c.call("GET", "/feed", bob, "", http.StatusOK, nil)
	c.call("POST", "/posts/2/like", bob, "", http.StatusNoContent, nil)
	if _, err := likes.Fold(context.Background(), c.db); err != nil {
		t.Fatal(err)
	}

	// each post as "id likes liked", and the next cursor
	list := func(path, token string) []string {
		var page struct {
			NextCursor *int64         `json:"next_cursor"`
			Posts      []posts.Listed `json:"posts"`
		}
		c.call("GET", path, token, "", http.StatusOK, &page)
		var got []string
		for _, p := range page.Posts {
			got = append(got, fmt.Sprint(p.ID, " ", p.Likes, " ", p.Liked))
		}
		if page.NextCursor != nil {
			got = append(got, fmt.Sprint("next ", *page.NextCursor))
		}
		return got
	}
	for _, tc := range []struct {
		name, path, token string
		want              []string
	}{
		{"the feed", "/feed", bob, []string{"3 0 false", "2 1 true", "1 0 false"}},
		{"a profile", "/users/alice/posts?limit=2", bob, []string{"3 0 false", "2 1 true", "next 2"}},
		{"its next page", "/users/alice/posts?limit=2&cursor=2", bob, []string{"1 0 false"}},
		{"for nobody", "/users/alice/posts", "", []string{"3 0 false", "2 1 false", "1 0 false"}},
	} {
		if got := list(tc.path, tc.token); !slices.Equal(got, tc.want) {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}

	// alice hears about it, with the words of the post that was liked
	var told notify.Page
	c.call("GET", "/notifications", alice, "", http.StatusOK, &told)
	if len(told.Notifications) != 1 || told.Notifications[0].Body != "hello 2" {
		t.Errorf("notifications = %+v, want one, for \"hello 2\"", told.Notifications)
	}
}
