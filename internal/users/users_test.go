package users

import (
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
)

func TestLegacyCacheBound(t *testing.T) {
	h := New(nil, nil)
	h.Remember = time.Minute
	now := time.Now()
	h.now = func() time.Time { return now }
	key := func(n int) [sha256.Size]byte { return sha256.Sum256([]byte(strconv.Itoa(n))) }
	for n := range maxKnown + 1 {
		h.remember(key(n), int64(n+1))
	}
	if len(h.known) != maxKnown || len(h.order) != maxKnown {
		t.Fatalf("cache has %d keys and %d queued entries", len(h.known), len(h.order))
	}
	if _, ok := h.legacy(key(0)); ok {
		t.Fatal("oldest key survived eviction")
	}
	if id, ok := h.legacy(key(maxKnown)); !ok || id != maxKnown+1 {
		t.Fatal("newest key was not remembered")
	}
	now = now.Add(h.Remember)
	if _, ok := h.legacy(key(maxKnown)); ok {
		t.Fatal("key accepted at its expiry")
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			h.remember(key(0), 1)
			if id, ok := h.legacy(key(0)); !ok || id != 1 {
				t.Error("concurrent lookup failed")
			}
		})
	}
	wg.Wait()
	if len(h.known) != 1 || len(h.order) != 1 {
		t.Fatal("expired keys or duplicate entries remain")
	}
}

// A token that was looked up is believed for a while, and then Postgres is asked again.
// The price is in the middle step: a user who is gone can still get in, until that while is over.
func TestAuthRemembers(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	hash := sha256.Sum256([]byte("secret"))
	_, err := db.Exec(ctx, `insert into users (handle, token_hash) values ('alice', $1)`, hash[:])
	if err != nil {
		t.Fatal(err)
	}
	h := New(db, nil)
	h.Remember = time.Minute
	clock := time.Now()
	h.now = func() time.Time { return clock }
	inside := h.Auth(func(w http.ResponseWriter, r *http.Request) {})
	ask := func() int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("GET", "/feed", nil)
		req.Header.Set("Authorization", "Bearer secret")
		inside(rec, req)
		return rec.Code
	}
	for _, step := range []struct {
		name string
		do   func()
		want int
	}{
		{"the first request asks postgres", func() {}, 200},
		{"the user is deleted, and still remembered", func() { db.Exec(ctx, `delete from users`) }, 200},
		{"a minute later, postgres is asked again", func() { clock = clock.Add(61 * time.Second) }, 401},
	} {
		step.do()
		if got := ask(); got != step.want {
			t.Errorf("%s: got %d, want %d", step.name, got, step.want)
		}
	}
}
