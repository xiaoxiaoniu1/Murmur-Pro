package metrics

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/jobs"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
)

// measured is a small API behind Wrap, the way cmd/api builds the real one.
func measured(t *testing.T) (*HTTP, *httptest.Server) {
	m := NewHTTP(prometheus.NewRegistry())
	mux := http.NewServeMux()
	mux.HandleFunc("POST /posts/{id}/like", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /feed", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "[]") // no WriteHeader: that's a 200
	})
	mux.HandleFunc("GET /live", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, ": connected\n\n")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("the stream can't flush: %v", err)
			return
		}
		<-r.Context().Done()
	})
	srv := httptest.NewServer(m.Wrap(mux.ServeHTTP))
	t.Cleanup(srv.Close)
	return m, srv
}

// The route label is the pattern, never the path: a million posts are one series.
func TestRouteIsThePattern(t *testing.T) {
	m, srv := measured(t)
	for _, post := range []string{"7", "8", "2000001"} {
		res, err := http.Post(srv.URL+"/posts/"+post+"/like", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
	}
	for _, path := range []string{"/feed", "/nothing/here"} {
		res, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
	}
	for _, want := range []struct {
		route, status string
		n             float64
	}{
		{"POST /posts/{id}/like", "204", 3},
		{"GET /feed", "200", 1},
		{"other", "404", 1},
	} {
		got := testutil.ToFloat64(m.requests.WithLabelValues(want.route, want.status))
		if got != want.n {
			t.Errorf("%s %s: counted %v requests, want %v", want.route, want.status, got, want.n)
		}
	}
	if n := testutil.CollectAndCount(m.requests); n != 3 {
		t.Errorf("the counter has %d series, want 3", n)
	}
	// one histogram for every route that answered
	if n := testutil.CollectAndCount(m.duration); n != 3 {
		t.Errorf("%d routes were timed, want 3", n)
	}
}

// A stream goes through the middleware untouched: its first line arrives while
// the request is still open. And a stream is counted, but it is not timed.
func TestStreamStillFlushes(t *testing.T) {
	m, srv := measured(t)
	ctx, hangUp := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/live", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	line, _ := bufio.NewReader(res.Body).ReadString('\n')
	if strings.TrimSpace(line) != ": connected" {
		t.Fatalf("the stream said %q, want the connected comment", line)
	}
	hangUp()
	srv.Close() // it waits until the handler has returned
	if got := testutil.ToFloat64(m.requests.WithLabelValues("GET /live", "200")); got != 1 {
		t.Errorf("counted %v streams, want 1", got)
	}
	if n := testutil.CollectAndCount(m.duration); n != 0 {
		t.Errorf("%d routes were timed, want none: a stream is not a slow request", n)
	}
}

// The queue's numbers come from Postgres at the moment somebody asks.
func TestQueueIsReadWhenAsked(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	q := NewQueue(db)
	const waiting = `
		# HELP pulsefeed_queue_jobs Jobs in the queue.
		# TYPE pulsefeed_queue_jobs gauge
		pulsefeed_queue_jobs{status="dead"} 0
		pulsefeed_queue_jobs{status="running"} 0
		pulsefeed_queue_jobs{status="waiting"} %d
		# HELP pulsefeed_like_deltas Likes not yet in a post's count.
		# TYPE pulsefeed_like_deltas gauge
		pulsefeed_like_deltas %d
	`
	check := func(jobs, deltas int) {
		t.Helper()
		want := strings.NewReader(fmt.Sprintf(waiting, jobs, deltas))
		err := testutil.CollectAndCompare(q, want, "pulsefeed_queue_jobs", "pulsefeed_like_deltas")
		if err != nil {
			t.Fatal(err)
		}
	}
	check(0, 0)
	for range 3 {
		if err := jobs.Enqueue(ctx, db, "like", map[string]int{"post": 1}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, `insert into like_deltas (post_id, delta) values (1, 1), (1, 1)`); err != nil {
		t.Fatal(err)
	}
	check(3, 2)
}

func checkOutbox(t *testing.T, q *Queue, n int) {
	t.Helper()
	want := strings.NewReader(fmt.Sprintf(`
		# HELP pulsefeed_outbox_pending Outbox events not yet processed.
		# TYPE pulsefeed_outbox_pending gauge
		pulsefeed_outbox_pending %d
	`, n))
	if err := testutil.CollectAndCompare(q, want, "pulsefeed_outbox_pending"); err != nil {
		t.Fatal(err)
	}
}

func TestQueueSingleflight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := NewQueue(nil)
		var reads atomic.Int32
		release := make(chan struct{})
		q.read = func() (queueSnapshot, error) {
			n := reads.Add(1)
			<-release
			return queueSnapshot{outbox: float64(n)}, nil
		}
		const scrapes = 16
		ch := make(chan prometheus.Metric, scrapes*6)
		for range scrapes {
			go q.Collect(ch)
		}
		synctest.Wait() // all scrapes are waiting on the same read
		close(release)
		synctest.Wait()
		if reads.Load() != 1 || len(ch) != scrapes*6 {
			t.Fatalf("%d reads and %d metrics for %d scrapes", reads.Load(), len(ch), scrapes)
		}
		checkOutbox(t, q, 2) // default TTL does not cache sequential scrapes
	})
}

func TestQueueCacheTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := NewQueue(nil)
		q.CacheTTL = 2 * time.Second
		reads := 0
		q.read = func() (queueSnapshot, error) {
			reads++
			if reads == 2 {
				return queueSnapshot{}, errors.New("read failed")
			}
			return queueSnapshot{outbox: float64(reads)}, nil
		}
		checkOutbox(t, q, 1)
		time.Sleep(time.Second)
		checkOutbox(t, q, 1)
		time.Sleep(time.Second)
		if n := testutil.CollectAndCount(q); n != 0 {
			t.Fatalf("failed refresh exposed %d metrics", n)
		}
		checkOutbox(t, q, 3)
		checkOutbox(t, q, 3)
	})
}

func TestQueuePendingOutbox(t *testing.T) {
	db := testdb.New(t)
	_, err := db.Exec(t.Context(), `
		insert into users (handle, token_hash) values ('ann', 'a'), ('bob', 'b');
		insert into posts (user_id, body) values (1, 'hello');
		insert into like_outbox (actor_id, post_id, published_at, processed_at) values
			(2, 1, null, null), (2, 1, now(), null), (2, 1, now(), now())`)
	if err != nil {
		t.Fatal(err)
	}
	checkOutbox(t, NewQueue(db), 2)
}
