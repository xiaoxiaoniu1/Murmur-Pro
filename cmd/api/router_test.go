package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/live"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/metrics"
)

func TestRouterPatterns(t *testing.T) {
	mux := newRouter()
	route(mux, "GET", "/users/:handle", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Handle", r.PathValue("handle"))
	})
	route(mux, "POST", "/posts/:id/like", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-ID", r.PathValue("id"))
		w.WriteHeader(http.StatusNoContent)
	})
	reg := prometheus.NewRegistry()
	serve := metrics.NewHTTP(reg).Wrap(mux.ServeHTTP)
	for _, tc := range []struct {
		method, path, header, value string
		status                      int
	}{
		{"GET", "/users/alice", "X-Handle", "alice", 200},
		{"HEAD", "/users/bob", "X-Handle", "bob", 200},
		{"POST", "/posts/42/like", "X-ID", "42", 204},
		{"GET", "/posts/42/like", "X-ID", "", 405},
	} {
		rec := httptest.NewRecorder()
		serve(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if got := rec.Header().Get(tc.header); rec.Code != tc.status || got != tc.value {
			t.Errorf("%s %s: got %d %q, want %d %q", tc.method, tc.path, rec.Code, got, tc.status, tc.value)
		}
	}
	// HEAD shares the GET template. Concrete handles and IDs never become labels.
	const want = `
		# HELP http_requests_total Requests answered, by route and status.
		# TYPE http_requests_total counter
		http_requests_total{route="GET /users/{handle}",status="200"} 2
		http_requests_total{route="POST /posts/{id}/like",status="204"} 1
		http_requests_total{route="other",status="405"} 1
	`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "http_requests_total"); err != nil {
		t.Fatal(err)
	}
}

func TestRouterFlushesLiveStream(t *testing.T) {
	done := make(chan struct{})
	close(done) // Return as soon as the stream has sent its first comment.
	h := live.Handler{Done: done, Hub: live.NewHub(), User: func(context.Context) int64 { return 1 }}
	mux := newRouter()
	route(mux, "GET", "/live", h.Stream)
	serve := metrics.NewHTTP(prometheus.NewRegistry()).Wrap(mux.ServeHTTP)
	rec := httptest.NewRecorder()
	serve(rec, httptest.NewRequest("GET", "/live", nil))
	if !rec.Flushed || rec.Body.String() != ": connected\n\n" {
		t.Fatalf("flushed=%v, body=%q", rec.Flushed, rec.Body)
	}
}
