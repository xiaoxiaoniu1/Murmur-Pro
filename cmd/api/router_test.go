package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/live"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/metrics"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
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

func TestRouterRecoversPanic(t *testing.T) {
	mux := newRouter()
	route(mux, "GET", "/posts/:id", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") == "42" {
			panic("private details")
		}
		w.WriteHeader(http.StatusNoContent)
	})
	reg := prometheus.NewRegistry()
	serve := metrics.NewHTTP(reg).Wrap(mux.ServeHTTP)

	rec := httptest.NewRecorder()
	serve(rec, httptest.NewRequest("GET", "/posts/42", nil))
	if rec.Code != http.StatusInternalServerError || rec.Header().Get("Content-Type") != "application/json" ||
		strings.TrimSpace(rec.Body.String()) != `{"error":"internal error"}` {
		t.Fatalf("panic response: %d %v %q", rec.Code, rec.Header(), rec.Body)
	}
	rec = httptest.NewRecorder()
	serve(rec, httptest.NewRequest("GET", "/posts/43", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("request after panic: got %d, want 204", rec.Code)
	}
	const want = `
		# HELP http_requests_total Requests answered, by route and status.
		# TYPE http_requests_total counter
		http_requests_total{route="GET /posts/{id}",status="500"} 1
		http_requests_total{route="GET /posts/{id}",status="204"} 1
	`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "http_requests_total"); err != nil {
		t.Fatal(err)
	}
}

func TestRouterPanicAfterWrite(t *testing.T) {
	var logs strings.Builder
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	spans := tracetest.NewSpanRecorder()
	defer otel.SetTracerProvider(otel.GetTracerProvider())
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))

	mux := newRouter()
	route(mux, "GET", "/live", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write([]byte(": connected\n\n"))
		panic("stream failed")
	})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("GET", "/live", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != ": connected\n\n" {
		t.Fatalf("committed response changed: %d %q", rec.Code, rec.Body)
	}
	ended := spans.Ended()
	if len(ended) != 1 || ended[0].Status().Code != codes.Error ||
		!slices.Contains(ended[0].Attributes(), attribute.Int("http.response.status_code", 500)) {
		t.Fatalf("expected one failed span with status 500, got %v", ended)
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(logs.String()), &entry); err != nil {
		t.Fatal(err)
	}
	if entry["msg"] != "handler panicked" || entry["level"] != "ERROR" || entry["route"] != "GET /live" ||
		entry["panic"] != "stream failed" || entry["trace_id"] != ended[0].SpanContext().TraceID().String() {
		t.Fatalf("unexpected panic log: %v", entry)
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
