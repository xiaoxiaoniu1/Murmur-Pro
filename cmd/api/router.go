package main

import (
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/httpx"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/tracing"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func newRouter() *gin.Engine {
	router := gin.New()
	router.HandleMethodNotAllowed = true
	router.RedirectTrailingSlash = false
	// Forwarded addresses are handled only by ratelimit.Proxies.
	_ = router.SetTrustedProxies(nil)
	return router
}

func route(router *gin.Engine, method, path string, handler http.HandlerFunc) {
	pattern := method + " " + strings.NewReplacer(":handle", "{handle}", ":id", "{id}").Replace(path)
	run := func(c *gin.Context) {
		r := c.Request
		r.Pattern = pattern
		for _, p := range c.Params {
			r.SetPathValue(p.Key, p.Value)
		}
		ctx := tracing.Resume(r.Context(), r.Header.Get("traceparent"))
		ctx, span := otel.Tracer("pulsefeed").Start(ctx, pattern, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		var traceID string
		if sc := span.SpanContext(); sc.IsValid() {
			traceID = sc.TraceID().String()
			c.Header("X-Trace-ID", traceID)
		}
		defer func() {
			status := c.Writer.Status()
			if rec := recover(); rec != nil {
				status = http.StatusInternalServerError
				slog.ErrorContext(ctx, "handler panicked", "route", pattern, "panic", rec,
					"trace_id", traceID, "stack", string(debug.Stack()))
				c.Abort()
				if !c.Writer.Written() {
					httpx.Error(c.Writer, status, "internal error")
				}
			}
			span.SetAttributes(attribute.Int("http.response.status_code", status))
			if status >= 500 {
				tracing.Fail(span)
			}
		}()
		handler(c.Writer, r.WithContext(ctx))
	}
	router.Handle(method, path, run)
	if method == http.MethodGet {
		router.HEAD(path, run)
	}
}
