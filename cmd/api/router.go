package main

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/tracing"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Gin handles routing. Keep the existing handlers, request context and
// low-cardinality Prometheus labels shared with the course version.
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
		if sc := span.SpanContext(); sc.IsValid() {
			c.Header("X-Trace-ID", sc.TraceID().String())
		}
		handler(c.Writer, r.WithContext(ctx))
		status := c.Writer.Status()
		span.SetAttributes(attribute.Int("http.response.status_code", status))
		if status >= 500 {
			tracing.Fail(span)
		}
	}
	router.Handle(method, path, run)
	if method == http.MethodGet {
		router.HEAD(path, run)
	}
}
