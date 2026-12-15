package main

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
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
		handler(c.Writer, r)
	}
	router.Handle(method, path, run)
	if method == http.MethodGet {
		router.HEAD(path, run)
	}
}
