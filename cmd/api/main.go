package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/drafts"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/feed"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/ideas"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/likes"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/live"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/notify"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/health"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/metrics"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/postgres"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/redisx"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/replica"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/tracing"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/posts"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/ratelimit"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/timeline"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/users"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	private := cmp.Or(os.Getenv("PRIVATE_ADDR"), ":19081")
	if len(os.Args) > 1 && os.Args[1] == "ready" {
		if err := health.Probe(private); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if err := run(private); err != nil {
		slog.Error("PulseFeed stopped", "error", err)
		os.Exit(1)
	}
}

func run(private string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	closeTraces, err := tracing.Setup(ctx, "pulsefeed-api")
	if err != nil {
		return err
	}
	defer closeTraces()

	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is not set")
	}
	addr := cmp.Or(os.Getenv("ADDR"), ":18081")

	pool, err := postgres.Connect(ctx, url, 0)
	if err != nil {
		return fmt.Errorf("connect to postgres: %w", err)
	}
	defer pool.Close()
	if err := postgres.Migrate(url); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	hl := health.New(pool.Ping)
	reg := metrics.New()
	metrics.Pool(reg, pool)
	q := metrics.NewQueue(pool)
	q.CacheTTL = 2 * time.Second
	reg.MustRegister(q)

	rdb, err := redisx.Connect(ctx, os.Getenv("REDIS_URL"))
	if err != nil {
		return fmt.Errorf("connect to redis: %w", err)
	}
	defer rdb.Close()
	metrics.Redis(reg, rdb)
	big, err := strconv.Atoi(cmp.Or(os.Getenv("BIG_ACCOUNT"), "1000"))
	if err != nil {
		return fmt.Errorf("BIG_ACCOUNT: %w", err)
	}
	timelines := timeline.New(pool, rdb, big)
	const cacheHelp = "Feed cache reads, rebuilds and SQL fallbacks."
	metrics.Counter(reg, "pulsefeed_timeline_total", cacheHelp, timelines.Hits.Load, "result", "hit")
	metrics.Counter(reg, "pulsefeed_timeline_total", cacheHelp, timelines.Misses.Load, "result", "miss")
	metrics.Counter(reg, "pulsefeed_timeline_total", cacheHelp, timelines.Rebuilds.Load, "result", "rebuild")
	metrics.Counter(reg, "pulsefeed_timeline_total", cacheHelp, timelines.Fallbacks.Load, "result", "fallback")

	// Reads that may be a moment old go to the replica, when there is one.
	var spare *pgxpool.Pool
	if url := os.Getenv("REPLICA_URL"); url != "" {
		if spare, err = postgres.Connect(ctx, url, 0); err != nil {
			return fmt.Errorf("connect to the replica: %w", err)
		}
		defer spare.Close()
	}
	reads := replica.New(pool, spare, rdb)
	go reads.Watch(ctx)

	trusted, err := proxies()
	if err != nil {
		return err
	}

	perIP, err := limiter(rdb, "ip", 100, 3000)
	if err != nil {
		return err
	}
	perUser, err := limiter(rdb, "user", 20, 60)
	if err != nil {
		return err
	}
	accountLimit, err := limiter(rdb, "account", 10, 20)
	if err != nil {
		return err
	}
	ideaLimit, err := limiter(rdb, "idea", 3, 6)
	if err != nil {
		return err
	}
	const away = "1 while this limit is counted in this server's memory, because Redis is away."
	metrics.Gauge(reg, "pulsefeed_ratelimit_fallback", away, perIP.Away, "limit", "ip")
	metrics.Gauge(reg, "pulsefeed_ratelimit_fallback", away, perUser.Away, "limit", "user")
	metrics.Gauge(reg, "pulsefeed_ratelimit_fallback", away, accountLimit.Away, "limit", "account")
	metrics.Gauge(reg, "pulsefeed_ratelimit_fallback", away, ideaLimit.Away, "limit", "idea")
	byUser := func(r *http.Request) string { return strconv.FormatInt(users.ID(r.Context()), 10) }

	mux := newRouter()
	u := users.New(pool, timelines)
	u.SetSessionCache(rdb)
	u.Remember = time.Minute // Legacy keys only.
	// Signed in: first who it is, then if they have a token left.
	authed := func(next http.HandlerFunc) http.HandlerFunc {
		return u.Auth(ratelimit.Limit(perUser, byUser, next))
	}
	// A write marks its author first, so that their next reads go to the primary.
	writes := func(next http.HandlerFunc) http.HandlerFunc {
		return authed(func(w http.ResponseWriter, r *http.Request) {
			reads.Wrote(r.Context(), users.ID(r.Context()))
			next(w, r)
		})
	}
	route(mux, "POST", "/users", ratelimit.Limit(accountLimit, trusted.ByIP, u.Create))
	route(mux, "POST", "/login", ratelimit.Limit(accountLimit, trusted.ByIP, u.Login))
	route(mux, "POST", "/logout", u.Auth(u.Logout))
	pr := users.NewProfiles(pool, reads)
	route(mux, "GET", "/me", authed(pr.Me))
	route(mux, "GET", "/users/:handle", u.Maybe(pr.Show))
	route(mux, "GET", "/suggestions", authed(pr.Suggest))
	route(mux, "POST", "/users/:handle/follow", writes(u.Follow))
	route(mux, "DELETE", "/users/:handle/follow", writes(u.Unfollow))
	p := posts.New(pool, reads)
	route(mux, "POST", "/posts", writes(p.Create))
	route(mux, "GET", "/users/:handle/posts", u.Maybe(p.List))
	d, err := drafts.New(pool)
	if err != nil {
		return fmt.Errorf("drafts: %w", err)
	}
	defer d.Close()
	route(mux, "GET", "/drafts", authed(d.List))
	route(mux, "GET", "/drafts/:id", authed(d.Get))
	route(mux, "POST", "/drafts", authed(d.Save))
	route(mux, "PUT", "/drafts/:id", authed(d.Save))
	route(mux, "POST", "/drafts/:id/publish", writes(d.Publish))
	suggestions := ideas.New(pool, os.Getenv("AI_ENDPOINT"), os.Getenv("AI_MODEL"), os.Getenv("AI_API_KEY"))
	route(mux, "POST", "/ideas", authed(ratelimit.Limit(ideaLimit, byUser, suggestions.Suggest)))
	l := likes.New(pool)
	l.UseOutbox = os.Getenv("RABBITMQ_URL") != ""
	route(mux, "POST", "/posts/:id/like", writes(l.Like))
	route(mux, "DELETE", "/posts/:id/like", writes(l.Unlike))
	n := notify.New(pool, rdb)
	route(mux, "GET", "/notifications", authed(n.List))
	route(mux, "GET", "/notifications/unread", authed(n.Unread))
	route(mux, "POST", "/notifications/read", writes(n.Read))
	f := feed.New(pool, timelines)
	route(mux, "GET", "/feed", authed(f.List))
	hub := live.NewHub()
	go hub.Subscribe(ctx, rdb)
	metrics.Gauge(reg, "pulsefeed_live_streams", "Streams that are open on this server.", hub.Open)
	metrics.Counter(reg, "pulsefeed_live_dropped_total", "Streams we let go of.", hub.Dropped)
	lv := &live.Handler{Done: ctx.Done(), Hub: hub, User: users.ID, Missed: n.Since}
	route(mux, "GET", "/live", authed(lv.Stream))
	measured := metrics.NewHTTP(reg)

	srv := &http.Server{
		Addr:              addr,
		Handler:           measured.Wrap(ratelimit.Limit(perIP, trusted.ByIP, mux.ServeHTTP)),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       time.Minute,
	}
	errc := make(chan error, 2)
	go func() { errc <- srv.ListenAndServe() }()
	// the private port outlives the signal: it says "not ready" while we shut down
	life, end := context.WithCancel(context.Background())
	defer end()
	go func() {
		if err := metrics.Serve(life, private, reg, hl.Routes); err != nil {
			errc <- err
		}
	}()
	slog.Info("listening", "addr", addr, "private", private)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		stop()
	}
	slog.Info("shutting down")
	hl.Leave()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

// limiter makes a rate limiter from two settings, or from their defaults. For "ip",
// IP_BURST is how many requests may come at once, and IP_PER_MINUTE is the steady rate.
// The buckets live in Redis, and in this server's memory while Redis is away.
func limiter(rdb *redis.Client, name string, burst, perMinute int) (*ratelimit.Fallback, error) {
	var err error
	if burst, err = setting(strings.ToUpper(name)+"_BURST", burst); err != nil {
		return nil, err
	}
	if perMinute, err = setting(strings.ToUpper(name)+"_PER_MINUTE", perMinute); err != nil {
		return nil, err
	}
	shared := ratelimit.NewShared(rdb, name, burst, perMinute)
	return ratelimit.NewFallback(shared, ratelimit.New(name, burst, perMinute)), nil
}

// setting reads a positive whole number from the environment, or takes the default.
func setting(env string, def int) (int, error) {
	n, err := strconv.Atoi(cmp.Or(os.Getenv(env), strconv.Itoa(def)))
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s: %q is not a positive number", env, os.Getenv(env))
	}
	return n, nil
}

// proxies reads TRUSTED_PROXIES: the addresses our load balancers connect from, as
// prefixes like 10.0.0.0/8 with commas between them. Nobody else is believed about
// X-Forwarded-For.
func proxies() (ratelimit.Proxies, error) {
	var ps ratelimit.Proxies
	for s := range strings.SplitSeq(os.Getenv("TRUSTED_PROXIES"), ",") {
		if s = strings.TrimSpace(s); s == "" {
			continue
		}
		p, err := netip.ParsePrefix(s)
		if err != nil {
			return nil, fmt.Errorf("TRUSTED_PROXIES: %w", err)
		}
		ps = append(ps, p)
	}
	return ps, nil
}
