package users

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
)

type sessionHook struct {
	t      *testing.T
	key    string
	value  string
	writes []redis.Cmder
	reads  int
}

func (h *sessionHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *sessionHook) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if d, ok := ctx.Deadline(); !ok || time.Until(d) > 250*time.Millisecond {
			h.t.Fatal("missing cache read deadline")
		}
		if cmd.Name() != "get" || cmd.Args()[1] != h.key {
			h.t.Fatalf("unexpected cache read %v", cmd.Args())
		}
		h.reads++
		cmd.(*redis.StringCmd).SetVal(h.value)
		return nil
	}
}

func (h *sessionHook) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if d, ok := ctx.Deadline(); !ok || time.Until(d) > 250*time.Millisecond {
			h.t.Fatal("missing cache write deadline")
		}
		h.writes = cmds
		return nil
	}
}

func TestCachedSession(t *testing.T) {
	h := New(nil, nil) // any accidental SQL lookup fails this test
	h.Remember = time.Minute
	hash := sha256.Sum256([]byte("secret"))
	until := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	key := fmt.Sprintf("pulsefeed:session:%x", hash)
	value := fmt.Sprintf("42:%d", until.UnixMilli())
	hook := &sessionHook{t: t, key: key, value: value}
	rdb := redis.NewClient(&redis.Options{})
	defer rdb.Close()
	rdb.AddHook(hook)
	h.SetSessionCache(rdb)
	h.cacheSession(t.Context(), hash[:], 42, until)
	cmds := hook.writes
	if len(cmds) != 4 || cmds[0].Name() != "multi" || cmds[3].Name() != "exec" ||
		cmds[1].Name() != "set" || cmds[1].Args()[1] != key || cmds[1].Args()[2] != value ||
		cmds[2].Name() != "pexpireat" || cmds[2].Args()[1] != key || cmds[2].Args()[2] != until.UnixMilli() {
		t.Fatalf("unexpected cache transaction %v", cmds)
	}
	req := httptest.NewRequest("GET", "/feed", nil)
	req.Header.Set("Authorization", "Bearer secret")
	rec := httptest.NewRecorder()
	h.Auth(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		got, ok := ctx.Deadline()
		if ID(ctx) != 42 || !ok || !got.Equal(until) || !bytes.Equal(ctx.Value(sessionKey{}).([]byte), hash[:]) {
			t.Fatal("cached session lost identity, deadline or token hash")
		}
		w.WriteHeader(http.StatusNoContent)
	})(rec, req)
	if rec.Code != 204 || hook.reads != 1 || len(h.known) != 0 {
		t.Fatal("password session was not served exclusively from Redis")
	}
	h.remember(sha256.Sum256([]byte("legacy")), 7)
	req.Header.Set("Authorization", "Bearer legacy")
	h.Auth(func(w http.ResponseWriter, r *http.Request) {
		if ID(r.Context()) != 7 || r.Context().Value(sessionKey{}) != nil || hook.reads != 1 {
			t.Fatal("legacy hit did not bypass Redis")
		}
	})(httptest.NewRecorder(), req)
	h.now = func() time.Time { return until }
	for _, bad := range []string{value, "", "42", "42:bad", "1:2:3", "0:9999999999999", "-1:9999999999999"} {
		hook.value = bad
		if _, ok := h.cachedSession(t.Context(), hash[:]); ok {
			t.Errorf("accepted expired or malformed session %q", bad)
		}
	}
}

func TestPasswordBounds(t *testing.T) {
	for _, n := range []int{14, 15, 128, 129} {
		if validPassword(strings.Repeat("读", n)) != (n >= 15 && n <= 128) {
			t.Errorf("password length %d must count runes", n)
		}
	}
	h := New(nil, nil)
	for range cap(h.hashSlots) {
		h.hashSlots <- struct{}{}
	}
	rec := httptest.NewRecorder()
	h.Create(rec, httptest.NewRequest("POST", "/users", strings.NewReader(
		`{"handle":"alice","password":"correct horse battery staple"}`)))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("saturated hasher got %d, want 429", rec.Code)
	}
}

func TestPasswordSessions(t *testing.T) {
	db := testdb.New(t)
	ctx := t.Context()
	a, b := New(db, nil), New(db, nil)
	a.Remember, b.Remember = time.Minute, time.Minute
	me := NewProfiles(db, nil).Me
	call := func(fn http.HandlerFunc, token, data string, want int) string {
		t.Helper()
		req := httptest.NewRequest("POST", "/", strings.NewReader(data))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		fn(rec, req)
		if rec.Code != want {
			t.Fatalf("got status %d, want %d", rec.Code, want)
		}
		return rec.Body.String()
	}
	token := func(s string) string {
		t.Helper()
		var out struct{ Token string }
		if err := json.Unmarshal([]byte(s), &out); err != nil || out.Token == "" {
			t.Fatal("missing token")
		}
		return out.Token
	}
	const alice = `{"handle":"alice","password":"correct horse battery staple"}`
	for _, bad := range []string{"null", `""`, `"12345678901234"`, `"` + strings.Repeat("读", 129) + `"`} {
		call(a.Create, "", `{"handle":"alice","password":`+bad+`}`, 400)
	}
	one := token(call(a.Create, "", alice, 201))
	call(a.Create, "", alice, 409)
	call(a.Login, "", `{"handle":"alice","password":"incorrect password"}`, 401)
	call(a.Login, "", `{"handle":"nobody","password":"incorrect password"}`, 401)
	two := token(call(b.Login, "", alice, 200))
	if one == two {
		t.Fatal("login reused a session")
	}
	var count int
	err := db.QueryRow(ctx, `select count(*) from sessions s join users u on u.id = s.user_id
		where u.token_hash is null and u.password_hash is not null and s.expires_at > now()`).Scan(&count)
	if err != nil || count != 2 {
		t.Fatalf("got %d sessions for password account, want two: %v", count, err)
	}
	for _, api := range []*Handler{a, b} {
		if !strings.Contains(call(api.Auth(me), one, "", 200), `"session":true`) {
			t.Fatal("missing session flag")
		}
	}

	call(a.Auth(func(w http.ResponseWriter, r *http.Request) {
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if err := CheckSession(r.Context(), tx); err != nil {
			t.Fatalf("valid publish session: %v", err)
		}
	}), one, "", 200)

	// A request authenticated on B must recheck its session before publishing.
	call(b.Auth(func(w http.ResponseWriter, r *http.Request) {
		call(a.Auth(a.Logout), one, "", 204)
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if err := CheckSession(r.Context(), tx); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("publish after logout: %v", err)
		}
	}), one, "", 200)
	call(b.Auth(me), one, "", 401)
	call(a.Auth(me), two, "", 200)
	hash := sha256.Sum256([]byte(two))
	if _, err := db.Exec(ctx, `update sessions set expires_at = now() where token_hash = $1`, hash[:]); err != nil {
		t.Fatal(err)
	}
	call(a.Auth(me), two, "", 401)

	key := token(call(a.Create, "", `{"handle":"bob"}`, 201))
	call(a.Login, "", `{"handle":"bob","password":"incorrect password"}`, 401)
	call(a.Auth(a.Logout), key, "", 204)
	if got := call(b.Auth(me), key, "", 200); strings.Contains(got, "session") {
		t.Fatal("legacy key was treated as an expiring session")
	}
}

func TestSharedSessions(t *testing.T) {
	ctx := t.Context()
	db, rdb := testdb.New(t), testdb.Redis(t)
	a, b := New(db, nil), New(db, nil)
	a.SetSessionCache(rdb)
	b.SetSessionCache(rdb)
	const account = `{"handle":"alice","password":"correct horse battery staple"}`
	call := func(fn http.HandlerFunc, token string, want int) string {
		t.Helper()
		req := httptest.NewRequest("POST", "/", strings.NewReader(account))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		fn(rec, req)
		if rec.Code != want {
			t.Fatalf("got %d, want %d", rec.Code, want)
		}
		var out struct{ Token string }
		if token == "" && (json.Unmarshal(rec.Body.Bytes(), &out) != nil || out.Token == "") {
			t.Fatal("missing token")
		}
		return out.Token
	}
	check := func(token string) string {
		t.Helper()
		hash := sha256.Sum256([]byte(token))
		key := sessionCacheKey(hash[:])
		var expires time.Time
		if err := db.QueryRow(ctx, `select expires_at from sessions where token_hash = $1`, hash[:]).Scan(&expires); err != nil {
			t.Fatal(err)
		}
		if got, err := rdb.PExpireTime(ctx, key).Result(); err != nil || got.Milliseconds() != expires.UnixMilli() {
			t.Fatalf("cache expiry %v, want %v: %v", got, expires, err)
		}
		return key
	}
	one := call(a.Create, "", 201)
	two := call(b.Login, "", 200)
	key := check(one)
	check(two)
	if err := rdb.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}
	me := NewProfiles(db, nil).Me
	call(b.Auth(me), one, 200)
	check(one) // refilled on a miss

	// Drop Redis after authentication so DEL fails after the SQL delete.
	closed := redis.NewClient(rdb.Options())
	closed.Close()
	broken := New(db, nil)
	broken.SetSessionCache(closed)
	call(broken.Auth(me), two, 200) // Redis failure falls back to Postgres
	call(a.Auth(broken.Logout), one, 500)
	call(New(db, nil).Auth(me), one, 401)
	call(a.Auth(a.Logout), one, 204) // retry the failed invalidation
	call(b.Auth(me), one, 401)
	call(b.Auth(me), two, 200)
}

func TestPruneExpiredSessions(t *testing.T) {
	db := testdb.New(t)
	_, err := db.Exec(t.Context(), `
		insert into users (handle, password_hash) values ('alice', repeat('a', 48)::bytea);
		insert into sessions (token_hash, user_id, expires_at) values
			('a', 1, now()), ('b', 1, now()), ('c', 1, now()), ('d', 1, now() + interval '1 hour')`)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []int64{2, 1, 0} {
		if n, err := PruneExpiredSessions(t.Context(), db, 2); err != nil || n != want {
			t.Fatalf("pruned %d, want %d: %v", n, want, err)
		}
	}
	var remaining int
	if err := db.QueryRow(t.Context(), `select count(*) from sessions where token_hash = 'd'`).Scan(&remaining); err != nil || remaining != 1 {
		t.Fatalf("valid sessions left %d: %v", remaining, err)
	}
}
