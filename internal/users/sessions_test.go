package users

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
)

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
