// Package users is sign-up and bearer tokens.
package users

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/httpx"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/timeline"
)

var validHandle = regexp.MustCompile(`^[a-z0-9_]{3,20}$`)

type Handler struct {
	db *pgxpool.Pool
	tl *timeline.Store

	hashSlots chan struct{}

	// Only legacy keys can be cached. Password sessions always ask Postgres.
	Remember time.Duration
	now      func() time.Time
	known    sync.Map // token hash -> session
}

// A session is what we remember about a token.
type session struct {
	user  int64
	until time.Time
}

func New(db *pgxpool.Pool, tl *timeline.Store) *Handler {
	return &Handler{db: db, tl: tl, now: time.Now, hashSlots: make(chan struct{}, 4)}
}

func newToken() (string, []byte) {
	b := make([]byte, 32)
	rand.Read(b)
	token := base64.RawURLEncoding.EncodeToString(b)
	hash := sha256.Sum256([]byte(token))
	return token, hash[:]
}

// Create signs a user up and answers with a token, shown once.
func (h *Handler) Create(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Handle   string          `json:"handle"`
		Password json.RawMessage `json:"password"`
	}
	if err := httpx.Decode(w, r, &in); err != nil || !validHandle.MatchString(in.Handle) {
		httpx.Error(w, http.StatusBadRequest, "handle must be 3 to 20 of a-z, 0-9 and _")
		return
	}
	token, hash := newToken()
	var id int64
	var err error
	if in.Password == nil {
		err = h.db.QueryRow(r.Context(),
			`insert into users (handle, token_hash) values ($1, $2) returning id`,
			in.Handle, hash).Scan(&id)
	} else {
		var password string
		if json.Unmarshal(in.Password, &password) != nil || !validPassword(password) {
			httpx.Error(w, http.StatusBadRequest, "password must be 15 to 128 characters")
			return
		}
		salt := make([]byte, 16)
		rand.Read(salt)
		digest := h.derive(password, salt)
		if digest == nil {
			httpx.Error(w, http.StatusTooManyRequests, "please retry later")
			return
		}
		// Create the account and its first session atomically.
		err = h.db.QueryRow(r.Context(), `
			with account as (
				insert into users (handle, password_hash) values ($1, $2) returning id
			)
			insert into sessions (user_id, token_hash) select id, $3 from account returning user_id`,
			in.Handle, append(salt, digest...), hash).Scan(&id)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation
		httpx.Error(w, http.StatusConflict, "that handle is taken")
		return
	}
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	out := map[string]any{"id": id, "handle": in.Handle, "token": token}
	if in.Password != nil {
		out["session"] = true
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.JSON(w, http.StatusCreated, out)
}

type ctxKey struct{}
type sessionKey struct{}

// Auth lets a request through only with a valid bearer token.
func (h *Handler) Auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			httpx.Error(w, http.StatusUnauthorized, "missing bearer token")
			return
		}
		hash := sha256.Sum256([]byte(token))
		if s, ok := h.known.Load(hash); ok && h.now().Before(s.(session).until) {
			next(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, s.(session).user)))
			return
		}

		var id int64
		var expires *time.Time
		err := h.db.QueryRow(r.Context(), `
			select id, null::timestamptz from users where token_hash = $1
			union all
			select user_id, expires_at from sessions where token_hash = $1 and expires_at > now()`,
			hash[:]).Scan(&id, &expires)
		if errors.Is(err, pgx.ErrNoRows) {
			httpx.Error(w, http.StatusUnauthorized, "invalid token")
			return
		}
		if err != nil {
			httpx.ServerError(w, r, err)
			return
		}
		ctx := context.WithValue(r.Context(), ctxKey{}, id)
		if expires != nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, *expires)
			defer cancel()
			ctx = context.WithValue(ctx, sessionKey{}, hash[:])
		} else if h.Remember > 0 {
			h.known.Store(hash, session{user: id, until: h.now().Add(h.Remember)})
		}
		next(w, r.WithContext(ctx))
	}
}

// Maybe is Auth for a route that anybody may call. A caller with a token is
// known, and a caller without one is nobody.
func (h *Handler) Maybe(next http.HandlerFunc) http.HandlerFunc {
	known := h.Auth(next)
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			next(w, r)
			return
		}
		known(w, r)
	}
}

// ID returns the id of the user Auth let through.
func ID(ctx context.Context) int64 {
	id, _ := ctx.Value(ctxKey{}).(int64)
	return id
}
