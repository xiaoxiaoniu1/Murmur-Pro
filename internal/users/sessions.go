package users

import (
	"context"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/httpx"
	"golang.org/x/crypto/argon2"
)

const sessionCacheTimeout = 250 * time.Millisecond

// SetSessionCache enables shared password sessions. Configure it before serving requests.
func (h *Handler) SetSessionCache(rdb *redis.Client) {
	h.rdb = rdb
}

func sessionCacheKey(hash []byte) string {
	return "pulsefeed:session:" + hex.EncodeToString(hash)
}

func (h *Handler) cacheSession(ctx context.Context, hash []byte, id int64, expires time.Time) {
	if h.rdb == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, sessionCacheTimeout)
	defer cancel()
	key := sessionCacheKey(hash)
	value := strconv.FormatInt(id, 10) + ":" + strconv.FormatInt(expires.UnixMilli(), 10)
	// Install the value and its absolute expiry together, or neither.
	_, _ = h.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, key, value, 0)
		p.PExpireAt(ctx, key, expires)
		return nil
	})
}

func (h *Handler) cachedSession(ctx context.Context, hash []byte) (session, bool) {
	ctx, cancel := context.WithTimeout(ctx, sessionCacheTimeout)
	defer cancel()
	value, err := h.rdb.Get(ctx, sessionCacheKey(hash)).Result()
	if err != nil {
		return session{}, false
	}
	user, millis, ok := strings.Cut(value, ":")
	id, err := strconv.ParseInt(user, 10, 64)
	if !ok || err != nil || id <= 0 {
		return session{}, false
	}
	ms, err := strconv.ParseInt(millis, 10, 64)
	until := time.UnixMilli(ms)
	if err != nil || !h.now().Before(until) {
		return session{}, false
	}
	return session{user: id, until: until}, true
}

func (h *Handler) lookupSession(ctx context.Context, hash []byte) (id int64, expires *time.Time, err error) {
	if h.rdb == nil {
		err = h.db.QueryRow(ctx, `
			select id, null::timestamptz from users where token_hash = $1
			union all
			select user_id, expires_at from sessions where token_hash = $1 and expires_at > now()`,
			hash).Scan(&id, &expires)
		return
	}
	if s, ok := h.cachedSession(ctx, hash); ok {
		return s.user, &s.until, nil
	}

	// Hold a shared row lock until the refill finishes. A concurrent Logout
	// must delete the row and the cache key after this write, never before it.
	err = pgx.BeginFunc(ctx, h.db, func(tx pgx.Tx) error {
		var exp time.Time
		sErr := tx.QueryRow(ctx, `
			select user_id, expires_at from sessions
			where token_hash = $1 and expires_at > now()
			for share`, hash).Scan(&id, &exp)
		if sErr == nil {
			expires = &exp
			h.cacheSession(ctx, hash, id, exp)
			return nil
		}
		if !errors.Is(sErr, pgx.ErrNoRows) {
			return sErr
		}
		return tx.QueryRow(ctx, `select id from users where token_hash = $1`, hash).Scan(&id)
	})
	return
}

func validPassword(s string) bool {
	n := utf8.RuneCountInString(s)
	return n >= 15 && n <= 128
}

// Limit concurrent hashes. Each uses 19 MiB with the parameters in migration 0010.
func (h *Handler) derive(password string, salt []byte) []byte {
	select {
	case h.hashSlots <- struct{}{}:
		defer func() { <-h.hashSlots }()
		return argon2.IDKey([]byte(password), salt, 2, 19*1024, 1, 32)
	default:
		return nil
	}
}

func (h *Handler) Login(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Handle   string `json:"handle"`
		Password string `json:"password"`
	}
	if err := httpx.Decode(w, r, &in); err != nil || !validHandle.MatchString(in.Handle) {
		httpx.Error(w, http.StatusBadRequest, "invalid login request")
		return
	}
	if !validPassword(in.Password) {
		httpx.Error(w, http.StatusUnauthorized, "invalid handle or password")
		return
	}

	var id int64
	var stored []byte
	err := h.db.QueryRow(r.Context(), `
		select id, password_hash from users where handle = $1 and password_hash is not null`,
		in.Handle).Scan(&id, &stored)
	if errors.Is(err, pgx.ErrNoRows) {
		// Unknown and key-only accounts still do a full password check.
		stored = make([]byte, 48)
	} else if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	digest := h.derive(in.Password, stored[:16])
	if digest == nil {
		httpx.Error(w, http.StatusTooManyRequests, "please retry later")
		return
	}
	if subtle.ConstantTimeCompare(digest, stored[16:]) != 1 || id == 0 {
		httpx.Error(w, http.StatusUnauthorized, "invalid handle or password")
		return
	}
	token, hash := newToken()
	var expires time.Time
	err = h.db.QueryRow(r.Context(), `
		with expired as (delete from sessions where user_id = $1 and expires_at <= now())
		insert into sessions (user_id, token_hash) values ($1, $2) returning expires_at`, id, hash).Scan(&expires)
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	h.cacheSession(r.Context(), hash, id, expires)
	w.Header().Set("Cache-Control", "no-store")
	httpx.JSON(w, http.StatusOK, map[string]any{
		"id": id, "handle": in.Handle, "token": token, "session": true,
	})
}

// Logout revokes this session only. A legacy key is the account's only credential.
func (h *Handler) Logout(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if hash, ok := ctx.Value(sessionKey{}).([]byte); ok {
		_, err := h.db.Exec(ctx, `delete from sessions where token_hash = $1 and user_id = $2`, hash, ID(ctx))
		if err != nil {
			httpx.ServerError(w, r, err)
			return
		}
		if h.rdb != nil {
			// Retry DEL even when an earlier attempt already removed the SQL row.
			brief, cancel := context.WithTimeout(context.WithoutCancel(ctx), sessionCacheTimeout)
			defer cancel()
			if err := h.rdb.Del(brief, sessionCacheKey(hash)).Err(); err != nil {
				httpx.ServerError(w, r, err)
				return
			}
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

// PruneExpiredSessions removes at most limit expired sessions in one batch.
func PruneExpiredSessions(ctx context.Context, db *pgxpool.Pool, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}
	tag, err := db.Exec(ctx, `
		delete from sessions where token_hash in (
			select token_hash from sessions where expires_at <= now()
			limit $1 for update skip locked
		)`, limit)
	return tag.RowsAffected(), err
}

// CheckSession serializes publication with logout until the caller's transaction ends.
func CheckSession(ctx context.Context, tx pgx.Tx) error {
	if ID(ctx) == 0 {
		return pgx.ErrNoRows
	}
	hash, ok := ctx.Value(sessionKey{}).([]byte)
	if !ok {
		return nil // a legacy key was validated by Auth
	}
	var id int64
	return tx.QueryRow(ctx, `
		select user_id from sessions
		where token_hash = $1 and user_id = $2 and expires_at > clock_timestamp()
		for share`, hash, ID(ctx)).Scan(&id)
}
