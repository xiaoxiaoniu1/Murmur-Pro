package users

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/httpx"
	"golang.org/x/crypto/argon2"
)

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
	_, err = h.db.Exec(r.Context(), `
		with expired as (delete from sessions where user_id = $1 and expires_at <= now())
		insert into sessions (user_id, token_hash) values ($1, $2)`, id, hash)
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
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
	}
	w.WriteHeader(http.StatusNoContent)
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
