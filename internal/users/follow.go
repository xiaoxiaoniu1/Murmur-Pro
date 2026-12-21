package users

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/httpx"
)

// target finds the user named in the path, or answers 404.
func (h *Handler) target(w http.ResponseWriter, r *http.Request) (int64, bool) {
	var id int64
	err := h.db.QueryRow(r.Context(),
		`select id from users where handle = $1`, r.PathValue("handle")).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		httpx.Error(w, http.StatusNotFound, "no such user")
		return 0, false
	}
	if err != nil {
		httpx.ServerError(w, r, err)
		return 0, false
	}
	return id, true
}

// Follow makes the caller follow the user in the path. Doing it twice is fine.
func (h *Handler) Follow(w http.ResponseWriter, r *http.Request) {
	followee, ok := h.target(w, r)
	if !ok {
		return
	}
	if followee == ID(r.Context()) {
		httpx.Error(w, http.StatusBadRequest, "you can't follow yourself")
		return
	}
	err := h.updateFollows(r.Context(), `
		with added as (
			insert into follows (follower_id, followee_id) values ($1, $2)
			on conflict do nothing
			returning followee_id
		), counted as (
			update users set followers_count = followers_count + 1
			where id in (select followee_id from added)
			returning followers_count
		)
		update users set feed_revision=nextval('feed_revision_seq')
		where id=$1 and exists (select 1 from counted)`,
		ID(r.Context()), followee)
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	// The committed revision invalidates cached data even if Redis is down.
	_ = h.tl.Drop(r.Context(), ID(r.Context()))
	w.WriteHeader(http.StatusNoContent)
}

// Unfollow undoes a follow. Unfollowing someone you don't follow is fine too.
func (h *Handler) Unfollow(w http.ResponseWriter, r *http.Request) {
	followee, ok := h.target(w, r)
	if !ok {
		return
	}
	err := h.updateFollows(r.Context(), `
		with removed as (
			delete from follows where follower_id = $1 and followee_id = $2
			returning followee_id
		), counted as (
			update users set followers_count = followers_count - 1
			where id in (select followee_id from removed)
			returning followers_count
		)
		update users set feed_revision=nextval('feed_revision_seq')
		where id=$1 and exists (select 1 from counted)
		   or (exists (select 1 from counted where followers_count=$3-1)
		       and id in (select follower_id from follows where followee_id=$2))`,
		ID(r.Context()), followee, h.tl.BigThreshold())
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	// The committed revision invalidates cached data even if Redis is down.
	_ = h.tl.Drop(r.Context(), ID(r.Context()))
	w.WriteHeader(http.StatusNoContent)
}

// Concurrent reciprocal follows can lock two users in opposite order. PostgreSQL
// rolls back the entire statement on a deadlock, so retry it once.
func (h *Handler) updateFollows(ctx context.Context, query string, args ...any) error {
	_, err := h.db.Exec(ctx, query, args...)
	var e *pgconn.PgError
	if errors.As(err, &e) && e.Code == "40P01" {
		_, err = h.db.Exec(ctx, query, args...)
	}
	return err
}
