// Package likes is liking a post, and counting the likes.
package likes

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/jobs"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/notify"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/httpx"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/tracing"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/users"
)

type Handler struct {
	db        *pgxpool.Pool
	UseOutbox bool // enable RabbitMQ delivery for like notifications only
}

func New(db *pgxpool.Pool) *Handler {
	return &Handler{db: db}
}

// postID reads the post's id from the path, or answers 404.
func postID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		httpx.Error(w, http.StatusNotFound, "no such post")
		return 0, false
	}
	return id, true
}

// Like makes the caller like the post in the path. Doing it twice is fine.
func (h *Handler) Like(w http.ResponseWriter, r *http.Request) {
	post, ok := postID(w, r)
	if !ok {
		return
	}
	user := users.ID(r.Context())
	err := pgx.BeginFunc(r.Context(), h.db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(r.Context(),
			`insert into likes (post_id, user_id) values ($1, $2) on conflict do nothing`, post, user)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		if h.UseOutbox {
			_, err = tx.Exec(r.Context(), `
				insert into like_outbox (actor_id, post_id, traceparent)
				select $1, id, $3 from posts where id = $2 and user_id <> $1`,
				user, post, tracing.Parent(r.Context()))
		} else {
			err = jobs.Enqueue(r.Context(), tx, notify.Like, notify.LikeArgs{Liker: user, Post: post})
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(r.Context(),
			`insert into like_deltas (post_id, delta) values ($1, 1)`, post)
		return err
	})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" { // foreign_key_violation
		httpx.Error(w, http.StatusNotFound, "no such post")
		return
	}
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// Unlike takes the caller's like back. Without a like, nothing happens.
func (h *Handler) Unlike(w http.ResponseWriter, r *http.Request) {
	post, ok := postID(w, r)
	if !ok {
		return
	}
	user := users.ID(r.Context())
	err := pgx.BeginFunc(r.Context(), h.db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(r.Context(),
			`delete from likes where post_id = $1 and user_id = $2`, post, user)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		_, err = tx.Exec(r.Context(),
			`insert into like_deltas (post_id, delta) values ($1, -1)`, post)
		return err
	})
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// Fold drains available deltas and returns the number of post updates across batches.
func Fold(ctx context.Context, db *pgxpool.Pool) (int64, error) {
	const limit = 2048
	var total int64
	for {
		claimed, changed, err := foldBatch(ctx, db, limit)
		if err != nil {
			return total, err
		}
		total += changed
		if claimed < limit {
			return total, nil
		}
	}
}

// Each batch deletes and applies its deltas atomically. Workers can claim
// disjoint deltas for the same posts, so all lock those posts in ID order.
func foldBatch(ctx context.Context, db *pgxpool.Pool, limit int) (claimed, changed int64, err error) {
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			delete from like_deltas
			where id in (
				select id from like_deltas
				order by id
				limit $1
				for update skip locked
			)
			returning post_id, delta`, limit)
		if err != nil {
			return err
		}
		byPost := make(map[int64]int64)
		for rows.Next() {
			var postID int64
			var delta int16
			if err := rows.Scan(&postID, &delta); err != nil {
				rows.Close()
				return err
			}
			claimed++
			byPost[postID] += int64(delta)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if claimed == 0 {
			return nil
		}

		postIDs := make([]int64, 0, len(byPost))
		for id, sum := range byPost {
			if sum != 0 {
				postIDs = append(postIDs, id)
			}
		}
		if len(postIDs) == 0 {
			return nil
		}
		slices.Sort(postIDs)
		deltas := make([]int64, len(postIDs))
		for i, id := range postIDs {
			deltas[i] = byPost[id]
		}

		lockRows, err := tx.Query(ctx,
			`select id from posts where id = any($1) order by id asc for no key update`, postIDs)
		if err != nil {
			return err
		}
		lockRows.Close()
		if err := lockRows.Err(); err != nil {
			return err
		}

		tag, err := tx.Exec(ctx, `
			update posts p
			set likes_count = p.likes_count + u.n
			from unnest($1::bigint[], $2::bigint[]) as u(id, n)
			where p.id = u.id`, postIDs, deltas)
		if err != nil {
			return err
		}
		changed = tag.RowsAffected()
		return nil
	})
	return claimed, changed, err
}

// FoldEvery folds again and again, until ctx is cancelled.
func FoldEvery(ctx context.Context, db *pgxpool.Pool, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if _, err := Fold(ctx, db); err != nil {
				slog.Error("likes were not folded", "error", err)
			}
		}
	}
}
