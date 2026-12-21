// Package notify tells people what happened to their posts.
package notify

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/live"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/httpx"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/users"
)

// Like is the kind of job that tells a post's author about a like.
const Like = "like"

// LikeArgs is that job's payload.
type LikeArgs struct {
	Liker int64 `json:"liker"`
	Post  int64 `json:"post"`
}

type Handler struct {
	db  *pgxpool.Pool
	rdb *redis.Client
}

func New(db *pgxpool.Pool, rdb *redis.Client) *Handler {
	return &Handler{db: db, rdb: rdb}
}

// RunLike handles a Like job: it writes a notification for the post's author.
// Running it twice writes one, and liking your own post writes none.
func (h *Handler) RunLike(ctx context.Context, payload []byte) error {
	var a LikeArgs
	if err := json.Unmarshal(payload, &a); err != nil {
		return err
	}
	n, err := insertLike(ctx, h.db, a)
	if err == nil {
		h.announce(ctx, n)
	}
	return err
}

// ErrUnknownLike identifies a message with no matching outbox event.
var ErrUnknownLike = errors.New("unknown like event")

// RunOutboxLike trusts only the event ID from the queue. PostgreSQL holds
// both the original arguments and the receipt, even across redeliveries.
func (h *Handler) RunOutboxLike(ctx context.Context, eventID pgtype.UUID) error {
	var n likeNotice
	err := pgx.BeginFunc(ctx, h.db, func(tx pgx.Tx) error {
		var a LikeArgs
		var done bool
		err := tx.QueryRow(ctx, `
			select actor_id, post_id, processed_at is not null
			from like_outbox where event_id = $1 for update`, eventID).Scan(&a.Liker, &a.Post, &done)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrUnknownLike
		}
		if err != nil || done {
			return err
		}
		if _, err := tx.Exec(ctx, `update like_outbox set processed_at = now() where event_id = $1`, eventID); err != nil {
			return err
		}
		n, err = insertLike(ctx, tx, a)
		return err
	})
	if err == nil {
		h.announce(ctx, n)
	}
	return err
}

type likeNotice struct {
	author int64
	event  live.Event
}

type querier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func insertLike(ctx context.Context, db querier, a LikeArgs) (likeNotice, error) {
	var id, author int64
	var actor string
	err := db.QueryRow(ctx, `
		with told as (
			insert into notifications (user_id, kind, actor_id, post_id)
			select p.user_id, 'like', $1, p.id
			from posts p
			where p.id = $2 and p.user_id <> $1
			on conflict do nothing
			returning id, user_id
		)
		select told.id, told.user_id, a.handle from told join users a on a.id = $1`,
		a.Liker, a.Post).Scan(&id, &author, &actor)
	if errors.Is(err, pgx.ErrNoRows) {
		return likeNotice{}, nil // own post or already notified
	}
	if err != nil {
		return likeNotice{}, err
	}
	return likeNotice{author, event(id, Like, actor, a.Post)}, nil
}

func (h *Handler) announce(ctx context.Context, n likeNotice) {
	if n.event.ID == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	if err := live.Publish(ctx, h.rdb, n.author, n.event); err != nil {
		slog.Warn("a notification was not announced", "id", n.event.ID, "error", err)
	}
}

// event is a notification, the way a stream sends it.
func event(id int64, kind, actor string, post int64) live.Event {
	data, _ := json.Marshal(map[string]any{"actor": actor, "post_id": post})
	return live.Event{ID: id, Kind: kind, Data: data}
}

// Since returns a user's notifications above an id as events, oldest first.
// It's what a stream sends to a client that was away.
func (h *Handler) Since(ctx context.Context, user, after int64) ([]live.Event, error) {
	rows, _ := h.db.Query(ctx, `
		select n.id, n.kind, a.handle, n.post_id
		from notifications n
		join users a on a.id = n.actor_id
		where n.user_id = $1 and n.id > $2
		order by n.id`, user, after)
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (live.Event, error) {
		var id, post int64
		var kind, actor string
		err := row.Scan(&id, &kind, &actor, &post)
		return event(id, kind, actor, post), err
	})
}

// Notification is one line of a user's list.
type Notification struct {
	ID        int64     `json:"id"`
	Kind      string    `json:"kind"`
	Actor     string    `json:"actor"`
	PostID    int64     `json:"post_id"`
	CreatedAt time.Time `json:"created_at"`
	Unread    bool      `json:"unread"`
	Body      string    `json:"body"` // of the post
}

// Page is one page of notifications. NextCursor is null on the last page.
type Page struct {
	NextCursor    *int64         `json:"next_cursor"`
	Notifications []Notification `json:"notifications"`
}

// List returns a page of the caller's notifications, newest first.
func (h *Handler) List(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit < 1 {
		limit = 20
	}
	limit = min(limit, 100)
	cursor := int64(math.MaxInt64)
	if s := q.Get("cursor"); s != "" {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil || id < 1 {
			httpx.Error(w, http.StatusBadRequest, "cursor must be a notification id")
			return
		}
		cursor = id
	}
	rows, _ := h.db.Query(r.Context(), `
		select n.id, n.kind, a.handle, n.post_id, n.created_at, n.id > u.seen_notification,
			p.body
		from notifications n
		join users a on a.id = n.actor_id
		join users u on u.id = n.user_id
		join posts p on p.id = n.post_id
		where n.user_id = $1 and n.id < $2
		order by n.id desc
		limit $3`, users.ID(r.Context()), cursor, limit+1)
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Notification])
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	page := Page{Notifications: list}
	if len(list) > limit {
		page.Notifications = list[:limit]
		page.NextCursor = &list[limit-1].ID
	}
	httpx.JSON(w, http.StatusOK, page)
}

// MaxUnread is where the unread count stops counting. A client shows it as "99+".
const MaxUnread = 100

// Unread returns how many notifications the caller hasn't seen, up to MaxUnread.
func (h *Handler) Unread(w http.ResponseWriter, r *http.Request) {
	var n int
	err := h.db.QueryRow(r.Context(), `
		select count(*) from (
			select 1
			from notifications
			where user_id = $1 and id > (select seen_notification from users where id = $1)
			limit $2
		) unseen`, users.ID(r.Context()), MaxUnread).Scan(&n)
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]int{"unread": n})
}

// Read marks the caller's notifications as seen, up to the id in the body.
func (h *Handler) Read(w http.ResponseWriter, r *http.Request) {
	var in struct {
		UpTo int64 `json:"up_to"`
	}
	if err := httpx.Decode(w, r, &in); err != nil || in.UpTo < 1 {
		httpx.Error(w, http.StatusBadRequest, "up_to must be a notification id")
		return
	}
	// The marker lands on a notification of their own, and it never moves back.
	_, err := h.db.Exec(r.Context(), `
		update users
		set seen_notification = greatest(seen_notification, (
			select coalesce(max(id), 0) from notifications where user_id = $1 and id <= $2))
		where id = $1`, users.ID(r.Context()), in.UpTo)
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
