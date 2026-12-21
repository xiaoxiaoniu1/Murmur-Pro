// Package feed is the home feed: the posts of the people you follow.
package feed

import (
	"container/list"
	"context"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/httpx"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/timeline"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/users"
)

// Post is one post in a feed, with its author's handle.
type Post struct {
	ID        int64     `json:"id"`
	Handle    string    `json:"handle"`
	Body      string    `json:"body"`
	CreatedAt time.Time `json:"created_at"`
	Likes     int       `json:"likes"`
	Liked     bool      `json:"liked"` // by the caller
}

// Page is one page of a feed. NextCursor is null on the last page.
type Page struct {
	NextCursor *int64 `json:"next_cursor"`
	Posts      []Post `json:"posts"`
}

type Handler struct {
	db    *pgxpool.Pool
	tl    *timeline.Store
	cache *postCache
}

func New(db *pgxpool.Pool, tl *timeline.Store) *Handler {
	return &Handler{db: db, tl: tl, cache: new(postCache)}
}

// Only immutable fields are shared across readers and requests.
type cachedPost struct {
	ID        int64
	Handle    string
	Body      string
	CreatedAt time.Time
}

const (
	postCacheShards = 16
	postsPerShard   = 1024
)

type postCache [postCacheShards]struct {
	mu    sync.Mutex
	items map[int64]*list.Element
	lru   list.List
}

func (c *postCache) get(id int64) (cachedPost, bool) {
	s := &c[uint64(id)%postCacheShards]
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.items[id]
	if e == nil {
		return cachedPost{}, false
	}
	s.lru.MoveToFront(e)
	return e.Value.(cachedPost), true
}

func (c *postCache) put(p cachedPost) {
	s := &c[uint64(p.ID)%postCacheShards]
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.items[p.ID]; e != nil {
		e.Value = p
		s.lru.MoveToFront(e)
		return
	}
	if s.items == nil {
		s.items = make(map[int64]*list.Element)
	}
	if s.lru.Len() == postsPerShard {
		old := s.lru.Remove(s.lru.Back()).(cachedPost)
		delete(s.items, old.ID)
	}
	s.items[p.ID] = s.lru.PushFront(p)
}

// List returns a page of the caller's home feed, newest first.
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
			httpx.Error(w, http.StatusBadRequest, "cursor must be a post id")
			return
		}
		cursor = id
	}
	// The Redis page can be newer than a replica. Hydrate from the primary
	// so a missing row cannot truncate the cursor.
	user := users.ID(r.Context())
	ids, err := h.tl.Page(r.Context(), user, cursor, limit+1)
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	posts, err := h.hydrate(r.Context(), user, ids)
	if err != nil {
		httpx.ServerError(w, r, err)
		return
	}
	page := Page{Posts: posts}
	if len(posts) > limit {
		page.Posts = posts[:limit]
		page.NextCursor = &posts[limit-1].ID
	}
	httpx.JSON(w, http.StatusOK, page)
}

func (h *Handler) hydrate(ctx context.Context, user int64, ids []int64) ([]Post, error) {
	if len(ids) == 0 {
		return []Post{}, nil
	}
	// Keep a page-local copy so eviction during the query cannot lose content.
	content := make(map[int64]cachedPost, len(ids))
	for _, id := range ids {
		p, ok := h.cache.get(id)
		if !ok {
			return h.loadPosts(ctx, user, ids)
		}
		content[id] = p
	}

	// Only rows still present on the primary belong in the response.
	rows, _ := h.db.Query(ctx, `
		select p.id, p.likes_count,
			exists (select 1 from likes where post_id = p.id and user_id = $2)
		from posts p
		where p.id = any($1)
		order by p.id desc`, ids, user)
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Post, error) {
		var p Post
		err := row.Scan(&p.ID, &p.Likes, &p.Liked)
		c := content[p.ID]
		p.Handle, p.Body, p.CreatedAt = c.Handle, c.Body, c.CreatedAt
		return p, err
	})
}

func (h *Handler) loadPosts(ctx context.Context, user int64, ids []int64) ([]Post, error) {
	rows, _ := h.db.Query(ctx, `
		select p.id, u.handle, p.body, p.created_at, p.likes_count,
			exists (select 1 from likes where post_id = p.id and user_id = $2)
		from posts p
		join users u on u.id = p.user_id
		where p.id = any($1)
		order by p.id desc`, ids, user)
	posts, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Post])
	if err != nil {
		return nil, err
	}
	for _, p := range posts {
		h.cache.put(cachedPost{ID: p.ID, Handle: p.Handle, Body: p.Body, CreatedAt: p.CreatedAt})
	}
	return posts, nil
}
