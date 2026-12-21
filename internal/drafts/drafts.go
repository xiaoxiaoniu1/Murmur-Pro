// Package drafts keeps unpublished posts private and publishes a specific version once.
package drafts

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/httpx"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/posts"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/users"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

type Handler struct {
	db      *pgxpool.Pool
	adapter *sql.DB
	reads   *gorm.DB
}

func New(db *pgxpool.Pool) (*Handler, error) {
	// OpenDBFromPool returns idle connections to pgx so writes can use them too.
	adapter := stdlib.OpenDBFromPool(db)
	reads, err := gorm.Open(postgres.New(postgres.Config{Conn: adapter}), &gorm.Config{
		DisableAutomaticPing: true,                                  // the primary pool already passed its startup check
		Logger:               logger.Default.LogMode(logger.Silent), // errors go through httpx
	})
	if err != nil {
		adapter.Close()
		return nil, err
	}
	return &Handler{db: db, adapter: adapter, reads: reads}, nil
}

func (h *Handler) Close() error { return h.adapter.Close() }

type draft struct {
	ID        int64     `json:"id"`
	Body      string    `json:"body"`
	SourceIDs []int64   `json:"source_ids" gorm:"column:source_ids;serializer:json"`
	Version   int32     `json:"version"`
	UpdatedAt time.Time `json:"updated_at"`
	PostID    *int64    `json:"published_post_id" gorm:"column:published_post_id"`
}

const columns = `id, body, source_ids, version, updated_at, published_post_id`

func (d *draft) scan(row pgx.Row) error {
	return row.Scan(&d.ID, &d.Body, &d.SourceIDs, &d.Version, &d.UpdatedAt, &d.PostID)
}

func idFrom(r *http.Request) int64 {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		return 0
	}
	return id
}

var (
	errConflict = errors.New("draft changed or already published, reload it before continuing")
	errSource   = errors.New("sources must be distinct existing posts")
	errSession  = errors.New("session expired")
)

func respond(w http.ResponseWriter, r *http.Request, status int, v any, err error) {
	switch {
	case err == nil:
		httpx.JSON(w, status, v)
	case errors.Is(err, pgx.ErrNoRows), errors.Is(err, gorm.ErrRecordNotFound):
		httpx.Error(w, http.StatusNotFound, "draft not found")
	case errors.Is(err, errConflict):
		httpx.Error(w, http.StatusConflict, errConflict.Error())
	case errors.Is(err, errSource):
		httpx.Error(w, http.StatusUnprocessableEntity, errSource.Error())
	case errors.Is(err, errSession):
		httpx.Error(w, http.StatusUnauthorized, errSession.Error())
	default:
		httpx.ServerError(w, r, err)
	}
}

func (h *Handler) owned(ctx context.Context) *gorm.DB {
	// database/sql has no native bigint[] destination. Decode JSON on reads only.
	return h.reads.WithContext(ctx).Table("drafts").
		Select("id, body, array_to_json(source_ids) AS source_ids, version, updated_at, published_post_id").
		Where("user_id = ?", users.ID(ctx))
}

func (h *Handler) List(w http.ResponseWriter, r *http.Request) {
	var list []draft
	err := h.owned(r.Context()).Where("published_post_id IS NULL").
		Order("updated_at DESC, id DESC").Limit(50).Find(&list).Error
	respond(w, r, http.StatusOK, map[string]any{"drafts": list}, err)
}

func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	type source struct {
		ID     int64  `json:"id"`
		Handle string `json:"handle"`
		Body   string `json:"body"`
	}
	var result struct {
		draft
		Sources []source `json:"sources"`
	}
	err := h.owned(ctx).Where("id = ?", idFrom(r)).Take(&result.draft).Error
	result.Sources = []source{}
	if err == nil && len(result.SourceIDs) > 0 {
		// Preserve the author's order, even if the draft changes between reads.
		order := clause.Expr{SQL: "array_position(ARRAY[?]::bigint[], p.id)",
			Vars: []any{result.SourceIDs}, WithoutParentheses: true}
		err = h.reads.WithContext(ctx).Table("posts AS p").Select("p.id, u.handle, p.body").
			Joins("JOIN users AS u ON u.id = p.user_id").Where("p.id IN ?", result.SourceIDs).
			Clauses(clause.OrderBy{Expression: order}).Find(&result.Sources).Error
	}
	respond(w, r, http.StatusOK, result, err)
}

// All posted content is public in PulseFeed. Drafts are never reference candidates.
func checkSources(ctx context.Context, tx pgx.Tx, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	var count int
	if err := tx.QueryRow(ctx, `select count(*) from posts where id = any($1)`, ids).Scan(&count); err != nil {
		return err
	}
	if count != len(ids) {
		return errSource
	}
	return nil
}

func (h *Handler) Save(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Body      string  `json:"body"`
		SourceIDs []int64 `json:"source_ids"`
		Version   int32   `json:"version"`
	}
	create := r.Method == http.MethodPost
	if err := httpx.Decode(w, r, &in); err != nil || strings.TrimSpace(in.Body) == "" || !posts.ValidBody(in.Body) ||
		len(in.SourceIDs) > 3 || (!create && in.Version < 1) {
		httpx.Error(w, http.StatusBadRequest, "expected 1 to 280 characters, up to 3 sources and a version when editing")
		return
	}
	if in.SourceIDs == nil {
		in.SourceIDs = []int64{}
	}
	ctx := r.Context()
	user := users.ID(ctx)
	var result draft
	status := http.StatusOK
	err := pgx.BeginFunc(ctx, h.db, func(tx pgx.Tx) error {
		if err := checkSources(ctx, tx, in.SourceIDs); err != nil {
			return err
		}
		if create {
			status = http.StatusCreated
			return result.scan(tx.QueryRow(ctx, `insert into drafts (user_id, body, source_ids)
				values ($1,$2,$3) returning `+columns, user, in.Body, in.SourceIDs))
		}
		err := result.scan(tx.QueryRow(ctx, `update drafts
			set body=$1, source_ids=$2, version=version+1, updated_at=now()
			where id=$3 and user_id=$4 and version=$5 and published_post_id is null
			returning `+columns, in.Body, in.SourceIDs, idFrom(r), user, in.Version))
		if errors.Is(err, pgx.ErrNoRows) {
			// Only an owner may learn that this draft has a different version.
			var exists bool
			if e := tx.QueryRow(ctx, `select exists (select 1 from drafts where id=$1 and user_id=$2)`,
				idFrom(r), user).Scan(&exists); e != nil {
				return e
			}
			if exists {
				return errConflict
			}
		}
		return err
	})
	respond(w, r, status, result, err)
}

// Publish is the user's confirmation. The only publishable body is the saved version.
// A locked draft is also the receipt for retries after a lost HTTP response.
func (h *Handler) Publish(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Version int32 `json:"version"`
	}
	if err := httpx.Decode(w, r, &in); err != nil || in.Version < 1 {
		httpx.Error(w, http.StatusBadRequest, "confirm a specific draft version")
		return
	}
	ctx := r.Context()
	user := users.ID(ctx)
	var post posts.Post
	status := http.StatusCreated
	err := pgx.BeginFunc(ctx, h.db, func(tx pgx.Tx) error {
		var d draft
		if err := d.scan(tx.QueryRow(ctx, `select `+columns+` from drafts
			where id=$1 and user_id=$2 for update`, idFrom(r), user)); err != nil {
			return err
		}
		if err := users.CheckSession(ctx, tx); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return errSession
			}
			return err
		}
		if d.Version != in.Version {
			return errConflict
		}
		if d.PostID != nil {
			status = http.StatusOK
			return tx.QueryRow(ctx, `select id, user_id, body, created_at from posts where id=$1 and user_id=$2`,
				*d.PostID, user).Scan(&post.ID, &post.UserID, &post.Body, &post.CreatedAt)
		}
		if err := checkSources(ctx, tx, d.SourceIDs); err != nil {
			return err
		}
		var err error
		post, err = posts.Insert(ctx, tx, user, d.Body)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `update drafts set published_post_id=$1, updated_at=now() where id=$2`, post.ID, d.ID)
		return err
	})
	respond(w, r, status, post, err)
}
