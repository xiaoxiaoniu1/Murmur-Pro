// Command lab compares two disposable copies of the draft list. It never imports
// the application or runs migrations against its database.
package main

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
)

//go:embed seed.sql
var seed string

//go:embed open.sql
var openDrafts string

const create = `CREATE TABLE lab_drafts (
    id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL, body VARCHAR(280) NOT NULL,
    version INTEGER NOT NULL DEFAULT 1, updated_at TIMESTAMP NOT NULL,
    published_post_id BIGINT NULL
)`

type draft struct {
	id, version int
	body        string
}

func main() {
	pgURL, myDSN := os.Getenv("LAB_PG_URL"), os.Getenv("LAB_MYSQL_DSN")
	if pgURL == "" || myDSN == "" {
		log.Fatal("both LAB_PG_URL and LAB_MYSQL_DSN are required (see docs/v2.md)")
	}
	pg, err := exercise("pgx", pgURL)
	if err != nil {
		log.Fatal("PostgreSQL: ", err)
	}
	my, err := exercise("mysql", myDSN)
	if err != nil {
		log.Fatal("MySQL: ", err)
	}
	if !slices.Equal(pg, my) {
		log.Fatal("ordered rows differ between engines")
	}
	fmt.Printf("PASS: identical %d rows, first id=%d, last id=%d\n", len(pg), pg[0].id, pg[len(pg)-1].id)
}

func exercise(driver, dsn string) (_ []draft, err error) {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	check, ddl, analyze := "SELECT current_database(), version()", create, "ANALYZE lab_drafts"
	index := `CREATE INDEX lab_open_idx ON lab_drafts (user_id, updated_at DESC, id DESC)
	          WHERE published_post_id IS NULL`
	if driver == "mysql" {
		check, ddl, analyze = "SELECT database(), version()", create+" ENGINE=InnoDB", "ANALYZE TABLE lab_drafts"
		index = `CREATE INDEX lab_open_idx ON lab_drafts (user_id, published_post_id, updated_at DESC, id DESC)`
	}
	var name, version string
	if err := db.QueryRowContext(ctx, check).Scan(&name, &version); err != nil {
		return nil, err
	}
	if name != "pulsefeed_lab" {
		return nil, errors.New("only the isolated pulsefeed_lab database is allowed")
	}
	fmt.Println(version)
	// No IF NOT EXISTS: a failed CREATE must never lead to a DROP.
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		return nil, err
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, dropErr := db.ExecContext(cleanup, "DROP TABLE lab_drafts")
		err = errors.Join(err, dropErr)
	}()
	if _, err := db.ExecContext(ctx, seed); err != nil {
		return nil, err
	}
	before, err := inspect(ctx, db, analyze, false)
	if err != nil {
		return nil, err
	}
	if _, err := db.ExecContext(ctx, index); err != nil {
		return nil, err
	}
	after, err := inspect(ctx, db, analyze, true)
	if err != nil {
		return nil, err
	}
	if len(after) != 50 || !slices.Equal(before, after) {
		return nil, errors.New("expected 50 identical ordered drafts before and after indexing")
	}
	return after, race(ctx, db)
}

func inspect(ctx context.Context, db *sql.DB, analyze string, indexed bool) ([]draft, error) {
	if _, err := db.ExecContext(ctx, analyze); err != nil {
		return nil, err
	}
	plan, err := db.QueryContext(ctx, "EXPLAIN ANALYZE "+openDrafts)
	if err != nil {
		return nil, err
	}
	defer plan.Close()
	fmt.Printf("indexed=%t\n", indexed)
	used := false
	for plan.Next() {
		var line string
		if err := plan.Scan(&line); err != nil {
			return nil, err
		}
		fmt.Println(line)
		used = used || strings.Contains(line, "lab_open_idx")
	}
	if err := plan.Err(); err != nil {
		return nil, err
	}
	if used != indexed {
		return nil, errors.New("unexpected use of lab_open_idx, inspect the plan above")
	}
	rows, err := db.QueryContext(ctx, openDrafts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []draft
	for rows.Next() {
		var d draft
		if err := rows.Scan(&d.id, &d.body, &d.version); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// Hold the row in A while B tries to lock it. NOWAIT makes the race deterministic.
func race(ctx context.Context, db *sql.DB) error {
	const lock = "SELECT version FROM lab_drafts WHERE id=41 AND user_id=42 FOR UPDATE"
	const edit = `UPDATE lab_drafts SET version=version+1
		WHERE id=41 AND user_id=42 AND version=1 AND published_post_id IS NULL`
	a, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer a.Rollback()
	var version int
	if err := a.QueryRowContext(ctx, lock).Scan(&version); err != nil {
		return err
	}
	b, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	err = b.QueryRowContext(ctx, lock+" NOWAIT").Scan(&version)
	if rollbackErr := b.Rollback(); rollbackErr != nil {
		return rollbackErr
	}
	var pg *pgconn.PgError
	var my *mysql.MySQLError
	if !(errors.As(err, &pg) && pg.Code == "55P03" || errors.As(err, &my) && my.Number == 3572) {
		return fmt.Errorf("expected NOWAIT lock conflict, got %v", err)
	}
	fmt.Println("expected lock conflict:", err)
	if _, err := a.ExecContext(ctx, edit); err != nil {
		return err
	}
	if err := a.Commit(); err != nil {
		return err
	}
	stale, err := db.ExecContext(ctx, edit)
	if err != nil {
		return err
	}
	n, err := stale.RowsAffected()
	if err != nil {
		return err
	}
	if err := db.QueryRowContext(ctx, "SELECT version FROM lab_drafts WHERE id=41").Scan(&version); err != nil {
		return err
	}
	if n != 0 || version != 2 {
		return fmt.Errorf("stale edit affected %d rows, final version=%d", n, version)
	}
	fmt.Println("stale edit affected 0 rows, final version=2")
	return nil
}
