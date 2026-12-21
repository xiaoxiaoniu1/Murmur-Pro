package drafts

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/posts"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/users"
)

func TestPrivateDraftLifecycle(t *testing.T) {
	db := testdb.New(t)
	ctx := t.Context()
	for _, key := range []string{"alice", "bob"} {
		hash := sha256.Sum256([]byte(key))
		if _, err := db.Exec(ctx, `insert into users(handle,token_hash) values ($1,$2)`, key, hash[:]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, `insert into posts(user_id,body) values (2,'original')`); err != nil {
		t.Fatal(err)
	}
	h, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	u := users.New(db, nil)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /drafts", u.Auth(h.List))
	mux.HandleFunc("GET /drafts/{id}", u.Auth(h.Get))
	mux.HandleFunc("POST /drafts", u.Auth(h.Save))
	mux.HandleFunc("PUT /drafts/{id}", u.Auth(h.Save))
	mux.HandleFunc("POST /drafts/{id}/publish", u.Auth(h.Publish))
	call := func(key, method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		res := httptest.NewRecorder()
		mux.ServeHTTP(res, req)
		return res
	}
	want := func(res *httptest.ResponseRecorder, code int) string {
		t.Helper()
		if res.Code != code {
			t.Fatalf("got %d: %s, want %d", res.Code, res.Body, code)
		}
		return res.Body.String()
	}
	const list = "/drafts"
	const item = "/drafts/1"
	const publish = item + "/publish"
	want(call("", "GET", list, ""), 401)
	want(call("alice", "POST", list, `{"body":"  "}`), 400)
	want(call("alice", "POST", list, `{"body":"`+strings.Repeat("读", 281)+`"}`), 400)
	want(call("alice", "POST", list, `{"body":"hello","source_ids":[1,1]}`), 422)
	want(call("alice", "POST", list, `{"body":"hello","source_ids":[2]}`), 422)
	want(call("alice", "POST", list, `{"body":"`+strings.Repeat("读", 280)+`","source_ids":[1]}`), 201)
	detail := want(call("alice", "GET", item, ""), 200)
	if !strings.Contains(detail, `"handle":"bob"`) || !strings.Contains(detail, `"body":"original"`) {
		t.Fatal("missing source")
	}
	empty := func(key string) {
		t.Helper()
		if got := want(call(key, "GET", list, ""), 200); strings.TrimSpace(got) != `{"drafts":[]}` {
			t.Fatalf("unexpected list %s", got)
		}
	}
	empty("bob")
	want(call("bob", "GET", item, ""), 404)
	want(call("bob", "PUT", item, `{"version":1,"body":"overwrite"}`), 404)
	want(call("bob", "POST", publish, `{"version":1}`), 404)
	want(call("alice", "PUT", item, `{"version":2147483648,"body":"too large"}`), 400)

	// Two tabs save the same revision. Only the winning edit can be confirmed.
	results := make(chan *httptest.ResponseRecorder, 8)
	for i := range 2 {
		go func() { results <- call("alice", "PUT", item, fmt.Sprintf(`{"version":1,"body":"edit %d"}`, i)) }()
	}
	a, b := <-results, <-results
	if a.Code != 200 {
		a, b = b, a
	}
	var saved draft
	if err := json.Unmarshal([]byte(want(a, 200)), &saved); err != nil || saved.Version != 2 {
		t.Fatalf("edit: %v, %v", saved, err)
	}
	want(b, 409)
	want(call("alice", "POST", publish, `{"version":1}`), 409)
	const confirm = `{"version":2}`

	// Force Enqueue to fail after the post insert. Nothing may commit.
	if _, err := db.Exec(ctx, `alter table jobs add constraint reject_fanout check (kind <> 'fanout')`); err != nil {
		t.Fatal(err)
	}
	res := call("alice", "POST", publish, confirm)
	if _, err := db.Exec(ctx, `alter table jobs drop constraint reject_fanout`); err != nil {
		t.Fatal(err)
	}
	want(res, 500)
	var clean bool
	if err := db.QueryRow(ctx, `select not exists(select 1 from posts where user_id=1)
		and (select published_post_id is null from drafts where id=1)`).Scan(&clean); err != nil || !clean {
		t.Fatalf("rollback: %v, %v", clean, err)
	}

	// A racing retry must read the same receipt, even if the first response was lost.
	for range 8 {
		go func() { results <- call("alice", "POST", publish, confirm) }()
	}
	var id int64
	created := 0
	for range 8 {
		r := <-results
		if r.Code == 201 {
			created++
		} else {
			want(r, 200)
		}
		var post posts.Post
		if err := json.Unmarshal(r.Body.Bytes(), &post); err != nil || post.ID == 0 || post.Body != saved.Body || (id != 0 && id != post.ID) {
			t.Fatalf("publish response: %v, %v", post, err)
		}
		id = post.ID
	}
	var count, jobs int
	err = db.QueryRow(ctx, `select (select count(*) from posts where user_id=1),
		(select count(*) from jobs where kind='fanout' and (payload->>'post')::bigint=$1)`, id).Scan(&count, &jobs)
	if err != nil || created != 1 || count != 1 || jobs != 1 {
		t.Fatalf("created=%d posts=%d jobs=%d err=%v", created, count, jobs, err)
	}
	empty("alice")
	var receipt draft
	if err := json.Unmarshal([]byte(want(call("alice", "GET", item, ""), 200)), &receipt); err != nil ||
		receipt.PostID == nil || *receipt.PostID != id || receipt.Version != 2 {
		t.Fatalf("published receipt: %v, %v", receipt, err)
	}
	want(call("alice", "PUT", item, `{"version":2,"body":"rewrite"}`), 409)
}

func TestDraftReads(t *testing.T) {
	db := testdb.New(t)
	hash := sha256.Sum256([]byte("alice"))
	if _, err := db.Exec(t.Context(), `insert into users(handle,token_hash) values ('alice',$1),('bob','other')`, hash[:]); err != nil {
		t.Fatal(err)
	}
	// Tie the timestamps. Only the 50 newest open drafts of this owner may appear.
	if _, err := db.Exec(t.Context(), `
		insert into posts(user_id,body) values (1,'first'),(2,'second');
		insert into drafts(user_id,body) select 1, 'read' from generate_series(1,51);
		update drafts set source_ids='{2,1}', version=3 where id=51;
		insert into drafts(user_id,body,published_post_id) values (1,'done',1),(2,'private',null)`); err != nil {
		t.Fatal(err)
	}
	h, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	u := users.New(db, nil)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /drafts", u.Auth(h.List))
	mux.HandleFunc("GET /drafts/{id}", u.Auth(h.Get))
	get := func(path string, out any) {
		t.Helper()
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("Authorization", "Bearer alice")
		res := httptest.NewRecorder()
		mux.ServeHTTP(res, req)
		if res.Code != http.StatusOK || json.Unmarshal(res.Body.Bytes(), out) != nil {
			t.Fatalf("%s: %d %s", path, res.Code, res.Body)
		}
	}
	var page struct{ Drafts []draft }
	get("/drafts", &page)
	if len(page.Drafts) != 50 || page.Drafts[0].ID != 51 || page.Drafts[49].ID != 2 ||
		page.Drafts[0].Version != 3 || !slices.Equal(page.Drafts[0].SourceIDs, []int64{2, 1}) ||
		page.Drafts[1].SourceIDs == nil || page.Drafts[0].UpdatedAt.IsZero() {
		t.Fatalf("bad page: %+v", page)
	}
	var detail struct {
		Sources []struct {
			ID     int64
			Handle string
		}
	}
	get("/drafts/51", &detail)
	if len(detail.Sources) != 2 || detail.Sources[0].ID != 2 || detail.Sources[0].Handle != "bob" || detail.Sources[1].ID != 1 {
		t.Fatalf("source order: %+v", detail)
	}
	get("/drafts/1", &detail)
	if detail.Sources == nil || len(detail.Sources) != 0 {
		t.Fatalf("expected empty sources: %+v", detail)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Ping(t.Context()); err != nil {
		t.Fatalf("closing the SQL adapter closed the shared pool: %v", err)
	}
}
