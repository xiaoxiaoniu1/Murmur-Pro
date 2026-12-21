package ideas

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/users"
)

func TestSuggestInput(t *testing.T) {
	for _, tc := range []struct {
		model, body string
		want        int
	}{
		{"", `{"topic":"Go"}`, 503},
		{"test", "{", 400},
		{"test", `{"topic":"Go","mode":"publish"}`, 400},
		{"test", `{"topic":"  "}`, 400},
		{"test", `{"topic":"` + strings.Repeat("读", 121) + `"}`, 400},
	} {
		rec := httptest.NewRecorder()
		New(nil, "http://localhost", tc.model, "").Suggest(rec, httptest.NewRequest("POST", "/ideas", strings.NewReader(tc.body)))
		if rec.Code != tc.want {
			t.Errorf("got %d, want %d", rec.Code, tc.want)
		}
	}
}

func completion(w http.ResponseWriter, content string) {
	b, _ := json.Marshal(content)
	fmt.Fprintf(w, `{"choices":[{"message":{"content":%s}}]}`, b)
}

func TestGenerate(t *testing.T) {
	posts := []source{{ID: 7, Handle: "writer_b", Body: "消费端需要去重。"}}
	for _, tc := range []struct {
		name, content string
		want          error
	}{
		{"valid", `{"body":"投递一次就够了吗？","reason":"去重","source_ids":[7]}`, nil},
		{"no match", `{"source_ids":[]}`, errNoSources},
		{"made up", `{"body":"a","reason":"b","source_ids":[7,8]}`, errInvalid},
		{"duplicate", `{"body":"a","reason":"b","source_ids":[7,7]}`, errInvalid},
		{"too long", `{"body":"` + strings.Repeat("读", 281) + `","reason":"b","source_ids":[7]}`, errInvalid},
		{"missing reason", `{"body":"a","source_ids":[7]}`, errInvalid},
		{"invalid", "not JSON", errInvalid},
		{"oversized", strings.Repeat(" ", 65536) + `{"body":"a","reason":"b","source_ids":[7]}`, errInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer provider-key" {
					t.Error("unexpected request")
				}
				completion(w, tc.content)
			}))
			defer s.Close()
			idea, err := (&run{Handler: New(nil, s.URL, "test", "provider-key")}).generate(t.Context(), "消息", posts)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if err == nil && (idea.Body != "投递一次就够了吗？" || len(idea.Sources) != 1 || idea.Sources[0] != posts[0]) {
				t.Fatalf("unexpected result: %+v", idea)
			}
		})
	}
}

func TestGenerateRedirectAndTimeout(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			t.Error("provider request followed a redirect")
			return
		}
		http.Redirect(w, r, "/another", http.StatusTemporaryRedirect)
	}))
	defer s.Close()
	h := &run{Handler: New(nil, s.URL, "test", "provider-key")}
	posts := []source{{ID: 1, Body: "test"}}
	if _, err := h.generate(t.Context(), "test", posts); !errors.Is(err, errInvalid) {
		t.Fatalf("redirect: %v", err)
	}
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if _, err := h.generate(ctx, "test", posts); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline: %v", err)
	}
}

func TestSuggestPublicSources(t *testing.T) {
	db := testdb.New(t)
	u := users.New(db, nil)
	rec := httptest.NewRecorder()
	u.Create(rec, httptest.NewRequest("POST", "/users", strings.NewReader(`{"handle":"reader_a"}`)))
	var user struct{ Token string }
	if err := json.Unmarshal(rec.Body.Bytes(), &user); err != nil || user.Token == "" {
		t.Fatalf("sign up: %s", rec.Body.String())
	}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		payload := string(data)
		for _, secret := range []string{"reader_a", "writer_b", "unrelated", "private draft", user.Token} {
			if strings.Contains(payload, secret) {
				t.Error("private metadata or unrelated post sent")
			}
		}
		if r.Header.Get("Authorization") != "" || !strings.Contains(payload, "本人") || !strings.Contains(payload, "关注") {
			t.Error("unexpected headers or source set")
		}
		completion(w, `{"body":"建议","reason":"依据","source_ids":[2]}`)
	}))
	defer s.Close()
	fn := u.Auth(New(db, s.URL, "test", "").Suggest)
	ask := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/ideas", strings.NewReader(`{"topic":"测试"}`))
		req.Header.Set("Authorization", "Bearer "+user.Token)
		rec := httptest.NewRecorder()
		fn(rec, req)
		return rec
	}
	if got := ask(); got.Code != 422 {
		t.Fatalf("empty feed: %d %s", got.Code, got.Body)
	}
	_, err := db.Exec(t.Context(), `
		insert into users (handle,token_hash) values ('writer_b','b'),('writer_c','c');
		insert into follows (follower_id,followee_id) values (1,2);
		insert into drafts (user_id,body) values (1,'private draft');
		insert into posts (user_id,body) values (1,'本人'),(2,'关注'),(3,'unrelated');`)
	if err != nil {
		t.Fatal(err)
	}
	got := ask()
	if got.Code != 200 || !strings.Contains(got.Body.String(), `"handle":"writer_b"`) {
		t.Fatalf("suggestion: %d %s", got.Code, got.Body)
	}
	var posts, drafts int
	if err := db.QueryRow(t.Context(), `select (select count(*) from posts), (select count(*) from drafts)`).Scan(&posts, &drafts); err != nil || posts != 3 || drafts != 1 {
		t.Fatalf("expected no new post or draft, posts=%d drafts=%d err=%v", posts, drafts, err)
	}
}
