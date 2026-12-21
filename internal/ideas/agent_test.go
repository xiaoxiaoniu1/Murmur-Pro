package ideas

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/users"
)

type mockTransport func(*http.Request) (*http.Response, error)

func (f mockTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func tool(id, name, args string) message {
	c := toolCall{ID: id, Type: "function"}
	c.Function.Name = name
	c.Function.Arguments = args
	return message{Role: "assistant", Calls: []toolCall{c}}
}

// Exercise the real encoding and response parsing, without contacting any provider.
func scripted(t *testing.T, replies []message, inspect func(int, []byte)) *Handler {
	h := New(nil, "https://example.invalid/chat/completions", "fixture", "")
	n := 0
	h.client.Transport = mockTransport(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		payload, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		if n >= len(replies) {
			t.Fatal("unexpected additional model call")
		}
		if inspect != nil {
			inspect(n, payload)
		}
		response, _ := json.Marshal(map[string]any{"choices": []any{map[string]message{"message": replies[n]}}})
		n++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(response))}, nil
	})
	return h
}

func TestEscapeLike(t *testing.T) {
	for _, tc := range []struct{ query, want string }{
		{"", ""},
		{"Ruby's Go", "Ruby's Go"},
		{`%`, `\%`},
		{`_`, `\_`},
		{`\`, `\\`},
		{`\%_\`, `\\\%\_\\`},
		{`%%__\\`, `\%\%\_\_\\\\`},
		{`中文_进度100%\目录📂`, `中文\_进度100\%\\目录📂`},
	} {
		if got := escapeLike(tc.query); got != tc.want {
			t.Errorf("escapeLike(%q) = %q, want %q", tc.query, got, tc.want)
		}
	}
}

func TestAgent(t *testing.T) {
	a := tool("a", toolName, `{"query":"Redis"}`)
	b := tool("b", toolName, `{"query":"Go"}`)
	t.Run("provider usage stops further tool and model calls", func(t *testing.T) {
		r := run{Handler: New(nil, "https://example.invalid/chat/completions", "test", "")}
		r.client.Transport = mockTransport(func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			response, _ := json.Marshal(map[string]any{
				"choices": []any{map[string]message{"message": a}},
				"usage":   map[string]int{"total_tokens": 8192},
			})
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(response))}, nil
		})
		_, err := r.agent(t.Context(), "Redis", func(context.Context, string) ([]source, error) {
			t.Fatal("over-budget request started a search")
			return nil, nil
		})
		if !errors.Is(err, errInvalid) || r.tokens != 8192 || r.reports != 1 || r.calls != 1 {
			t.Fatalf("usage=%d calls=%d err=%v", r.tokens, r.calls, err)
		}
	})
	t.Run("provider timeout", func(t *testing.T) {
		h := New(nil, "https://example.invalid/chat/completions", "test", "")
		h.client.Transport = mockTransport(func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			until, ok := req.Context().Deadline()
			if !ok || time.Until(until) > 8*time.Second {
				t.Error("missing 8s deadline")
			}
			return nil, context.DeadlineExceeded
		})
		rec := httptest.NewRecorder()
		h.Suggest(rec, httptest.NewRequest("POST", "/ideas", strings.NewReader(`{"topic":"Go","mode":"agent"}`)))
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("status=%d", rec.Code)
		}
	})
	answer := message{Content: `{"body":"A new post","reason":"Two examples","source_ids":[2,1]}`}
	cases := []struct {
		name     string
		replies  []message
		searches int
		want     error
	}{
		{"two searches", []message{a, b, answer}, 2, nil},
		{"citation outside tool results", []message{a, answer}, 1, errInvalid},
		{"ungrounded answer", []message{answer}, 0, errInvalid},
		{"duplicate call id", []message{a, a}, 1, errInvalid},
		{"parallel", []message{{Calls: []toolCall{a.Calls[0], b.Calls[0]}}}, 0, errInvalid},
		{"write", []message{tool("a", "publish_post", `{"query":"Go"}`)}, 0, errInvalid},
		{"private", []message{tool("a", "read_drafts", `{"query":"Go"}`)}, 0, errInvalid},
		{"override identity", []message{tool("a", toolName, `{"query":"Go","user_id":42}`)}, 0, errInvalid},
		{"empty", []message{tool("a", toolName, `{"query":" "}`)}, 0, errInvalid},
		{"long", []message{tool("a", toolName, `{"query":"`+strings.Repeat("读", 61)+`"}`)}, 0, errInvalid},
		{"invalid json", []message{tool("a", toolName, `{"query": "bad"`)}, 0, errInvalid},
		{"too many calls", []message{a, b, tool("c", toolName, `{"query":"SQL"}`)}, 2, errInvalid},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := run{Handler: scripted(t, tc.replies, nil)}
			searches := 0
			got, err := r.agent(t.Context(), "Go and Redis", func(ctx context.Context, word string) ([]source, error) {
				searches++
				return []source{{ID: int64(searches), Body: word}}, nil
			})
			if !errors.Is(err, tc.want) || searches != tc.searches || r.calls != len(tc.replies) {
				t.Fatalf("err=%v searches=%d calls=%d", err, searches, r.calls)
			}
			if err == nil && (len(got.Sources) != 2 || got.Sources[0].Body != "Go" || got.Sources[1].Body != "Redis") {
				t.Fatalf("sources=%v", got.Sources)
			}
		})
	}
}

func TestAgentPublicSources(t *testing.T) {
	db := testdb.New(t)
	u := users.New(db, nil)
	rec := httptest.NewRecorder()
	u.Create(rec, httptest.NewRequest("POST", "/users", strings.NewReader(`{"handle":"reader_a"}`)))
	var user struct{ Token string }
	if err := json.Unmarshal(rec.Body.Bytes(), &user); err != nil || user.Token == "" {
		t.Fatalf("signup status=%d", rec.Code)
	}
	_, err := db.Exec(t.Context(), `
   insert into users (handle,token_hash) values ('writer_b','b'),('writer_c','c');
   insert into follows (follower_id,followee_id) values (1,2);
   insert into drafts (user_id,body) values (1,'Go %_ private');
   insert into posts (user_id,body) values (1,'Go %_ own'),(2,'go %_ followed'),(3,'GO %_ stranger'),(2,'Go XY mismatch');`)
	if err != nil {
		t.Fatal(err)
	}
	replies := []message{tool("a", toolName, `{"query":"go %_"}`), {Content: `{"body":"Go","reason":"Test","source_ids":[1,2]}`}}
	h := scripted(t, replies, func(n int, payload []byte) {
		var request struct {
			Tools    []map[string]any
			Messages []message
			Max      int `json:"max_completion_tokens"`
		}
		if json.Unmarshal(payload, &request) != nil || len(request.Tools) != 1 || request.Max != 512 || len(request.Messages) != 2+2*n {
			t.Fatal("unexpected tool request")
		}
		for _, secret := range []string{"reader_a", "writer_b", "writer_c", "stranger", "Go %_ private", "mismatch", user.Token} {
			if bytes.Contains(payload, []byte(secret)) {
				t.Fatalf("unexpected data in model request (round %d)", n)
			}
		}
		if n == 1 {
			a, m := request.Messages[2], request.Messages[3]
			if a.Role != "assistant" || len(a.Calls) != 1 || a.Calls[0].ID != "a" || m.Role != "tool" || m.CallID != "a" ||
				!strings.Contains(m.Content, "Go %_ own") || !strings.Contains(m.Content, "go %_ followed") {
				t.Fatal("unexpected tool transcript")
			}
		}
	})
	h.db = db
	req := httptest.NewRequest("POST", "/ideas", strings.NewReader(`{"topic":"Go","mode":"agent"}`))
	req.Header.Set("Authorization", "Bearer "+user.Token)
	rec = httptest.NewRecorder()
	u.Auth(h.Suggest)(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"handle":"writer_b"`) {
		t.Fatalf("status=%d response=%s", rec.Code, rec.Body.String())
	}
	var posts, drafts int
	if err := db.QueryRow(t.Context(), `select (select count(*) from posts), (select count(*) from drafts)`).Scan(&posts, &drafts); err != nil || posts != 4 || drafts != 1 {
		t.Fatalf("posts=%d drafts=%d err=%v", posts, drafts, err)
	}

	// The followed writer's first match falls just outside their newest 50.
	_, err = db.Exec(t.Context(), `
		insert into posts (user_id, body) select 2, 'unrelated' from generate_series(1, 48);
		insert into posts (user_id, body) values (2, 'Go %_ 中文\路径');`)
	if err != nil {
		t.Fatal(err)
	}
	u.Auth(func(w http.ResponseWriter, r *http.Request) {
		hits, err := h.search(r.Context(), "go %_")
		if err != nil || len(hits) != 2 || hits[0].ID != 53 || hits[1].ID != 1 {
			t.Fatalf("per-author limit: hits=%v err=%v", hits, err)
		}
		hits, err = h.search(r.Context(), `中文\路径`)
		if err != nil || len(hits) != 1 || hits[0].ID != 53 {
			t.Fatalf("literal backslash: hits=%v err=%v", hits, err)
		}
	})(httptest.NewRecorder(), req)
}
