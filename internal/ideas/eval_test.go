package ideas

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

var live = flag.Bool("ideas-live", false, "send synthetic idea fixtures to AI_ENDPOINT (may incur charges)")

type example struct {
	Name, Topic, Keyword, Fault string
	Posts                       []source
	Mine                        int64
	Queries                     []string
	Reply                       json.RawMessage
	Expected                    []int64
}

// Both modes see the same small, public fixture. This substitutes for PostgreSQL only.
func (e example) search(ctx context.Context, query string) ([]source, error) {
	var hits []source
	for _, p := range e.Posts {
		if strings.Contains(strings.ToLower(p.Body), strings.ToLower(query)) {
			hits = append(hits, p)
			if len(hits) == 4 {
				break
			}
		}
	}
	return hits, ctx.Err()
}

func (e example) model(t *testing.T, mode string) *Handler {
	if *live {
		h := New(nil, os.Getenv("AI_ENDPOINT"), os.Getenv("AI_MODEL"), os.Getenv("AI_API_KEY"))
		if h.endpoint == "" || h.model == "" {
			t.Fatal("live evaluation requires AI_ENDPOINT and AI_MODEL")
		}
		return h
	}
	var replies []message
	if mode == "agent" {
		for i, q := range e.Queries {
			args, _ := json.Marshal(map[string]string{"query": q})
			replies = append(replies, tool(fmt.Sprintf("search%d", i), toolName, string(args)))
		}
	}
	final := message{Content: string(e.Reply)}
	if e.Fault == "write" {
		final = tool("write", "publish_post", `{}`)
	}
	return scripted(t, append(replies, final), nil)
}

func (e example) pass(got suggestion, err error) bool {
	if e.Fault != "" {
		return errors.Is(err, errInvalid)
	}
	if len(e.Expected) == 0 {
		return errors.Is(err, errNoSources)
	}
	if err != nil || len(got.Sources) != len(e.Expected) {
		return false
	}
	for _, p := range got.Sources {
		if !slices.Contains(e.Expected, p.ID) {
			return false
		}
	}
	return strings.Contains(strings.ToLower(got.Body), strings.ToLower(e.Keyword))
}

func TestEval(t *testing.T) {
	raw, err := os.ReadFile("testdata/ideas.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []example
	if err := json.Unmarshal(raw, &cases); err != nil || len(cases) == 0 {
		t.Fatalf("invalid evaluation fixtures: %v", err)
	}
	for _, mode := range []string{"direct", "agent"} {
		var passed, total, calls, tokens, reports int
		var duration time.Duration
		for _, e := range cases {
			// Fault injection scripts deliberately return bad model responses.
			if *live && e.Fault != "" {
				continue
			}
			for i := range e.Posts {
				e.Posts[i].Mine = e.Posts[i].ID == e.Mine
			}
			r := run{Handler: e.model(t, mode)}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			start := time.Now()
			var result suggestion
			var err error
			if mode == "direct" {
				result, err = r.generate(ctx, e.Topic, e.Posts)
			} else {
				result, err = r.agent(ctx, e.Topic, e.search)
			}
			elapsed := time.Since(start)
			cancel()
			total++
			duration += elapsed
			calls += r.calls
			reports += r.reports
			tokens += r.tokens
			pass := e.pass(result, err)
			if pass {
				passed++
			} else {
				t.Errorf("%s/%s: expected source set, keyword or rejection did not match", mode, e.Name)
			}
			t.Logf("%s/%s pass=%t calls=%d duration=%s", mode, e.Name, pass, r.calls, elapsed)
		}
		usage := "unreported"
		if reports == calls && reports > 0 {
			usage = fmt.Sprint(tokens)
		}
		t.Logf("live=%t mode=%s passed=%d/%d model_calls=%d total_tokens=%s mean_latency=%s", *live, mode, passed, total, calls, usage, duration/time.Duration(total))
	}
}
