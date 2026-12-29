package scheduler

import (
	"strings"
	"testing"
	"time"
)

func TestVirtualDeadlineFastPreemptsFreshHeavy(t *testing.T) {
	q := NewVirtualDeadlineQueue()
	base := time.Unix(1000, 0)

	heavyDL, heavyTier := ComputeVirtualDeadline(base, 2000, 0)
	if heavyTier != TierHeavy {
		t.Fatalf("expected heavy tier, got %s", heavyTier)
	}
	fastDL, fastTier := ComputeVirtualDeadline(base.Add(500*time.Millisecond), 100, 0)
	if fastTier != TierFast {
		t.Fatalf("expected fast tier, got %s", fastTier)
	}

	q.Push(&QueueItem{ReqID: "heavy-1", EnqueuedAt: base, VirtualDeadlineMs: heavyDL, heapIndex: -1})
	q.Push(&QueueItem{ReqID: "fast-1", EnqueuedAt: base.Add(500 * time.Millisecond), VirtualDeadlineMs: fastDL, heapIndex: -1})

	if got := q.Pop().ReqID; got != "fast-1" {
		t.Fatalf("expected fast-1 to preempt fresh heavy-1, got %s", got)
	}
	if got := q.Pop().ReqID; got != "heavy-1" {
		t.Fatalf("expected heavy-1 next, got %s", got)
	}
}

func TestVirtualDeadlinePreventsHeavyStarvation(t *testing.T) {
	q := NewVirtualDeadlineQueue()
	base := time.Unix(1000, 0)

	// Heavy arrived 4 seconds ago (> 3.5s aging offset): MUST beat a newly arriving fast request!
	heavyDL, _ := ComputeVirtualDeadline(base, 2000, 0)
	fastDL, _ := ComputeVirtualDeadline(base.Add(4*time.Second), 50, 0)

	q.Push(&QueueItem{ReqID: "heavy-aged", EnqueuedAt: base, VirtualDeadlineMs: heavyDL, heapIndex: -1})
	q.Push(&QueueItem{ReqID: "fast-new", EnqueuedAt: base.Add(4 * time.Second), VirtualDeadlineMs: fastDL, heapIndex: -1})

	if got := q.Pop().ReqID; got != "heavy-aged" {
		t.Fatalf("starvation bug: expected aged heavy request first, got %s", got)
	}
}

func TestVirtualDeadlineMidQueueRemove(t *testing.T) {
	q := NewVirtualDeadlineQueue()
	now := time.Unix(1000, 0)
	it1 := &QueueItem{ReqID: "a", EnqueuedAt: now, VirtualDeadlineMs: 100, heapIndex: -1}
	it2 := &QueueItem{ReqID: "b", EnqueuedAt: now, VirtualDeadlineMs: 200, heapIndex: -1}
	it3 := &QueueItem{ReqID: "c", EnqueuedAt: now, VirtualDeadlineMs: 300, heapIndex: -1}
	q.Push(it3)
	q.Push(it1)
	q.Push(it2)

	if !q.Remove(it2) {
		t.Fatal("expected Remove(it2) to succeed")
	}
	if q.Remove(it2) {
		t.Fatal("second Remove(it2) must return false")
	}
	if q.Len() != 2 {
		t.Fatalf("expected len=2, got %d", q.Len())
	}
	if q.Pop().ReqID != "a" || q.Pop().ReqID != "c" {
		t.Fatal("heap order broken after mid-queue remove")
	}
}

func TestEstimatePromptTokensHandlesCJK(t *testing.T) {
	short := EstimatePromptTokens([]byte(`{"messages":[{"role":"user","content":"hello world"}]}`))
	long := EstimatePromptTokens([]byte(`{"messages":[{"role":"user","content":"请详细解释一下大模型连续批处理和前缀缓存的实现原理以及在受限显存上的优化策略"}]}`))
	if short <= 0 || long <= short {
		t.Fatalf("unexpected token estimates: short=%d long=%d", short, long)
	}
}

func TestEstimatePromptTokensPlainTextPreserved(t *testing.T) {
	cases := []struct {
		name string
		body string
		want int
	}{
		{
			name: "short_ascii",
			body: `{"messages":[{"role":"user","content":"fix test"}]}`,
			want: 2, // 8 ASCII chars / 4
		},
		{
			name: "tiny_ascii_floor_1",
			body: `{"messages":[{"role":"user","content":"hi"}]}`,
			want: 1,
		},
		{
			name: "cjk_only",
			body: `{"messages":[{"role":"user","content":"解释失败原因"}]}`,
			want: 4, // 6 CJK runes -> (6*2+2)/3 = 4
		},
		{
			name: "empty_tools_and_null_tool_choice_do_not_inflate_plain_text",
			body: `{"messages":[{"role":"user","content":"fix test"}],"tools":[],"functions":[],"tool_choice":null}`,
			want: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := EstimatePromptTokens([]byte(tc.body)); got != tc.want {
				t.Fatalf("EstimatePromptTokens(%s) = %d, want %d", tc.name, got, tc.want)
			}
		})
	}
}

func TestEstimatePromptTokensToolsHistoryAndMultimodal(t *testing.T) {
	plainBody := []byte(`{"model":"qwen2.5-7b-instruct","messages":[{"role":"user","content":"fix test"}]}`)
	base := EstimatePromptTokens(plainBody)
	if base != 2 {
		t.Fatalf("expected plain baseline 2, got %d", base)
	}

	t.Run("top_level_tools_schema_increases_estimate_and_ignores_pretty_whitespace", func(t *testing.T) {
		compactTools := `[{"type":"function","function":{"name":"read_file","description":"Read a UTF-8 source file by path and optional line range.","parameters":{"type":"object","properties":{"path":{"type":"string","description":"Relative file path inside repo"},"start_line":{"type":"integer"},"end_line":{"type":"integer"}},"required":["path"]}}},{"type":"function","function":{"name":"run_go_test","description":"Run a targeted Go unit test with race detector enabled.","parameters":{"type":"object","properties":{"pkg":{"type":"string"},"run":{"type":"string"}},"required":["pkg"]}}}]`
		prettyTools := `[
  {
    "type": "function",
    "function": {
      "name": "read_file",
      "description": "Read a UTF-8 source file by path and optional line range.",
      "parameters": {
        "type": "object",
        "properties": {
          "path": { "type": "string", "description": "Relative file path inside repo" },
          "start_line": { "type": "integer" },
          "end_line": { "type": "integer" }
        },
        "required": ["path"]
      }
    }
  },
  {
    "type": "function",
    "function": {
      "name": "run_go_test",
      "description": "Run a targeted Go unit test with race detector enabled.",
      "parameters": {
        "type": "object",
        "properties": {
          "pkg": { "type": "string" },
          "run": { "type": "string" }
        },
        "required": ["pkg"]
      }
    }
  }
]`
		withCompact := EstimatePromptTokens([]byte(`{"model":"qwen2.5-7b-instruct","messages":[{"role":"user","content":"fix test"}],"tools":` + compactTools + `}`))
		withPretty := EstimatePromptTokens([]byte(`{"model":"qwen2.5-7b-instruct","messages":[{"role":"user","content":"fix test"}],"tools":` + prettyTools + `}`))
		if withCompact <= base+80 {
			t.Fatalf("expected tools schema to materially increase estimate over base=%d, got %d", base, withCompact)
		}
		if withCompact != withPretty {
			t.Fatalf("whitespace in tools JSON must not change estimate: compact=%d pretty=%d", withCompact, withPretty)
		}
	})

	t.Run("legacy_functions_and_tool_choice_counted", func(t *testing.T) {
		body := `{"model":"qwen2.5-7b-instruct","messages":[{"role":"user","content":"fix test"}],"functions":[{"name":"grep_search","description":"Search Go source files for a symbol or regex pattern.","parameters":{"type":"object","properties":{"pattern":{"type":"string"}},"required":["pattern"]}}],"tool_choice":{"type":"function","function":{"name":"grep_search"}}}`
		got := EstimatePromptTokens([]byte(body))
		if got <= base+30 {
			t.Fatalf("expected legacy functions + tool_choice to increase estimate over base=%d, got %d", base, got)
		}
	})

	t.Run("assistant_tool_calls_with_null_content_and_escaped_arguments", func(t *testing.T) {
		body := `{"model":"qwen2.5-7b-instruct","messages":[{"role":"user","content":"fix test"},{"role":"assistant","content":null,"tool_calls":[{"id":"call_01","type":"function","function":{"name":"read_file","arguments":"{\"path\":\"internal/upstream/http_driver.go\",\"pattern\":\"data: [DONE]\\n\\\"event: error\\\"\",\"start_line\":1540,\"end_line\":1660}"}}]}]}`
		got := EstimatePromptTokens([]byte(body))
		if got <= base+20 {
			t.Fatalf("expected assistant content:null + tool_calls to increase estimate over base=%d, got %d", base, got)
		}
	})

	t.Run("role_tool_result_not_double_counted", func(t *testing.T) {
		toolOutput := strings.Repeat("FAIL TestStep1DoneBeforeEOFBoundary line mismatch ", 10) // 500 ASCII chars -> 125 tokens
		asUser := EstimatePromptTokens([]byte(`{"messages":[{"role":"user","content":"` + toolOutput + `"}]}`))
		asTool := EstimatePromptTokens([]byte(`{"messages":[{"role":"tool","name":"run_go_test","tool_call_id":"call_01","content":"` + toolOutput + `"}]}`))
		if asTool < asUser {
			t.Fatalf("expected tool message (%d) >= plain user message (%d)", asTool, asUser)
		}
		// Extra overhead must only come from name + tool_call_id (~5 tokens), never doubling the 125-token content.
		if asTool-asUser > 20 {
			t.Fatalf("tool message content appears double-counted: asUser=%d asTool=%d (delta=%d)", asUser, asTool, asTool-asUser)
		}
	})

	t.Run("multimodal_array_text_matches_string", func(t *testing.T) {
		textOnlyStr := EstimatePromptTokens([]byte(`{"messages":[{"role":"user","content":"请解释这段 Go 并发代码为什么会死锁"}]}`))
		textOnlyArr := EstimatePromptTokens([]byte(`{"messages":[{"role":"user","content":[{"type":"text","text":"请解释这段 Go 并发代码为什么会死锁"}]}]}`))
		if textOnlyArr != textOnlyStr {
			t.Fatalf("multimodal text array (%d) should match plain string (%d)", textOnlyArr, textOnlyStr)
		}
	})

	t.Run("multimodal_base64_image_not_counted_as_text", func(t *testing.T) {
		hugeBase64 := strings.Repeat("A", 100*1024) // 100 KiB fake PNG base64
		withImage := EstimatePromptTokens([]byte(`{"messages":[{"role":"user","content":[{"type":"text","text":"fix test"},{"type":"image_url","image_url":{"url":"data:image/png;base64,` + hugeBase64 + `"}}]}]}`))
		if withImage <= base {
			t.Fatalf("expected image part to add fixed overhead above base=%d, got %d", base, withImage)
		}
		if withImage > base+512 {
			t.Fatalf("base64 image bytes must NOT be counted as text tokens: got %d (base=%d)", withImage, base)
		}
	})
}
