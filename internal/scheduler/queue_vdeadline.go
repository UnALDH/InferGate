package scheduler

import (
	"bytes"
	"container/heap"
	"encoding/json"
	"time"
	"unicode/utf8"
)

const (
	TierFast   = "fast"
	TierNormal = "normal"
	TierHeavy  = "heavy"

	// imagePartEstimatedTokens is a conservative fixed token placeholder for each
	// multimodal image part so raw Base64 image data is never miscounted as text tokens.
	imagePartEstimatedTokens = 85
)

type promptEstimateRequest struct {
	Messages   []promptEstimateMessage `json:"messages"`
	Tools      []json.RawMessage       `json:"tools"`
	Functions  []json.RawMessage       `json:"functions"`
	ToolChoice json.RawMessage         `json:"tool_choice"`
}

type promptEstimateMessage struct {
	Name         string                      `json:"name"`
	ToolCallID   string                      `json:"tool_call_id"`
	Content      json.RawMessage             `json:"content"`
	ToolCalls    []promptEstimateToolCall    `json:"tool_calls"`
	FunctionCall *promptEstimateFunctionCall `json:"function_call"`
}

type promptEstimateToolCall struct {
	ID       string                     `json:"id"`
	Type     string                     `json:"type"`
	Function promptEstimateFunctionCall `json:"function"`
}

type promptEstimateFunctionCall struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

func addTextCounts(s string, ascii, nonASCII *int) {
	for _, r := range s {
		if r < utf8.RuneSelf {
			*ascii++
		} else {
			*nonASCII++
		}
	}
}

func addJSONValueCounts(raw json.RawMessage, ascii, nonASCII *int) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("[]")) || bytes.Equal(trimmed, []byte("{}")) {
		return
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			addTextCounts(s, ascii, nonASCII)
			return
		}
	}
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, trimmed); err == nil {
		addTextCounts(compacted.String(), ascii, nonASCII)
		return
	}
	addTextCounts(string(trimmed), ascii, nonASCII)
}

func addMessageContentCounts(raw json.RawMessage, ascii, nonASCII, fixedTokens *int) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			addTextCounts(s, ascii, nonASCII)
			return
		}
	}
	if trimmed[0] == '[' {
		var parts []json.RawMessage
		if err := json.Unmarshal(trimmed, &parts); err == nil {
			for _, partRaw := range parts {
				var part struct {
					Type string `json:"type"`
					Text string `json:"text"`
				}
				if err := json.Unmarshal(partRaw, &part); err == nil {
					switch part.Type {
					case "text", "input_text":
						addTextCounts(part.Text, ascii, nonASCII)
						continue
					case "image_url", "input_image":
						*fixedTokens += imagePartEstimatedTokens
						continue
					}
				}
				// Guard against counting raw inline base64 payloads on unknown structured parts.
				if bytes.Contains(partRaw, []byte("base64,")) {
					*fixedTokens += imagePartEstimatedTokens
					continue
				}
				addJSONValueCounts(partRaw, ascii, nonASCII)
			}
			return
		}
	}
	addJSONValueCounts(trimmed, ascii, nonASCII)
}

// EstimatePromptTokens heuristically estimates input tokens from raw OpenAI request JSON,
// covering message contents (string and multimodal arrays without counting Base64 image bytes),
// message names, tool_call_id, assistant tool_calls/function_call, and top-level tools/functions/tool_choice.
// ASCII characters ~4 chars/token, non-ASCII UTF-8 runes ~1.5 chars/token.
func EstimatePromptTokens(rawBody []byte) int {
	var req promptEstimateRequest
	if err := json.Unmarshal(rawBody, &req); err != nil || (len(req.Messages) == 0 && len(req.Tools) == 0 && len(req.Functions) == 0) {
		return len(rawBody)/4 + 1
	}
	ascii := 0
	nonASCII := 0
	fixedTokens := 0

	for _, m := range req.Messages {
		addMessageContentCounts(m.Content, &ascii, &nonASCII, &fixedTokens)
		if m.Name != "" {
			addTextCounts(m.Name, &ascii, &nonASCII)
		}
		if m.ToolCallID != "" {
			addTextCounts(m.ToolCallID, &ascii, &nonASCII)
		}
		for _, tc := range m.ToolCalls {
			if tc.ID != "" {
				addTextCounts(tc.ID, &ascii, &nonASCII)
			}
			if tc.Function.Name != "" {
				addTextCounts(tc.Function.Name, &ascii, &nonASCII)
			}
			addJSONValueCounts(tc.Function.Arguments, &ascii, &nonASCII)
		}
		if m.FunctionCall != nil {
			if m.FunctionCall.Name != "" {
				addTextCounts(m.FunctionCall.Name, &ascii, &nonASCII)
			}
			addJSONValueCounts(m.FunctionCall.Arguments, &ascii, &nonASCII)
		}
	}

	for _, tool := range req.Tools {
		addJSONValueCounts(tool, &ascii, &nonASCII)
	}
	for _, fn := range req.Functions {
		addJSONValueCounts(fn, &ascii, &nonASCII)
	}
	addJSONValueCounts(req.ToolChoice, &ascii, &nonASCII)

	est := ascii/4 + (nonASCII*2+2)/3 + fixedTokens
	if est < 1 {
		return 1
	}
	return est
}

// ComputeVirtualDeadline computes a static aging deadline (no background heap rescan needed).
// Short requests get +0ms, normal +1500ms, heavy +3500ms. Once a heavy request waits 3.5s,
// its deadline precedes newly arriving fast requests, guaranteeing zero starvation.
func ComputeVirtualDeadline(now time.Time, estPromptTokens, priority int) (int64, string) {
	var offsetMs int64
	var tier string
	switch {
	case estPromptTokens <= 256:
		offsetMs = 0
		tier = TierFast
	case estPromptTokens <= 1024:
		offsetMs = 1500
		tier = TierNormal
	default:
		offsetMs = 3500
		tier = TierHeavy
	}
	return now.UnixMilli() + offsetMs - int64(priority)*500, tier
}

type vdHeap []*QueueItem

func (h vdHeap) Len() int { return len(h) }
func (h vdHeap) Less(i, j int) bool {
	if h[i].VirtualDeadlineMs != h[j].VirtualDeadlineMs {
		return h[i].VirtualDeadlineMs < h[j].VirtualDeadlineMs
	}
	return h[i].EnqueuedAt.Before(h[j].EnqueuedAt)
}
func (h vdHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}
func (h *vdHeap) Push(x any) {
	item := x.(*QueueItem)
	item.heapIndex = len(*h)
	*h = append(*h, item)
}
func (h *vdHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.heapIndex = -1
	*h = old[:n-1]
	return item
}

// VirtualDeadlineQueue provides O(log N) push, pop, and arbitrary mid-queue removal via container/heap.
type VirtualDeadlineQueue struct {
	h vdHeap
}

func NewVirtualDeadlineQueue() *VirtualDeadlineQueue {
	q := &VirtualDeadlineQueue{}
	heap.Init(&q.h)
	return q
}

func (q *VirtualDeadlineQueue) Len() int {
	return len(q.h)
}

func (q *VirtualDeadlineQueue) Push(item *QueueItem) {
	heap.Push(&q.h, item)
}

func (q *VirtualDeadlineQueue) Pop() *QueueItem {
	if len(q.h) == 0 {
		return nil
	}
	return heap.Pop(&q.h).(*QueueItem)
}

func (q *VirtualDeadlineQueue) Remove(item *QueueItem) bool {
	if item.heapIndex < 0 || item.heapIndex >= len(q.h) || q.h[item.heapIndex] != item {
		return false
	}
	heap.Remove(&q.h, item.heapIndex)
	return true
}
