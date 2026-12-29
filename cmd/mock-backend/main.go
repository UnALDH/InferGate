package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/UnALDH/InferGate/internal/mockbackend"
)

func main() {
	addr := flag.String("addr", ":18081", "listen address")
	maxSlots := flag.Int("max-slots", 2, "simulated concurrent GPU slots")
	ttftMs := flag.Int("ttft-ms", 200, "default TTFT delay in ms")
	intervalMs := flag.Int("token-interval-ms", 25, "default per-token delay in ms")
	totalTokens := flag.Int("tokens", 100, "default total generated tokens")
	respectCancel := flag.Bool("respect-cancel", true, "stop generating immediately on disconnect")
	modelID := flag.String("model", "mock-qwen2.5-7b", "model id reported by /v1/models")
	flag.Parse()

	srv := mockbackend.New(mockbackend.Options{
		MaxSlots:      *maxSlots,
		TTFT:          time.Duration(*ttftMs) * time.Millisecond,
		TokenInterval: time.Duration(*intervalMs) * time.Millisecond,
		TotalTokens:   *totalTokens,
		RespectCancel: *respectCancel,
		ModelID:       *modelID,
	})

	log.Printf("mock-backend listening on %s (slots=%d ttft=%dms interval=%dms tokens=%d respect_cancel=%v)",
		*addr, *maxSlots, *ttftMs, *intervalMs, *totalTokens, *respectCancel)
	if err := http.ListenAndServe(*addr, srv.Handler()); err != nil {
		log.Fatalf("mock-backend exited: %v", err)
	}
}
