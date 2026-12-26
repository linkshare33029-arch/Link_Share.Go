package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestTelegramCallRetriesAfterExactFloodWait(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":          false,
				"error_code":  429,
				"description": "Too Many Requests",
				"parameters":  map[string]any{"retry_after": 1},
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{}}`))
	}))
	defer server.Close()

	bot := &Bot{
		BaseURL: server.URL + "/",
		Client:  server.Client(),
	}
	start := time.Now()
	if err := bot.call(context.Background(), "sendMessage", map[string]any{"chat_id": 1, "text": "test"}, nil); err != nil {
		t.Fatalf("call returned error: %v", err)
	}
	elapsed := time.Since(start)
	if got := attempts.Load(); got != 2 {
		t.Fatalf("request attempts = %d, want 2", got)
	}
	if elapsed < 900*time.Millisecond {
		t.Fatalf("retry happened too early after %s", elapsed)
	}
}

func TestTelegramCallFloodWaitHonoursCancellation(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":          false,
			"error_code":  429,
			"description": "Too Many Requests",
			"parameters":  map[string]any{"retry_after": 5},
		})
	}))
	defer server.Close()

	bot := &Bot{
		BaseURL: server.URL + "/",
		Client:  server.Client(),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := bot.call(ctx, "sendMessage", map[string]any{"chat_id": 1, "text": "test"}, nil)
	if err == nil {
		t.Fatal("expected context deadline error")
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("request attempts = %d, want 1 after cancellation", got)
	}
}
