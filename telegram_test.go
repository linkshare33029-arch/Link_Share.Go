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

func TestTelegramCallDoesNotRetryServerFailure(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"ok":false,"error_code":500,"description":"Internal Server Error"}`))
	}))
	defer server.Close()

	bot := &Bot{BaseURL: server.URL + "/", Client: server.Client()}
	err := bot.call(context.Background(), "sendMessage", map[string]any{"chat_id": 1, "text": "test"}, nil)
	if err == nil {
		t.Fatal("expected Telegram API error")
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("request attempts = %d, want 1", got)
	}
}

func TestTelegramCallDoesNotRetryFloodWaitWithoutRetryAfter(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"ok":false,"error_code":429,"description":"Too Many Requests"}`))
	}))
	defer server.Close()

	bot := &Bot{BaseURL: server.URL + "/", Client: server.Client()}
	err := bot.call(context.Background(), "sendMessage", map[string]any{"chat_id": 1, "text": "test"}, nil)
	if err == nil {
		t.Fatal("expected Telegram API error when retry_after is missing")
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("request attempts = %d, want 1", got)
	}
}

func TestTelegramErrorClassification(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		badRequest  bool
		forbidden   bool
		notModified bool
	}{
		{name: "bad request", err: &TelegramAPIError{ErrorCode: 400, Description: "invalid request"}, badRequest: true},
		{name: "forbidden", err: &TelegramAPIError{ErrorCode: 403, Description: "forbidden"}, forbidden: true},
		{name: "message not modified", err: &TelegramAPIError{ErrorCode: 400, Description: "Bad Request: message is not modified"}, badRequest: true, notModified: true},
		{name: "server error", err: &TelegramAPIError{ErrorCode: 500, Description: "server error"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isBadRequest(tt.err); got != tt.badRequest {
				t.Errorf("isBadRequest() = %v, want %v", got, tt.badRequest)
			}
			if got := isForbidden(tt.err); got != tt.forbidden {
				t.Errorf("isForbidden() = %v, want %v", got, tt.forbidden)
			}
			if got := isMessageNotModified(tt.err); got != tt.notModified {
				t.Errorf("isMessageNotModified() = %v, want %v", got, tt.notModified)
			}
		})
	}
}
