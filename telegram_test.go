package main

import (
	"context"
	"encoding/json"
	"errors"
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
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":101,"invite_link":"https://t.me/+example"}}`))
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

func TestBotAPIMethodWrappers(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":101,"invite_link":"https://t.me/+example"}}`))
	}))
	defer server.Close()

	bot := &Bot{
		BaseURL: server.URL + "/",
		Client:  server.Client(),
	}
	ctx := context.Background()
	entities := []json.RawMessage{json.RawMessage(`{"type":"bold","offset":0,"length":1}`)}
	markup := &InlineKeyboardMarkup{}

	operations := []struct {
		name string
		call func() error
	}{
		{name: "getMe", call: func() error { _, err := bot.GetMe(ctx); return err }},
		{name: "setMyDefaultAdministratorRights", call: func() error {
			return bot.SetMyDefaultAdministratorRights(ctx, ChatAdministratorRights{CanInviteUsers: true}, true)
		}},
		{name: "setMyCommands without scope", call: func() error {
			return bot.SetMyCommands(ctx, []BotCommand{{Command: "start"}}, nil)
		}},
		{name: "setMyCommands with scope", call: func() error {
			return bot.SetMyCommands(ctx, []BotCommand{{Command: "owner"}}, BotCommandScopeChat{Type: "chat", ChatID: 1})
		}},
		{name: "setWebhook", call: func() error {
			return bot.SetWebhook(ctx, "https://example.com/hook", "secret", []string{"message"}, false)
		}},
		{name: "sendMessage default parse mode", call: func() error {
			_, err := bot.SendMessage(ctx, SendMessageParams{ChatID: 1, Text: "hello"})
			return err
		}},
		{name: "sendMessage with entities", call: func() error {
			_, err := bot.SendMessage(ctx, SendMessageParams{ChatID: 1, Text: "hello", Entities: entities})
			return err
		}},
		{name: "sendPhoto", call: func() error {
			_, err := bot.SendPhoto(ctx, SendMediaParams{ChatID: 1, Photo: "file-id", Caption: "caption"})
			return err
		}},
		{name: "sendAnimation", call: func() error {
			_, err := bot.SendAnimation(ctx, SendMediaParams{ChatID: 1, Animation: "file-id", Caption: "caption"})
			return err
		}},
		{name: "editMessageText", call: func() error {
			return bot.EditMessageText(ctx, EditMessageTextParams{ChatID: 1, MessageID: 2, Text: "updated"})
		}},
		{name: "editMessageCaption", call: func() error {
			return bot.EditMessageCaption(ctx, EditMessageCaptionParams{ChatID: 1, MessageID: 2, Caption: "updated"})
		}},
		{name: "deleteMessage", call: func() error { return bot.DeleteMessage(ctx, 1, 2) }},
		{name: "answerCallbackQuery with alert", call: func() error {
			return bot.AnswerCallbackQuery(ctx, "callback", "saved", true)
		}},
		{name: "answerCallbackQuery without optional fields", call: func() error {
			return bot.AnswerCallbackQuery(ctx, "callback", "", false)
		}},
		{name: "getChat", call: func() error { _, err := bot.GetChat(ctx, int64(1)); return err }},
		{name: "getChatMember", call: func() error { _, err := bot.GetChatMember(ctx, 1, 2); return err }},
		{name: "createChatInviteLink", call: func() error {
			_, err := bot.CreateChatInviteLink(ctx, CreateInviteLinkParams{ChatID: 1, MemberLimit: 1})
			return err
		}},
		{name: "revokeChatInviteLink", call: func() error { return bot.RevokeChatInviteLink(ctx, 1, "https://t.me/+invite") }},
		{name: "copyMessage without markup", call: func() error {
			_, err := bot.CopyMessage(ctx, 1, 2, 3, nil, true)
			return err
		}},
		{name: "copyMessage with markup", call: func() error {
			_, err := bot.CopyMessage(ctx, 1, 2, 3, markup, false)
			return err
		}},
		{name: "pinChatMessage", call: func() error { return bot.PinChatMessage(ctx, 1, 2, true) }},
	}
	for _, operation := range operations {
		t.Run(operation.name, func(t *testing.T) {
			if err := operation.call(); err != nil {
				t.Fatalf("%s returned error: %v", operation.name, err)
			}
		})
	}
	if got := calls.Load(); got != int32(len(operations)) {
		t.Fatalf("Telegram endpoint calls = %d, want %d", got, len(operations))
	}
}

func TestNewBotUsesBoundedHTTPTransport(t *testing.T) {
	bot := NewBot("token")
	if bot.Token != "token" || bot.BaseURL != "https://api.telegram.org/bottoken/" {
		t.Fatalf("unexpected bot identity/configuration: %#v", bot)
	}
	if bot.Client == nil {
		t.Fatal("NewBot must initialize the webhook HTTP client")
	}
	if bot.Client.Timeout != 30*time.Second {
		t.Fatalf("unexpected HTTP client timeout: %s", bot.Client.Timeout)
	}
	transport, ok := bot.Client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("client transport type = %T, want *http.Transport", bot.Client.Transport)
	}
	if !transport.ForceAttemptHTTP2 {
		t.Fatal("Telegram transport must attempt HTTP/2 despite the custom dialer")
	}
	if transport.MaxIdleConns != 200 || transport.MaxIdleConnsPerHost != 100 ||
		transport.IdleConnTimeout != 90*time.Second {
		t.Fatalf("unexpected idle connection limits: max=%d perHost=%d timeout=%s",
			transport.MaxIdleConns, transport.MaxIdleConnsPerHost, transport.IdleConnTimeout)
	}
	if dialer := newTelegramDialer(); dialer.KeepAlive >= 0 {
		t.Fatalf("TCP keepalive = %s, want disabled", dialer.KeepAlive)
	}
}

func TestFloodWaitHandlerContext(t *testing.T) {
	base := context.Background()
	if got := withFloodWaitHandler(base, nil); got != base {
		t.Fatal("nil FloodWait handler should preserve the original context")
	}
	handler := func(string, int, time.Time) error { return nil }
	ctx := withFloodWaitHandler(base, handler)
	got, ok := ctx.Value(floodWaitHandlerKey{}).(func(string, int, time.Time) error)
	if !ok || got == nil {
		t.Fatal("FloodWait handler was not attached to the context")
	}
}

func TestUserFullNameHandlesNilAndLastName(t *testing.T) {
	var missing *User
	if got := missing.FullName(); got != "" {
		t.Fatalf("nil User FullName() = %q, want empty string", got)
	}
	user := &User{FirstName: "Ada", LastName: "Lovelace"}
	if got := user.FullName(); got != "Ada Lovelace" {
		t.Fatalf("FullName() = %q, want Ada Lovelace", got)
	}
}

func TestTelegramCallStopsWhenFloodWaitCheckpointCannotBePersisted(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": false, "error_code": 429, "description": "Too Many Requests",
			"parameters": map[string]any{"retry_after": 1},
		})
	}))
	defer server.Close()

	checkpointErr := errors.New("database unavailable")
	bot := &Bot{BaseURL: server.URL + "/", Client: server.Client()}
	ctx := withFloodWaitHandler(context.Background(), func(string, int, time.Time) error {
		return checkpointErr
	})
	err := bot.call(ctx, "copyMessage", map[string]any{"chat_id": 1}, nil)
	if !errors.Is(err, checkpointErr) {
		t.Fatalf("call error = %v, want checkpoint error %v", err, checkpointErr)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("request attempts = %d, want 1 when checkpoint persistence fails", got)
	}
}

func TestTelegramResumesTLSAfterDisconnect(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]bool{"resumed": r.TLS.DidResume}})
	}))
	defer server.Close()

	bot := NewBot("test")
	bot.BaseURL = server.URL + "/"
	transport := bot.Client.Transport.(*http.Transport)
	if transport.TLSClientConfig == nil || transport.TLSClientConfig.ClientSessionCache == nil {
		t.Fatal("missing session cache")
	}
	transport.TLSClientConfig.RootCAs = server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	defer bot.Client.CloseIdleConnections()

	for i, want := range []bool{false, true} {
		var result map[string]bool
		if err := bot.call(context.Background(), "test", nil, &result); err != nil {
			t.Fatal(err)
		}
		if resumed, ok := result["resumed"]; !ok || resumed != want {
			t.Fatalf("connection %d resumed = %v, want %v", i+1, resumed, want)
		}
		bot.Client.CloseIdleConnections()
	}
}
