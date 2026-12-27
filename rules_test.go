package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestInputPanelFixedParents(t *testing.T) {
	for action, parent := range map[string]string{
		"start_caption":       "startcfg:caption",
		"start_media":         "startcfg:media",
		"start_button_text_2": "startcfg:buttons",
		"start_button_url_4":  "startcfg:label:4",
		"caption":             "settings",
		"button":              "settings",
		"media":               "settings",
	} {
		body, keyboard := inputPanel(action, "Send the new caption to display with each invitation.")
		back := keyboard.InlineKeyboard[0][0]
		if back.CallbackData != parent || !strings.HasPrefix(back.Text, "❮❮ ") || !strings.Contains(body, "</u></b>\n\n<i>") {
			t.Fatalf("invalid input panel for %s: %s %#v", action, body, back)
		}
	}
}

func TestNativeStartEntitiesKeepUTF16Spans(t *testing.T) {
	cfg := StartConfig{
		Text:     "😀 {user_name} <x>",
		Entities: rawEntitiesToBSON([]json.RawMessage{json.RawMessage(`{"type":"bold","offset":15,"length":3}`)}),
	}
	body, entities, length := startContent(cfg, nil, &User{FirstName: "A😀"})
	if body != "😀 A😀 <x>" || length != 10 || len(entities) != 1 {
		t.Fatalf("bad caption %q %d %s", body, length, entities)
	}
	if rawEntitiesToBSON(entities)[0]["offset"] != int64(7) || cfg.Entities[0]["offset"] != int64(15) {
		t.Fatal("incorrect entity offset or cache mutation")
	}
}

func TestBroadcastPreservesUnknownButtonFields(t *testing.T) {
	raw := `{"inline_keyboard":[[{"text":"Visit ABC","web_app":{"url":"https://example.com"},"style":"primary"}]]}`
	var keyboard InlineKeyboardMarkup
	if err := json.Unmarshal([]byte(raw), &keyboard); err != nil {
		t.Fatal(err)
	}
	data, err := bson.Marshal(BroadcastTaskDoc{ReplyMarkup: &keyboard})
	if err != nil {
		t.Fatal(err)
	}
	var task BroadcastTaskDoc
	if err := bson.Unmarshal(data, &task); err != nil {
		t.Fatal(err)
	}
	if got, err := json.Marshal(task.ReplyMarkup); err != nil || string(got) != raw {
		t.Fatalf("button changed after restart: %s %v", got, err)
	}
}

func TestResumeBroadcastAtPendingCopyAndRetry(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("resume", func(mt *mtest.T) {
		for i := 0; i < 10; i++ {
			mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}))
		}
		var copies atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/copyMessage" {
				var payload map[string]any
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || payload["chat_id"] != float64(22) {
					t.Errorf("wrong retry destination: %v", payload)
				}
				if copies.Add(1) == 1 {
					_, _ = w.Write([]byte(`{"ok":false,"error_code":429,"parameters":{"retry_after":1}}`))
					return
				}
			}
			_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":42}}`))
		}))
		defer server.Close()
		app := NewApp(context.Background(), &Bot{Client: server.Client(), BaseURL: server.URL + "/"}, &Store{BroadcastTasks: mt.Coll, UIState: mt.Coll}, map[int64]bool{1: true})
		past := time.Now().Add(-time.Minute)
		app.runBroadcast(context.Background(), BroadcastTaskDoc{
			ID: "resume", OwnerID: 1, ChatID: 1, Status: "flood_wait", RetryAt: &past,
			RecipientIDs: []int64{11, 22}, NextIndex: 1, CurrentUserID: 22, Operation: "copy",
		})
		if copies.Load() != 2 {
			t.Fatalf("expected one rejected attempt and one successful retry, got %d", copies.Load())
		}
	})
}

func TestUncertainStartIsNotSentTwice(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(500)
		_, _ = w.Write([]byte(`{"ok":false,"error_code":500}`))
	}))
	defer server.Close()
	app := NewApp(context.Background(), &Bot{Client: server.Client(), BaseURL: server.URL + "/"}, &Store{startConfig: &StartConfig{}}, nil)
	if app.sendStartPage(context.Background(), &Message{Chat: &Chat{ID: 1}}) || requests.Load() != 1 {
		t.Fatal("ambiguous Start was resent or marked successful")
	}
}

func TestConcurrentWebhookRetriesAndBackpressure(t *testing.T) {
	var window updateWindow
	queue := make(chan Update, 1)
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !window.enqueue(ctx, queue, Update{UpdateID: 42}) {
				t.Error("duplicate delivery should be acknowledged")
			}
		}()
	}
	wg.Wait()
	if len(queue) != 1 || window.enqueue(ctx, queue, Update{UpdateID: 43}) {
		t.Fatal("queue must contain one update and reject new work while full")
	}
	window.complete((<-queue).UpdateID)
	if !window.enqueue(ctx, queue, Update{UpdateID: 42}) || len(queue) != 0 || !window.enqueue(ctx, queue, Update{UpdateID: 43}) {
		t.Fatal("completed update repeated or unadmitted retry skipped")
	}
}

func TestCancelledAndStaleBroadcastInputs(t *testing.T) {
	app := NewApp(context.Background(), nil, nil, map[int64]bool{1: true})
	if app.acceptsBroadcastInput(1, 9) {
		t.Fatal("stale prompt accepted after restart")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	app.broadcastInputs[1] = 9
	app.broadcastContexts[1] = ctx
	app.broadcastCancels[1] = cancel
	if !app.acceptsBroadcastInput(1, 9) || app.acceptsBroadcastInput(1, 8) {
		t.Fatal("only the current prompt may accept broadcast input")
	}
	app.interruptBroadcast(1)
	if app.acceptsBroadcastInput(1, 9) {
		t.Fatal("cancelled prompt accepted broadcast input")
	}
}

func TestPickerCloseRequestBudget(t *testing.T) {
	var calls atomic.Int32
	var bytes atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bytes.Add(r.ContentLength)
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		switch calls.Add(1) {
		case 1:
			if r.URL.Path != "/sendMessage" || payload["text"] != "\u2063" {
				t.Error("expected invisible keyboard removal")
			}
			w.WriteHeader(400)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":400,"description":"empty text"}`))
		case 2:
			if payload["text"] != "..." || payload["reply_markup"].(map[string]any)["remove_keyboard"] != true {
				t.Error("invalid fallback keyboard removal")
			}
			_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":99}}`))
		case 3:
			if r.URL.Path != "/deleteMessage" || payload["message_id"] != float64(99) {
				t.Error("wrong removal message deleted")
			}
			_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
		}
	}))
	defer server.Close()
	app := &App{Bot: &Bot{Client: server.Client(), BaseURL: server.URL + "/"}}
	app.closeReplyKeyboard(context.Background(), 1)
	t.Logf("picker fallback: %d requests, %d JSON bytes", calls.Load(), bytes.Load())
	if calls.Load() != 3 || bytes.Load() > 512 {
		t.Fatal("unexpected keyboard cleanup traffic")
	}
}
