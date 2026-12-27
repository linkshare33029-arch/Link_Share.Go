package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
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
		"start_button_url_4":  "startcfg:buttons",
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
