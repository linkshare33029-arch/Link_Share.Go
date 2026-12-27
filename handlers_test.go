package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestRevokeRecordOnlyTreatsKnownInactiveLinksAsSuccess(t *testing.T) {
	tests := []struct {
		name          string
		status        int
		response      string
		wantSuccess   bool
		wantDBUpdate  bool
		wantLastError bool
	}{
		{
			name:         "revoked successfully",
			status:       http.StatusOK,
			response:     `{"ok":true,"result":true}`,
			wantSuccess:  true,
			wantDBUpdate: true,
		},
		{
			name:         "already revoked",
			status:       http.StatusBadRequest,
			response:     `{"ok":false,"error_code":400,"description":"Bad Request: invite link is already revoked"}`,
			wantSuccess:  true,
			wantDBUpdate: true,
		},
		{
			name:          "generic bad request",
			status:        http.StatusBadRequest,
			response:      `{"ok":false,"error_code":400,"description":"Bad Request: CHAT_ADMIN_REQUIRED"}`,
			wantSuccess:   false,
			wantLastError: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
			mt.Run("revoke", func(mt *mtest.T) {
				if tt.wantDBUpdate {
					mt.AddMockResponses(mtest.CreateSuccessResponse())
				}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tt.status)
					_, _ = w.Write([]byte(tt.response))
				}))
				defer server.Close()

				app := &App{
					Bot:   &Bot{BaseURL: server.URL + "/", Client: server.Client()},
					Store: &Store{Issued: mt.Coll},
				}
				record := &IssuedLink{
					ID:         primitive.NewObjectID(),
					ChatID:     -100123,
					InviteLink: "https://t.me/+test",
				}
				got := app.revokeRecord(context.Background(), record)
				if got != tt.wantSuccess {
					t.Fatalf("revokeRecord() = %v, want %v", got, tt.wantSuccess)
				}
				if (record.LastRevokeError != "") != tt.wantLastError {
					t.Fatalf("LastRevokeError = %q, want present=%v", record.LastRevokeError, tt.wantLastError)
				}
			})
		})
	}
}

func TestExpireOneLinkRevokesAndDeletesExpiredRecord(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("expired link", func(mt *mtest.T) {
		id := primitive.NewObjectID()
		expiresAt := time.Now().Add(-time.Second).UTC()
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "test.issued_links", mtest.FirstBatch, bson.D{
				{Key: "_id", Value: id},
				{Key: "invite_link", Value: "https://t.me/+expired"},
				{Key: "chat_id", Value: int64(-100123)},
				{Key: "expires_at", Value: expiresAt},
				{Key: "revoked", Value: false},
			}),
			mtest.CreateSuccessResponse(),
			mtest.CreateSuccessResponse(),
		)
		var apiCalls int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			apiCalls++
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
		}))
		defer server.Close()

		app := &App{
			Bot:      &Bot{BaseURL: server.URL + "/", Client: server.Client()},
			Store:    &Store{Issued: mt.Coll},
			RootCtx:  context.Background(),
			OwnerIDs: map[int64]bool{},
		}
		record := IssuedLink{ID: id, ExpiresAt: expiresAt, ChatID: -100123, InviteLink: "https://t.me/+expired"}
		app.expireOneLink(context.Background(), id.Hex(), record)
		if apiCalls != 1 {
			t.Fatalf("Telegram revoke calls = %d, want 1", apiCalls)
		}
	})
}

func TestExpireOneLinkStopsWhenTaskIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	app := &App{}
	record := IssuedLink{ExpiresAt: time.Now().Add(time.Hour)}
	app.expireOneLink(ctx, "cancelled", record)
}

func TestCancelExpiryTaskCancelsAndRemovesTask(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	app := &App{expiryCancels: map[string]context.CancelFunc{"link": cancel}}
	app.cancelExpiryTask("link")
	if _, ok := app.expiryCancels["link"]; ok {
		t.Fatal("cancelExpiryTask did not remove the task")
	}
	if ctx.Err() == nil {
		t.Fatal("cancelExpiryTask did not cancel the task context")
	}
}

func TestScheduleExpiryReplacesAndCancelsExistingTask(t *testing.T) {
	root := context.Background()
	oldCtx, oldCancel := context.WithCancel(root)
	record := IssuedLink{ID: primitive.NewObjectID(), ExpiresAt: time.Now().Add(time.Hour)}
	app := &App{
		RootCtx:       root,
		expiryCancels: map[string]context.CancelFunc{record.ID.Hex(): oldCancel},
	}
	app.scheduleExpiry(record)
	if oldCtx.Err() == nil {
		t.Fatal("scheduleExpiry did not cancel the previous task for the same link")
	}
	app.expiryMu.Lock()
	_, exists := app.expiryCancels[record.ID.Hex()]
	app.expiryMu.Unlock()
	if !exists {
		t.Fatal("scheduleExpiry did not register the replacement task")
	}
	app.cancelExpiryTask(record.ID.Hex())
}

func TestRestorePendingExpiriesSchedulesStoredLinks(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("pending links", func(mt *mtest.T) {
		id := primitive.NewObjectID()
		expiresAt := time.Now().Add(time.Hour).UTC()
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "test.issued_links", mtest.FirstBatch, bson.D{
			{Key: "_id", Value: id},
			{Key: "invite_link", Value: "https://t.me/+pending"},
			{Key: "chat_id", Value: int64(-100123)},
			{Key: "expires_at", Value: expiresAt},
			{Key: "revoked", Value: false},
		}))
		app := &App{
			Store:         &Store{Issued: mt.Coll},
			RootCtx:       context.Background(),
			expiryCancels: make(map[string]context.CancelFunc),
		}
		if err := app.restorePendingExpiries(context.Background()); err != nil {
			t.Fatalf("restorePendingExpiries() error = %v", err)
		}
		app.expiryMu.Lock()
		_, exists := app.expiryCancels[id.Hex()]
		app.expiryMu.Unlock()
		if !exists {
			t.Fatal("restorePendingExpiries did not schedule the stored invite")
		}
		app.cancelExpiryTask(id.Hex())
	})
}

func TestUpdateAndHandlerGuardsIgnoreIncompletePayloads(t *testing.T) {
	app := &App{RootCtx: context.Background()}
	app.handleUpdate(Update{})
	app.handleCallbackQuery(context.Background(), nil)
	app.handleCallbackQuery(context.Background(), &CallbackQuery{From: &User{ID: 1}})
	app.handleStart(context.Background(), &Message{Chat: &Chat{ID: 1}}, "")
	app.handleStart(context.Background(), &Message{From: &User{ID: 1}}, "")
}

func TestSendStartPageMediaAndTextBranches(t *testing.T) {
	tests := []struct {
		name          string
		config        StartConfig
		wantMethods   []string
		wantProtected bool
	}{
		{
			name:          "text only",
			config:        StartConfig{ID: StartConfigID, Text: "Welcome {user_name}"},
			wantMethods:   []string{"sendMessage"},
			wantProtected: true,
		},
		{
			name: "photo",
			config: StartConfig{
				ID: StartConfigID, Text: "Welcome", MediaType: stringPtrForTest("photo"), MediaFileID: stringPtrForTest("photo-id"),
			},
			wantMethods:   []string{"sendPhoto"},
			wantProtected: true,
		},
		{
			name: "animation",
			config: StartConfig{
				ID: StartConfigID, Text: "Welcome", MediaType: stringPtrForTest("animation"), MediaFileID: stringPtrForTest("animation-id"),
			},
			wantMethods:   []string{"sendAnimation"},
			wantProtected: true,
		},
		{
			name: "long photo caption",
			config: StartConfig{
				ID: StartConfigID, Text: strings.Repeat("x", 1030), MediaType: stringPtrForTest("photo"), MediaFileID: stringPtrForTest("photo-id"),
			},
			wantMethods:   []string{"sendPhoto", "sendMessage"},
			wantProtected: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var methods []string
			var protected []bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				methods = append(methods, strings.TrimPrefix(r.URL.Path, "/"))
				var payload map[string]any
				_ = json.NewDecoder(r.Body).Decode(&payload)
				protected = append(protected, payload["protect_content"] == true)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":101,"invite_link":"https://t.me/+example"}}`))
			}))
			defer server.Close()

			bot := &Bot{BaseURL: server.URL + "/", Client: server.Client(), Me: &User{ID: 9, FirstName: "Bot", Username: "example_bot"}}
			store := &Store{startConfig: &tt.config}
			app := NewApp(context.Background(), bot, store, map[int64]bool{})
			msg := &Message{From: &User{ID: 77, FirstName: "Alice"}, Chat: &Chat{ID: 77}}
			if !app.sendStartPage(context.Background(), msg) {
				t.Fatal("sendStartPage() returned false")
			}
			if len(methods) != len(tt.wantMethods) {
				t.Fatalf("Telegram methods = %#v, want %#v", methods, tt.wantMethods)
			}
			for i, want := range tt.wantMethods {
				if methods[i] != want {
					t.Errorf("method[%d] = %q, want %q", i, methods[i], want)
				}
				if protected[i] != tt.wantProtected {
					t.Errorf("protect_content[%d] = %v, want %v", i, protected[i], tt.wantProtected)
				}
			}
		})
	}
}

func TestSendStartPageDisabledAndFallbackBehavior(t *testing.T) {
	disabled := false
	store := &Store{startConfig: &StartConfig{ID: StartConfigID, Enabled: &disabled}}
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":101,"invite_link":"https://t.me/+example"}}`))
	}))
	bot := &Bot{BaseURL: server.URL + "/", Client: server.Client()}
	app := NewApp(context.Background(), bot, store, map[int64]bool{})
	msg := &Message{From: &User{ID: 1}, Chat: &Chat{ID: 1}}
	if !app.sendStartPage(context.Background(), msg) || calls != 1 {
		t.Fatalf("disabled Start page should send one unavailable prompt, success=%v calls=%d", calls == 1, calls)
	}
	server.Close()

	var fallbackCalls int
	fallbackServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackCalls++
		w.Header().Set("Content-Type", "application/json")
		if fallbackCalls == 1 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":400,"description":"failed"}`))
			return
		}
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":101,"invite_link":"https://t.me/+example"}}`))
	}))
	defer fallbackServer.Close()
	cfg := StartConfig{ID: StartConfigID, Text: "Welcome", MediaType: stringPtrForTest("photo"), MediaFileID: stringPtrForTest("bad-file")}
	app = NewApp(context.Background(), &Bot{BaseURL: fallbackServer.URL + "/", Client: fallbackServer.Client()}, &Store{startConfig: &cfg}, map[int64]bool{})
	if !app.sendStartPage(context.Background(), msg) || fallbackCalls != 2 {
		t.Fatalf("Start page fallback did not retry as text: success/calls=%v/%d", fallbackCalls == 2, fallbackCalls)
	}
}

func TestHandleStartInvalidDeepLinkSendsSafeError(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("unknown code", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "test.chats", mtest.FirstBatch))
		var responseText string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var payload map[string]any
			_ = json.NewDecoder(r.Body).Decode(&payload)
			responseText, _ = payload["text"].(string)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":101,"invite_link":"https://t.me/+example"}}`))
		}))
		defer server.Close()

		store := &Store{Chats: mt.Coll, chatsByCode: make(map[string]ChatDoc)}
		app := NewApp(context.Background(), &Bot{BaseURL: server.URL + "/", Client: server.Client()}, store, map[int64]bool{})
		msg := &Message{From: &User{ID: 77}, Chat: &Chat{ID: 77}}
		app.handleStart(context.Background(), msg, "missing-code")
		if !strings.Contains(responseText, "invalid or no longer available") {
			t.Fatalf("invalid deeplink response = %q", responseText)
		}
	})
}

func TestHandleCallbackQueryKeepsPublicAboutAccessible(t *testing.T) {
	var methods []string
	var editedText string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method := strings.TrimPrefix(r.URL.Path, "/")
		methods = append(methods, method)
		if method == "editMessageText" {
			var payload map[string]any
			_ = json.NewDecoder(r.Body).Decode(&payload)
			editedText, _ = payload["text"].(string)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
	}))
	defer server.Close()

	bot := &Bot{BaseURL: server.URL + "/", Client: server.Client(), Me: &User{FirstName: "Bot", Username: "example_bot"}}
	app := NewApp(context.Background(), bot, &Store{startConfig: &StartConfig{}}, map[int64]bool{99: true})
	call := &CallbackQuery{
		ID:   "about-callback",
		From: &User{ID: 77},
		Data: "start:about",
		Message: &Message{
			MessageID: 12,
			Chat:      &Chat{ID: 77},
		},
	}
	app.handleCallbackQuery(context.Background(), call)
	if len(methods) != 2 || methods[0] != "answerCallbackQuery" || methods[1] != "editMessageText" {
		t.Fatalf("public About callback methods = %#v", methods)
	}
	if !strings.Contains(editedText, "<b><u>Aʙᴏᴜᴛ ᴍᴇ</u></b>") {
		t.Fatalf("About callback edited unexpected text: %q", editedText)
	}
}

func TestHandleCallbackQueryBlocksNonOwnerActions(t *testing.T) {
	var response map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&response)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
	}))
	defer server.Close()

	app := NewApp(context.Background(), &Bot{BaseURL: server.URL + "/", Client: server.Client()}, &Store{}, map[int64]bool{99: true})
	app.handleCallbackQuery(context.Background(), &CallbackQuery{
		ID:   "blocked-callback",
		From: &User{ID: 77},
		Data: "home",
		Message: &Message{
			MessageID: 12,
			Chat:      &Chat{ID: 77},
		},
	})
	if response["text"] != "Not allowed" || response["show_alert"] != true {
		t.Fatalf("non-owner callback response = %#v", response)
	}
}

func TestExpireOneLinkDeliversFailureReportToEveryOwnerBeforeDeleting(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("all owner reports delivered", func(mt *mtest.T) {
		mt.AddMockResponses(
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}),
		)
		var mu sync.Mutex
		notified := make(map[int64]bool)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var payload struct {
				ChatID int64 `json:"chat_id"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Errorf("Decode sendMessage payload: %v", err)
			}
			mu.Lock()
			notified[payload.ChatID] = true
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":1,"chat":{"id":111,"type":"private"}}}`))
		}))
		defer server.Close()

		app := &App{
			Bot:      &Bot{BaseURL: server.URL + "/", Client: server.Client()},
			Store:    &Store{Issued: mt.Coll},
			RootCtx:  context.Background(),
			OwnerIDs: map[int64]bool{111: true, 222: true},
		}
		record := IssuedLink{
			ID:              primitive.NewObjectID(),
			ChatID:          -100123,
			ChatTitle:       "Announcements",
			InviteLink:      "https://t.me/+failed",
			ExpiresAt:       time.Now().Add(-time.Second),
			RevokeAttempts:  1 + inviteRevokeMaxRetries,
			LastRevokeError: "Bad Request: CHAT_ADMIN_REQUIRED",
		}
		app.expireOneLink(context.Background(), record.ID.Hex(), record)

		mu.Lock()
		defer mu.Unlock()
		if len(notified) != 2 || !notified[111] || !notified[222] {
			t.Fatalf("owner notifications = %#v, want both owner IDs", notified)
		}
	})
}

func TestExpireOneLinkRetainsRecordWhenOwnerReportCannotBeDelivered(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("uncertain notification requires review", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "n", Value: 1},
			bson.E{Key: "nModified", Value: 1},
		))
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":500,"description":"temporary send failure"}`))
		}))
		defer server.Close()

		app := &App{
			Bot:            &Bot{BaseURL: server.URL + "/", Client: server.Client()},
			Store:          &Store{Issued: mt.Coll},
			RootCtx:        context.Background(),
			OwnerIDs:       map[int64]bool{111: true},
			expiryCancels:  make(map[string]context.CancelFunc),
			expiryContexts: make(map[string]context.Context),
		}
		record := IssuedLink{
			ID:              primitive.NewObjectID(),
			ChatID:          -100123,
			ChatTitle:       "Announcements",
			InviteLink:      "https://t.me/+failed",
			ExpiresAt:       time.Now().Add(-time.Second),
			RevokeAttempts:  1 + inviteRevokeMaxRetries,
			LastRevokeError: "Bad Request: CHAT_ADMIN_REQUIRED",
		}
		app.expireOneLink(context.Background(), record.ID.Hex(), record)
		app.expiryMu.Lock()
		_, retryScheduled := app.expiryCancels[record.ID.Hex()]
		app.expiryMu.Unlock()
		if retryScheduled {
			t.Fatal("an unconfirmed notification must not be retried blindly")
		}
		app.cancelExpiryTask(record.ID.Hex())

		for _, event := range mt.GetAllStartedEvents() {
			if event.CommandName == "delete" {
				t.Fatal("invite record must not be deleted before owner notification succeeds")
			}
		}
	})
}

func TestLockPickerDoesNotSerializeDifferentOwners(t *testing.T) {
	app := &App{}
	unlockFirst := app.lockPicker(111)
	secondOwnerAcquired := make(chan struct{})
	go func() {
		unlock := app.lockPicker(222)
		close(secondOwnerAcquired)
		unlock()
	}()
	select {
	case <-secondOwnerAcquired:
	case <-time.After(time.Second):
		unlockFirst()
		t.Fatal("picker lock for another owner was blocked")
	}
	unlockFirst()
}
