package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestOrderedUpdatesDoNotBlockOtherUsers(t *testing.T) {
	var w updateWindow
	queue := make(chan Update, 3)
	ctx := context.Background()
	owner := &User{ID: 7}
	first := Update{UpdateID: 1, Message: &Message{From: owner}}
	second := Update{UpdateID: 2, CallbackQuery: &CallbackQuery{From: owner}}
	third := Update{UpdateID: 3, Message: &Message{From: owner}}
	other := Update{UpdateID: 4, Message: &Message{From: &User{ID: 9}}}
	if !w.enqueue(ctx, queue, first) || (<-queue).UpdateID != 1 {
		t.Fatal("first message not dispatched")
	}
	for _, u := range []Update{second, third, second, other} {
		if !w.enqueue(ctx, queue, u) {
			t.Fatal("unexpected admission failure")
		}
	}
	if w.enqueue(ctx, queue, Update{UpdateID: 5}) || len(queue) != 1 || (<-queue).UpdateID != 4 {
		t.Fatal("per-user backlog broke capacity or blocked another user")
	}
	w.complete(4)
	for i := int64(1); i <= 2; i++ {
		if next, ok := w.complete(i); !ok || next.UpdateID != i+1 {
			t.Fatalf("wrong order after %d: %#v", i, next)
		}
	}
	if _, ok := w.complete(3); ok || len(w.pending) != 0 || w.waiting != 0 || len(w.active) != 0 {
		t.Fatal("completed actor still occupies queue space")
	}
}

func TestCancelAdmissionDuringBusyOwnerUpdate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	app := NewApp(context.Background(), &Bot{Me: &User{Username: "ExampleBot"}}, nil, map[int64]bool{7: true})
	app.broadcastCancels[7] = cancel
	w := updateWindow{onAdmit: app.interruptOnCancel}
	queue := make(chan Update, 4)
	for i, command := range []string{"/broadcast", "/cancel@AnotherBot", "/cancel@EXAMPLEBOT"} {
		if !w.enqueue(context.Background(), queue, Update{UpdateID: int64(i + 1), Message: &Message{From: &User{ID: 7}, Text: command}}) {
			t.Fatal("command rejected")
		}
		if (ctx.Err() != nil) != (i == 2) {
			t.Fatalf("wrong cancellation state after %s", command)
		}
	}
}

func TestOldPanelAndOldPageCannotMutateSettings(t *testing.T) {
	app := NewApp(context.Background(), nil, nil, map[int64]bool{8: true})
	ctx := context.WithValue(context.Background(), panelTrackerKey{}, app.ownerTracker(8))
	keyboard := settingsKeyboard("allsettings:home")
	call := &CallbackQuery{
		From:    &User{ID: 8},
		Message: &Message{Chat: &Chat{ID: 8}, MessageID: 12, ReplyMarkup: keyboard},
		Data:    "cfg:default",
	}
	rememberPanel(ctx, 8, 12, keyboard)
	if !app.currentOwnerButton(ctx, call) {
		t.Fatal("current action rejected")
	}
	rememberPanel(ctx, 8, 12, allSettingsKeyboard(false))
	if app.currentOwnerButton(ctx, call) {
		t.Fatal("accepted a button from a previous page")
	}
	rememberPanel(ctx, 8, 13, keyboard)
	if app.currentOwnerButton(ctx, call) {
		t.Fatal("accepted a superseded panel")
	}
}

func TestAboutButtonCannotToggleTwice(t *testing.T) {
	disabled := false
	on := startSettingsKeyboard("", StartConfig{})
	off := startSettingsKeyboard("", StartConfig{AboutEnabled: &disabled})
	if !hasCallback(on, "startcfg:about_disable") || !hasCallback(off, "startcfg:about_enable") || hasCallback(off, "startcfg:about_disable") {
		t.Fatal("About does not use an explicit target state")
	}
}

func TestUnconfirmedResponsePreservesPreviousPanel(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"ok":true,"result":{}}`))
	}))
	defer server.Close()
	tracker := &panelTracker{messageID: 27}
	ctx := context.WithValue(context.Background(), panelTrackerKey{}, tracker)
	bot := &Bot{Client: server.Client(), BaseURL: server.URL + "/"}
	_, err := bot.SendMessage(ctx, SendMessageParams{ChatID: 1, Text: homeText(), ReplyMarkup: allSettingsKeyboard(false)})
	if err == nil || calls.Load() != 1 || tracker.messageID != 27 {
		t.Fatal("missing message ID replaced an existing panel or caused a retry")
	}
}

func TestTelegramTransportErrorsHideToken(t *testing.T) {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded, errors.New("network failure")} {
		err := telegramTransportError("sendMessage", &url.Error{Op: "Post", URL: "https://example.com/botSECRET/sendMessage", Err: cause})
		if strings.Contains(err.Error(), "SECRET") {
			t.Fatal("request URL leaked into an error")
		}
	}
}

func TestRepeatedHeaderFloodWaitWithIdenticalOperation(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/deleteMessage" {
			t.Errorf("unexpected method: %s", r.URL.Path)
		}
		if attempts.Add(1) <= 2 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
	}))
	defer server.Close()
	bot := &Bot{BaseURL: server.URL + "/", Client: server.Client()}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	start := time.Now()
	if err := bot.DeleteMessage(ctx, 5, 8); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 3 || time.Since(start) < 2*time.Second {
		t.Fatal("each rejection must be respected before retrying")
	}
}

func TestConcurrentColdStartLoadsConfigOnce(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("one database request", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "test.settings", mtest.FirstBatch, bson.D{{Key: "text", Value: "Saved caption"}}))
		store := &Store{Settings: mt.Coll}
		var wg sync.WaitGroup
		for i := 0; i < 32; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cfg, err := store.GetStartConfig(context.Background())
				if err != nil || cfg.Text != "Saved caption" {
					t.Errorf("invalid config: %#v %v", cfg, err)
				}
			}()
		}
		wg.Wait()
		if n := len(mt.GetAllStartedEvents()); n != 1 {
			t.Fatalf("got %d reads, expected one", n)
		}
	})
}

func BenchmarkCachedChatPage10000(b *testing.B) {
	store := &Store{chatsOrdered: make([]ChatDoc, 10000)}
	for i := range store.chatsOrdered {
		store.chatsOrdered[i] = ChatDoc{Title: "Example destination", Code: "example"}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = store.chatKeyboard(i%500, "allsettings:chats", false)
	}
}

func TestPinRecoveryDoesNotCopyAgain(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("resume only pin", func(mt *mtest.T) {
		for i := 0; i < 4; i++ {
			mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}))
		}
		var pins, copies atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/pinChatMessage":
				pins.Add(1)
				_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
			case "/sendMessage":
				_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":9}}`))
			default:
				copies.Add(1)
				t.Errorf("unexpected operation %s", r.URL.Path)
			}
		}))
		defer server.Close()
		app := NewApp(context.Background(), &Bot{Client: server.Client(), BaseURL: server.URL + "/"}, &Store{BroadcastTasks: mt.Coll, UIState: mt.Coll}, map[int64]bool{7: true})
		past := time.Now().Add(-time.Second)
		app.runBroadcast(context.Background(), BroadcastTaskDoc{
			ID: "pin", OwnerID: 7, ChatID: 7, Status: "flood_wait", RetryAt: &past,
			RecipientIDs: []int64{22, 33}, NextIndex: 1, CurrentUserID: 33, Operation: "pin",
			Pin: true, CurrentMessageID: 45, Delivered: 2,
		})
		if pins.Load() != 1 || copies.Load() != 0 {
			t.Fatal("pin recovery must never resend the source")
		}
	})
}

func TestInterruptPersistsCancellationBeforeUI(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("pending flood", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}))
		app := NewApp(context.Background(), nil, &Store{BroadcastTasks: mt.Coll}, map[int64]bool{7: true})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		app.broadcastContexts[7] = ctx
		app.broadcastCancels[7] = cancel
		app.interruptBroadcast(7)
		deadline := time.Now().Add(time.Hour)
		app.runBroadcast(ctx, BroadcastTaskDoc{ID: "paused", OwnerID: 7, Status: "flood_wait", RetryAt: &deadline})
		events := mt.GetAllStartedEvents()
		if len(events) != 1 || events[0].CommandName != "update" {
			t.Fatal("missing durable cancellation")
		}
		value := events[0].Command.Lookup("updates", "0", "u", "$set", "status")
		if status, ok := value.StringValueOK(); !ok || status != "cancelled" {
			t.Fatalf("incorrect stored status: %v", value)
		}
		if !app.interruptBroadcast(7) {
			t.Fatal("the command lost its cancellation acknowledgement")
		}
	})
}

func TestTerminalBroadcastCannotResume(t *testing.T) {
	app := NewApp(context.Background(), nil, nil, map[int64]bool{7: true})
	for _, state := range []string{"completed", "cancelled", "needs_review", "copy_in_flight", "pin_in_flight"} {
		app.runBroadcast(context.Background(), BroadcastTaskDoc{OwnerID: 7, Status: state, RecipientIDs: []int64{42}})
	}
}

func TestCachedChatPageBoundary(t *testing.T) {
	store := &Store{chatsOrdered: make([]ChatDoc, HomePageSize+1)}
	store.chatsOrdered[HomePageSize].Code = "last"
	previous := store.chatKeyboard(0, "allsettings:chats", false)
	last := store.chatKeyboard(1, "allsettings:chats", false)
	if store.chatPages() != 2 || hasCallback(previous, "chat:last") || !hasCallback(last, "chat:last") || !hasCallback(last, "allsettings:chats") {
		t.Fatal("wrong page or parent for cached list")
	}
}
