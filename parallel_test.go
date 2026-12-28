package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestPublicCleanupOrderedWithoutBlockingOtherChats(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	app := NewApp(ctx, nil, nil, nil)
	release := make(chan struct{})
	completed := make(chan int, 3)
	app.afterPublicDelivery(ctx, 7, func(ctx context.Context) {
		select {
		case <-release:
			completed <- 1
		case <-ctx.Done():
		}
	})
	app.afterPublicDelivery(ctx, 7, func(context.Context) { completed <- 2 })
	app.afterPublicDelivery(ctx, 8, func(context.Context) { completed <- 3 })
	select {
	case n := <-completed:
		if n != 3 {
			t.Fatal("same chat cleanup ran out of order")
		}
	case <-ctx.Done():
		t.Fatal("one chat blocked another")
	}
	close(release)
	app.cleanupDone.Wait()
	if len(completed) != 2 || <-completed != 1 || <-completed != 2 {
		t.Fatal("missing or unordered cleanup")
	}
	app.cleanupTails.Range(func(_, _ any) bool {
		t.Error("cleanup state leaked")
		return false
	})
}

func TestParallelRefreshAndReplacement(t *testing.T) {
	store := &Store{}
	var winners atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if store.ShouldRefreshChatMeta(-123, time.Minute) {
				winners.Add(1)
			}
		}()
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatal("concurrent starts should share one metadata refresh")
	}
	store.UpsertCachedChat(ChatDoc{Code: "ABC", ChatID: -456, Title: "New"})
	if store.updateDestinationMeta("ABC", -123, "Stale", nil, true) {
		t.Fatal("stale background request changed replacement")
	}
	if doc, ok, _ := store.linkSnapshot("ABC"); !ok || doc.Title != "New" {
		t.Fatal("replacement missing")
	}
}

func TestInviteCheckpointRetryArmsOnlyOneTimer(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("ambiguous insert", func(mt *mtest.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		app := NewApp(ctx, nil, &Store{Issued: mt.Coll}, nil)
		mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 11000, Message: "already exists"}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}))
		rec := IssuedLink{ID: primitive.NewObjectID(), ExpiresAt: time.Now().Add(time.Hour)}
		if err := <-app.checkpointInvite(rec); err != nil {
			t.Fatal(err)
		}
		events := mt.GetAllStartedEvents()
		if len(events) != 2 || events[1].CommandName != "update" || !strings.Contains(events[1].Command.String(), "$setOnInsert") {
			t.Fatal("retry must not replace an existing checkpoint")
		}
		app.expiryMu.Lock()
		active := len(app.expiryContexts) == 1 && app.expiryContexts[rec.ID.Hex()] != nil
		app.expiryMu.Unlock()
		if !active {
			t.Fatal("missing expiry task")
		}
	})
}

func TestExpiryDuringSplitDeliveryFloodWait(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("only unsent text retries", func(mt *mtest.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		for i := 0; i < 3; i++ {
			mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}))
		}
		var creates, photos, texts, revokes atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/createChatInviteLink":
				n := creates.Add(1)
				expiry := time.Now().Add(time.Minute).Unix()
				if n == 1 {
					expiry = time.Now().Add(time.Second).Unix()
				}
				_, _ = fmt.Fprintf(w, `{"ok":true,"result":{"invite_link":"https://t.me/+fresh%d","expire_date":%d}}`, n, expiry)
			case "/sendPhoto":
				photos.Add(1)
				_, _ = fmt.Fprint(w, `{"ok":true,"result":{"message_id":10}}`)
			case "/sendMessage":
				if texts.Add(1) == 1 {
					w.WriteHeader(429)
					_, _ = fmt.Fprint(w, `{"ok":false,"error_code":429,"parameters":{"retry_after":2}}`)
					return
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !strings.Contains(fmt.Sprint(body["reply_markup"]), "+fresh2") {
					t.Error("expired invitation reused")
				}
				_, _ = fmt.Fprint(w, `{"ok":true,"result":{"message_id":11}}`)
			case "/revokeChatInviteLink":
				revokes.Add(1)
				_, _ = fmt.Fprint(w, `{"ok":true,"result":true}`)
			default:
				t.Errorf("unexpected call %s", r.URL.Path)
			}
		}))
		defer server.Close()
		cfg := PostConfig{Caption: strings.Repeat("x", 1100), MediaType: stringPtrForTest("photo"), MediaFileID: stringPtrForTest("file")}
		cfg.prepared = prepareLinkPost(cfg)
		store := &Store{Issued: mt.Coll, postConfig: &cfg}
		store.UpsertCachedChat(ChatDoc{Code: "ABC", ChatID: -23, Active: true})
		store.ShouldRefreshChatMeta(-23, time.Minute)
		app := NewApp(ctx, &Bot{BaseURL: server.URL + "/", Client: server.Client(), Me: &User{ID: 99}}, store, nil)
		app.handleStart(ctx, &Message{From: &User{ID: 7}, Chat: &Chat{ID: 7, Type: "private"}}, "ABC")
		if creates.Load() != 2 || photos.Load() != 1 || texts.Load() != 2 || revokes.Load() != 1 {
			t.Fatalf("creates=%d photos=%d texts=%d revokes=%d", creates.Load(), photos.Load(), texts.Load(), revokes.Load())
		}
	})
}

func BenchmarkDeepLinkLookup(b *testing.B) {
	cfg := defaultPostConfig()
	cfg.prepared = prepareLinkPost(cfg)
	store := &Store{postConfig: &cfg}
	store.UpsertCachedChat(ChatDoc{Code: "ABC", ChatID: -23})
	b.Run("separate", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			store.GetChatByCodeCached("ABC")
			store.cachedLinkPost()
		}
	})
	b.Run("combined", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			store.linkSnapshot("ABC")
		}
	})
}
