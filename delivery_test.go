package main

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestAllInfoKeepsCompleteRowsAndNumbers(t *testing.T) {
	chats := make([]ChatDoc, 350)
	for i := range chats {
		chats[i] = ChatDoc{
			ChatID: -1001234567800 - int64(i),
			Title:  "🎬 A & B <Series>\n" + strings.Repeat("界", i%95),
			Code:   fmt.Sprintf("Code%021d", i),
		}
	}
	pages := allInfoPages(chats, "ExampleBot")
	if len(pages) < 3 {
		t.Fatal("expected multiple pages")
	}
	index := 0
	for _, page := range pages {
		if !strings.HasPrefix(page, "<i>") || !strings.HasSuffix(page, "</i>") || telegramHTMLLength(page) > 4096 {
			t.Fatalf("invalid page length or formatting: %d", telegramHTMLLength(page))
		}
		body := html.UnescapeString(strings.TrimSuffix(strings.TrimPrefix(page, "<i>"), "</i>"))
		for _, line := range strings.Split(body, "\n") {
			if index >= len(chats) {
				t.Fatal("unexpected extra row")
			}
			chat := chats[index]
			want := fmt.Sprintf("%d. %s / %d / https://t.me/ExampleBot?start=%s", index+1, strings.TrimSpace(strings.ReplaceAll(chat.Title, "\n", " ")), chat.ChatID, chat.Code)
			if line != want {
				t.Fatalf("row %d: %q, want %q", index+1, line, want)
			}
			index++
		}
	}
	if index != len(chats) {
		t.Fatalf("only %d entries delivered", index)
	}
}

func TestAllInfoExactLimit(t *testing.T) {
	chats := []ChatDoc{{ChatID: -10012, Title: "🎬", Code: "First"}, {ChatID: -10013, Title: "B", Code: "Second"}}
	initial := allInfoPages(chats, "Bot")[0]
	chats[0].Title += strings.Repeat("x", 4096-telegramHTMLLength(initial))
	if pages := allInfoPages(chats, "Bot"); len(pages) != 1 || telegramHTMLLength(pages[0]) != 4096 {
		t.Fatal("an exact fit was split")
	}
	chats[0].Title += "x"
	pages := allInfoPages(chats, "Bot")
	if len(pages) != 2 || pages[1] != "<i>2. B / -10013 / https://t.me/Bot?start=Second</i>" {
		t.Fatal("the overflow row must move intact to the next page")
	}
	if empty := allInfoPages(nil, "Bot"); len(empty) != 1 || !strings.Contains(empty[0], "No chats") {
		t.Fatal("missing empty list prompt")
	}
}

func TestAllInfoOwnerOnlyAndNoGroupDisclosure(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var p SendMessageParams
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil || !strings.Contains(p.Text, "private chat") || strings.Contains(p.Text, "t.me/") {
			t.Errorf("unexpected group response: %v %s", err, p.Text)
		}
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":9}}`))
	}))
	defer server.Close()
	bot := &Bot{Client: server.Client(), BaseURL: server.URL + "/", Me: &User{Username: "Bot"}}
	app := NewApp(context.Background(), bot, nil, map[int64]bool{7: true})
	app.handleMessage(context.Background(), &Message{From: &User{ID: 8}, Chat: &Chat{ID: 8, Type: "private"}, Text: "/all_info"})
	app.handleMessage(context.Background(), &Message{From: &User{ID: 7}, Chat: &Chat{ID: -1001, Type: "supergroup"}, Text: "/all_info@Bot"})
	if calls.Load() != 1 {
		t.Fatal("only the owner should receive the private chat reminder")
	}
}

func TestAllInfoCommandSendsEachPageOnce(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("private owner", func(mt *mtest.T) {
		chats := make([]ChatDoc, 150)
		for i := range chats {
			chats[i] = ChatDoc{ChatID: -100001 - int64(i), Title: "Example", Code: fmt.Sprintf("ABC%d", i)}
		}
		pages := allInfoPages(chats, "Bot")
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "test.ui", mtest.FirstBatch))
		for i := 0; i < len(pages)+4; i++ {
			mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}))
		}
		var count atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/sendMessage":
				i := int(count.Add(1)) - 1
				var p SendMessageParams
				if err := json.NewDecoder(r.Body).Decode(&p); err != nil || i >= len(pages) || p.Text != pages[i] || p.LinkPreviewOptions == nil || !p.LinkPreviewOptions.IsDisabled {
					t.Errorf("incorrect list page %d", i)
				}
				_, _ = fmt.Fprintf(w, `{"ok":true,"result":{"message_id":%d}}`, 20+i)
			case "/deleteMessage":
				if count.Load() == 0 {
					t.Error("deleted command before first page")
				}
				_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
			default:
				t.Errorf("unexpected API method %s", r.URL.Path)
			}
		}))
		defer server.Close()
		bot := &Bot{Client: server.Client(), BaseURL: server.URL + "/", Me: &User{Username: "Bot"}}
		app := NewApp(context.Background(), bot, &Store{chatsOrdered: chats, UIState: mt.Coll, BroadcastTasks: mt.Coll}, map[int64]bool{7: true})
		app.handleMessage(context.Background(), &Message{MessageID: 5, From: &User{ID: 7}, Chat: &Chat{ID: 7, Type: "private"}, Text: "/all_info"})
		if int(count.Load()) != len(pages) || len(pages) < 2 {
			t.Fatal("incorrect page count")
		}
	})
}

func TestLinkPostsAreStandalone(t *testing.T) {
	for _, kind := range []string{"text", "photo", "animation", "long-photo", "long-animation"} {
		t.Run(kind, func(t *testing.T) {
			media := strings.TrimPrefix(kind, "long-")
			id := "telegram-file-id"
			cfg := PostConfig{Caption: "Hello 🎬", Button: "Open ABC", MediaType: &media, MediaFileID: &id}
			cfg.CaptionEntities = []bson.M{{"offset": 0, "length": 5, "type": "bold"}}
			want := 1
			if strings.HasPrefix(kind, "long-") {
				cfg.Caption += strings.Repeat("x", 1025)
				want = 2
			}
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := int(calls.Add(1))
				var p map[string]any
				if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
					t.Error(err)
				}
				if p["reply_parameters"] != nil || p["reply_to_message_id"] != nil || p["protect_content"] != true {
					t.Errorf("unexpected reply or protection settings: %v", p)
				}
				if n == 1 && media != "text" && p[media] != id {
					t.Error("original file ID missing")
				}
				if n == want {
					key, entities := "text", "entities"
					if r.URL.Path != "/sendMessage" {
						key, entities = "caption", "caption_entities"
					}
					if p[key] != cfg.Caption || p[entities] == nil || p["parse_mode"] != nil {
						t.Error("caption or entities changed")
					}
					raw, _ := json.Marshal(p["reply_markup"])
					if !strings.Contains(string(raw), "Open ABC") || !strings.Contains(string(raw), "https://t.me/+fresh") {
						t.Error("button changed")
					}
				}
				_, _ = fmt.Fprintf(w, `{"ok":true,"result":{"message_id":%d}}`, n)
			}))
			defer server.Close()
			bot := &Bot{Client: server.Client(), BaseURL: server.URL + "/"}
			messages, err := prepareLinkPost(cfg).send(context.Background(), bot, 1, "https://t.me/+fresh", true)
			if err != nil || len(messages) != want || int(calls.Load()) != want {
				t.Fatalf("delivery count %d, error %v", len(messages), err)
			}
		})
	}
}

func TestHotDeepLinkNeedsOnlyCreateAndSend(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("cached destination", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}))
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch calls.Add(1) {
			case 1:
				if r.URL.Path != "/createChatInviteLink" {
					t.Error("expected fresh invite first")
				}
				_, _ = w.Write([]byte(`{"ok":true,"result":{"invite_link":"https://t.me/+fresh"}}`))
			case 2:
				if r.URL.Path != "/sendMessage" {
					t.Error("expected immediate standalone delivery")
				}
				_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":100}}`))
			default:
				t.Errorf("extra Telegram request %s", r.URL.Path)
			}
		}))
		defer server.Close()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cfg := defaultPostConfig()
		cfg.prepared = prepareLinkPost(cfg)
		store := &Store{Issued: mt.Coll, postConfig: &cfg}
		store.UpsertCachedChat(ChatDoc{Code: "ABC", ChatID: -100123, Active: true})
		store.ShouldRefreshChatMeta(-100123, time.Minute)
		bot := &Bot{Client: server.Client(), BaseURL: server.URL + "/", Me: &User{ID: 9, Username: "Bot"}}
		app := NewApp(ctx, bot, store, nil)
		app.handleMessage(ctx, &Message{From: &User{ID: 8}, Chat: &Chat{ID: 8, Type: "private"}, MessageID: 12, Text: "/start ABC"})
		if calls.Load() != 2 {
			t.Fatal("wrong number of requests for a cached invite")
		}
		events := mt.GetAllStartedEvents()
		if len(events) != 1 || events[0].CommandName != "insert" {
			t.Fatal("unexpected config or destination read")
		}
	})
}

func BenchmarkLinkPostPreparation(b *testing.B) {
	cfg := defaultPostConfig()
	cfg.MediaType, cfg.MediaFileID = stringPtrForTest("photo"), stringPtrForTest("file-id")
	cfg.prepared = prepareLinkPost(cfg)
	store := &Store{postConfig: &cfg}
	b.Run("rebuild", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = prepareLinkPost(cfg)
		}
	})
	b.Run("cached", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = store.cachedLinkPost()
		}
	})
}
