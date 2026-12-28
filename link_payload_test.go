package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
)

// Compare the actual wire bytes with the typed requests used before caching.
func TestLinkPayloadWireParity(t *testing.T) {
	const chatID int64 = -1001234567890
	const invite = "https://t.me/+example?x=1&y=\"two\""
	const label = "🎬 \"Open\" <&> \\ {{url}}"
	for _, kind := range []string{"text", "photo", "animation"} {
		for _, size := range []int{42, 1024, 1025} {
			for _, formatted := range []bool{false, true} {
				for _, protect := range []bool{false, true} {
					name := fmt.Sprintf("%s/%d/entities=%t/protect=%t", kind, size, formatted, protect)
					t.Run(name, func(t *testing.T) {
						caption := strings.Repeat("x", size)
						file := "telegram-file-id"
						cfg := PostConfig{Caption: caption, Button: label, MediaType: &kind, MediaFileID: &file}
						mode := "HTML"
						if formatted {
							cfg.CaptionEntities = []bson.M{{"type": "bold", "offset": 0, "length": 3}}
							mode = ""
						}
						post := prepareLinkPost(cfg)
						if post.err != nil {
							t.Fatal(post.err)
						}
						markup := &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{{{Text: label, URL: invite}}}}
						check := func(p *linkPayload, method string, params any) {
							t.Helper()
							if p == nil || p.method != method {
								t.Fatalf("expected %s", method)
							}
							want, err := json.Marshal(params)
							if err != nil {
								t.Fatal(err)
							}
							got, err := p.encode(chatID, invite, protect)
							if err != nil || !bytes.Equal(got, want) {
								t.Fatalf("unexpected %s body: %s, want %s (%v)", method, got, want, err)
							}
						}
						if kind != "text" {
							params := SendMediaParams{ChatID: chatID, ProtectContent: protect}
							method := "sendPhoto"
							if kind == "photo" {
								params.Photo = file
							} else {
								method, params.Animation = "sendAnimation", file
							}
							if size > 1024 {
								check(post.media, method, params)
							} else {
								if post.media != nil {
									t.Fatal("unexpected split")
								}
								params.Caption, params.ParseMode = caption, mode
								params.CaptionEntities, params.ReplyMarkup = cfg.RawEntities(), markup
								check(&post.final, method, params)
								return
							}
						}
						check(&post.final, "sendMessage", SendMessageParams{
							ChatID:             chatID,
							Text:               caption,
							Entities:           cfg.RawEntities(),
							ParseMode:          mode,
							LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
							ProtectContent:     protect,
							ReplyMarkup:        markup,
						})
					})
				}
			}
		}
	}
}

func TestLinkPayloadConcurrentIsolation(t *testing.T) {
	cfg := PostConfig{Caption: "<b>🎬</b>\n\"chat_id\":0, \\ {{url}}", Button: "Visit"}
	cfg.prepared = prepareLinkPost(cfg)
	store := &Store{postConfig: &cfg}
	old := store.cachedLinkPost()
	var wg sync.WaitGroup
	for id := int64(1); id <= 100; id++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			url := fmt.Sprintf("https://t.me/+invite%d", id)
			raw, err := old.final.encode(id, url, id%2 == 0)
			var msg SendMessageParams
			kb := &InlineKeyboardMarkup{}
			msg.ReplyMarkup = kb
			if err != nil || json.Unmarshal(raw, &msg) != nil || msg.ChatID != id || msg.Text != cfg.Caption ||
				msg.ProtectContent != (id%2 == 0) || len(kb.InlineKeyboard) != 1 || len(kb.InlineKeyboard[0]) != 1 ||
				kb.InlineKeyboard[0][0].URL != url {
				t.Errorf("incorrect payload for chat %d", id)
			}
		}(id)
	}
	store.InvalidatePostConfig()
	if store.cachedLinkPost() != nil {
		t.Fatal("stale payload after edit")
	}
	wg.Wait()
}

func TestLinkPayloadOwnerPanel(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"ok":true,"result":{"message_id":91}}`)
	}))
	defer server.Close()
	tracker := &panelTracker{}
	ctx := context.WithValue(context.Background(), panelTrackerKey{}, tracker)
	bot := &Bot{Client: server.Client(), BaseURL: server.URL + "/"}
	const invite = "https://t.me/+fresh"
	_, err := prepareLinkPost(defaultPostConfig()).send(ctx, bot, 5, invite, false)
	if err != nil || tracker.chatID != 5 || tracker.messageID != 91 || tracker.keyboard == nil ||
		tracker.keyboard.InlineKeyboard[0][0].URL != invite {
		t.Fatalf("owner panel not tracked: %v", err)
	}
}

func BenchmarkLinkPayload(b *testing.B) {
	cfg := defaultPostConfig()
	post := prepareLinkPost(cfg)
	const invite = "https://t.me/+example"
	b.Run("marshal", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_, err := json.Marshal(SendMessageParams{
				ChatID:             22,
				Text:               cfg.Caption,
				ParseMode:          "HTML",
				ProtectContent:     true,
				LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
				ReplyMarkup:        &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{{{Text: cfg.Button, URL: invite}}}},
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("cached", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := post.final.encode(22, invite, true); err != nil {
				b.Fatal(err)
			}
		}
	})
}
