package main

import (
	"context"
	"fmt"
	"html"
	"log"
	"strings"
)

const telegramMessageLimit = 4096

func chatDeepLink(username, code string) string {
	return "https://t.me/" + strings.TrimPrefix(username, "@") + "?start=" + code
}

// Measure visible UTF-16 units before HTML escaping. An entry is appended
// whole or moved to the next message, with its original list number.
func allInfoPages(chats []ChatDoc, username string) []string {
	if len(chats) == 0 {
		return []string{"<i>No chats have been added yet.</i>"}
	}
	if strings.TrimPrefix(username, "@") == "" {
		return []string{"<i>Could not load the bot username. Please try again.</i>"}
	}
	var pages []string
	var page strings.Builder
	used := 0
	flush := func() {
		if used > 0 {
			pages = append(pages, "<i>"+page.String()+"</i>")
			page.Reset()
			used = 0
		}
	}
	for i, chat := range chats {
		name := strings.Join(strings.Fields(chat.Title), " ")
		if name == "" {
			name = "Untitled chat"
		}
		line := fmt.Sprintf("%d. %s / %d / %s", i+1, name, chat.ChatID, chatDeepLink(username, chat.Code))
		size := telegramTextLength(line)
		if size > telegramMessageLimit || chat.Code == "" || chat.ChatID == 0 {
			return []string{fmt.Sprintf("<i>Check the saved details for chat %d before requesting the list again.</i>", i+1)}
		}
		if used > 0 && used+1+size > telegramMessageLimit {
			flush()
		}
		if used > 0 {
			page.WriteByte('\n')
			used++
		}
		page.WriteString(html.EscapeString(line))
		used += size
	}
	flush()
	return pages
}

func (a *App) handleAllInfo(ctx context.Context, msg *Message) {
	if msg == nil || msg.From == nil || msg.Chat == nil || !a.isOwner(msg.From.ID) {
		return
	}
	if msg.Chat.Type != "private" || msg.Chat.ID != msg.From.ID {
		_, _ = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: msg.Chat.ID,
			Text:   "<i>Use /all_info in a private chat with me to view your saved chats.</i>",
		})
		return
	}
	pages := allInfoPages(a.Store.GetActiveChatsCached(), a.Bot.Me.Username)
	key := fmt.Sprintf("start:%d", msg.From.ID)
	for i, body := range pages {
		sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:             msg.Chat.ID,
			Text:               body,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
		})
		if err != nil {
			log.Printf("Could not confirm chat list page %d of %d: %v", i+1, len(pages), err)
			if ctx.Err() == nil {
				notice, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
					ChatID: msg.Chat.ID,
					Text:   fmt.Sprintf("<i>Could not confirm delivery of part %d of %d. Please check the list before running /all_info again.</i>", i+1, len(pages)),
				})
				if sendErr == nil {
					a.trackOwnerPrompt(ctx, msg.From.ID, msg.Chat.ID, notice.MessageID)
				}
			}
			return
		}
		if i == 0 {
			a.finishCommandMessages(ctx, msg, sent)
		} else {
			a.Store.AddUIStatePrompt(ctx, key, sent.MessageID)
		}
	}
}
