package main

import (
	"context"
	"fmt"
)

// Only the current owner panel is retained, never a navigation history.
// The per-owner lock serializes all reads and writes to this snapshot.
type panelTrackerKey struct{}

type panelTracker struct {
	chatID    int64
	messageID int64
	keyboard  *InlineKeyboardMarkup
}

func (a *App) ownerTracker(id int64) *panelTracker {
	value, _ := a.ownerPanels.LoadOrStore(id, &panelTracker{})
	return value.(*panelTracker)
}

func rememberPanel(ctx context.Context, chatID, id int64, markup any) {
	tracker, _ := ctx.Value(panelTrackerKey{}).(*panelTracker)
	keyboard, _ := markup.(*InlineKeyboardMarkup)
	if tracker != nil && keyboard != nil && id > 0 {
		*tracker = panelTracker{chatID, id, keyboard}
	}
}

func hasCallback(markup *InlineKeyboardMarkup, data string) bool {
	if markup == nil || data == "" {
		return false
	}
	for _, row := range markup.InlineKeyboard {
		for _, button := range row {
			if button.CallbackData == data {
				return true
			}
		}
	}
	return false
}

func (a *App) currentOwnerButton(ctx context.Context, call *CallbackQuery) bool {
	msg := call.Message
	if !hasCallback(msg.ReplyMarkup, call.Data) {
		return false
	}
	panel := a.ownerTracker(call.From.ID)
	if panel.chatID == msg.Chat.ID {
		return panel.messageID == msg.MessageID && hasCallback(panel.keyboard, call.Data)
	}
	// After restart, verify the message against saved IDs before allowing
	// administrative actions. An unrelated forwarded keyboard cannot authorize one.
	keys := []string{
		fmt.Sprintf("home:%d", msg.Chat.ID),
		fmt.Sprintf("settings:%d", msg.Chat.ID),
		fmt.Sprintf("commands:%d", msg.Chat.ID),
	}
	for _, state := range a.Store.FindUIStates(ctx, keys) {
		if state.MessageID == msg.MessageID && msg.MessageID > 0 {
			*panel = panelTracker{msg.Chat.ID, msg.MessageID, msg.ReplyMarkup}
			return true
		}
	}
	return false
}
