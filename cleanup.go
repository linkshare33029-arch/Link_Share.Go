package main

import "context"

// Telegram accepts at most 100 message IDs in a single deleteMessages call.
// Only fall back to individual deletes when Telegram rejected the batch.
func (b *Bot) deleteBatch(ctx context.Context, chatID int64, ids []int64) {
	for len(ids) > 0 && ctx.Err() == nil {
		n := min(len(ids), 100)
		batch := ids[:n]
		ids = ids[n:]
		if n > 1 {
			err := b.call(ctx, "deleteMessages", map[string]any{
				"chat_id":     chatID,
				"message_ids": batch,
			}, nil)
			if !isBadRequest(err) {
				continue
			}
		}
		for _, id := range batch {
			_ = b.DeleteMessage(ctx, chatID, id)
		}
	}
}
