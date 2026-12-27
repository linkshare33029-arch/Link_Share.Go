package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func (a *App) loadBroadcastRecipients(ctx context.Context) ([]int64, error) {
	var userDoc bson.M
	if err := a.Store.Users.FindOne(ctx, bson.M{"_id": "all"}).Decode(&userDoc); err != nil {
		return nil, fmt.Errorf("could not load broadcast recipients: %w", err)
	}
	rawIDs, _ := userDoc["id"].(string)
	return parseBroadcastRecipientIDs(rawIDs), nil
}

func parseBroadcastRecipientIDs(rawIDs string) []int64 {
	recipients := make([]int64, 0)
	seen := make(map[int64]bool)
	for _, raw := range strings.Split(rawIDs, ",") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		userID, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			log.Printf("Ignoring invalid user ID in users collection: %q", raw)
			continue
		}
		if userID > 0 && !seen[userID] {
			seen[userID] = true
			recipients = append(recipients, userID)
		}
	}
	return recipients
}

func (a *App) updateBroadcastTask(task *BroadcastTaskDoc) error {
	task.UpdatedAt = time.Now().UTC()
	persistCtx, cancel := context.WithTimeout(a.RootCtx, 10*time.Second)
	defer cancel()
	// Only the worker that owns this exact checkpoint may advance it.
	filter := bson.M{"_id": task.ID, "status": bson.M{"$ne": "cancelled"}, "revision": task.Revision}
	if task.Revision == 0 {
		filter["revision"] = bson.M{"$in": bson.A{nil, 0}}
	}
	result, err := a.Store.BroadcastTasks.UpdateOne(persistCtx, filter, bson.M{
		"$inc": bson.M{"revision": 1},
		"$set": bson.M{
			"status":             task.Status,
			"operation":          task.Operation,
			"next_index":         task.NextIndex,
			"delivered":          task.Delivered,
			"failed":             task.Failed,
			"pinned":             task.Pinned,
			"pin_failed":         task.PinFailed,
			"current_user_id":    task.CurrentUserID,
			"current_message_id": task.CurrentMessageID,
			"retry_at":           task.RetryAt,
			"last_error":         task.LastError,
			"updated_at":         task.UpdatedAt,
		},
	})
	if err != nil {
		return err
	}
	if result.MatchedCount == 0 {
		return fmt.Errorf("broadcast task %s is cancelled, missing or superseded", task.ID)
	}
	task.Revision++
	return nil
}

func (a *App) startBroadcastTask(ctx context.Context, sourceMsg *Message, chatID, ownerID int64, pin bool) error {
	if sourceMsg == nil || sourceMsg.Chat == nil || sourceMsg.MessageID <= 0 {
		return fmt.Errorf("broadcast source message is missing")
	}
	if !a.isOwner(ownerID) {
		return fmt.Errorf("broadcast owner is not authorized")
	}
	recipients, err := a.loadBroadcastRecipients(ctx)
	if err != nil {
		return err
	}
	if len(recipients) == 0 {
		return fmt.Errorf("no users are saved in the users collection yet")
	}

	now := time.Now().UTC()
	task := BroadcastTaskDoc{
		ID:              fmt.Sprintf("broadcast-task:%d:%d", ownerID, now.UnixNano()),
		OwnerID:         ownerID,
		ChatID:          chatID,
		SourceChatID:    sourceMsg.Chat.ID,
		SourceMessageID: sourceMsg.MessageID,
		ReplyMarkup:     sourceMsg.ReplyMarkup,
		RecipientIDs:    recipients,
		Pin:             pin,
		Status:          "running",
		CreatedAt:       now,
		UpdatedAt:       now,
	}

	a.broadcastMu.Lock()
	if _, active := a.broadcastCancels[ownerID]; active {
		a.broadcastMu.Unlock()
		return fmt.Errorf("another broadcast task is already active for this owner")
	}
	// Reconcile any persisted active checkpoint left by an earlier process before
	// creating a new task. The owner lock prevents two concurrent starts racing.
	_, err = a.Store.BroadcastTasks.UpdateMany(ctx, bson.M{
		"owner_id": ownerID,
		"status":   bson.M{"$in": bson.A{"running", "flood_wait", "copy_in_flight", "pin_in_flight"}},
	}, bson.M{"$set": bson.M{
		"status":     "cancelled",
		"retry_at":   nil,
		"last_error": "superseded by a new owner broadcast command",
		"updated_at": now,
	}})
	if err != nil {
		a.broadcastMu.Unlock()
		return fmt.Errorf("could not reconcile the previous broadcast task: %w", err)
	}
	if _, err := a.Store.BroadcastTasks.ReplaceOne(
		ctx,
		bson.M{"_id": task.ID},
		task,
		options.Replace().SetUpsert(true),
	); err != nil {
		a.broadcastMu.Unlock()
		return fmt.Errorf("could not save broadcast checkpoint: %w", err)
	}

	taskCtx, cancel := context.WithCancel(a.RootCtx)
	if a.broadcastCancels == nil {
		a.broadcastCancels = make(map[int64]context.CancelFunc)
	}
	if a.broadcastContexts == nil {
		a.broadcastContexts = make(map[int64]context.Context)
	}
	a.broadcastCancels[ownerID] = cancel
	a.broadcastContexts[ownerID] = taskCtx
	a.broadcastMu.Unlock()

	go a.runBroadcast(taskCtx, task)
	return nil
}

func broadcastRequestDefinitelyRejected(err error) bool {
	var apiErr *TelegramAPIError
	return errors.As(err, &apiErr) && (apiErr.ErrorCode == 400 || apiErr.ErrorCode == 403)
}

func (a *App) markBroadcastNeedsReview(task *BroadcastTaskDoc, err error) {
	task.Status = "needs_review"
	task.LastError = err.Error()
	task.RetryAt = nil
	if saveErr := a.updateBroadcastTask(task); saveErr != nil {
		log.Printf("Could not save uncertain broadcast state for owner %d: %v", task.OwnerID, saveErr)
		return
	}
	notifyCtx, cancel := context.WithCancel(a.RootCtx)
	defer cancel()
	if sent, err := a.Bot.SendMessage(notifyCtx, SendMessageParams{
		ChatID: task.ChatID,
		Text: "<i>Broadcast paused because Telegram did not confirm the last operation. " +
			"No automatic retry was made to avoid duplicate delivery. Review the last recipient before starting a new broadcast.</i>",
	}); err == nil && sent != nil {
		a.trackOwnerPrompt(notifyCtx, task.OwnerID, task.ChatID, sent.MessageID)
	}
}

func (a *App) runBroadcastCopy(ctx context.Context, task *BroadcastTaskDoc) bool {
	if task == nil || ctx.Err() != nil {
		return false
	}
	if task.NextIndex < 0 || task.NextIndex >= len(task.RecipientIDs) {
		a.markBroadcastNeedsReview(task, fmt.Errorf("broadcast copy checkpoint has an invalid recipient index"))
		return false
	}
	userID := task.RecipientIDs[task.NextIndex]
	if task.CurrentUserID != 0 && task.CurrentUserID != userID {
		a.markBroadcastNeedsReview(task, fmt.Errorf("broadcast copy checkpoint recipient does not match the next index"))
		return false
	}

	task.Status = "copy_in_flight"
	task.Operation = "copy"
	task.CurrentUserID = userID
	task.CurrentMessageID = 0
	task.RetryAt = nil
	if err := a.updateBroadcastTask(task); err != nil {
		log.Printf("Could not checkpoint broadcast before delivery to %d: %v", userID, err)
		return false
	}

	copied, err := a.Bot.CopyMessage(
		ctx,
		userID,
		task.SourceChatID,
		task.SourceMessageID,
		task.ReplyMarkup,
		!a.isOwner(userID),
	)
	if err != nil {
		if ctx.Err() != nil {
			return false
		}
		if !broadcastRequestDefinitelyRejected(err) {
			a.markBroadcastNeedsReview(task, err)
			return false
		}
		task.Failed++
		task.NextIndex++
		task.Status = "running"
		task.Operation = ""
		task.CurrentUserID = 0
		task.CurrentMessageID = 0
		if err := a.updateBroadcastTask(task); err != nil {
			log.Printf("Could not checkpoint failed recipient %d: %v", userID, err)
			return false
		}
		return true
	}

	if copied == nil || copied.MessageID <= 0 {
		a.markBroadcastNeedsReview(task, fmt.Errorf("Telegram confirmed a copy without returning a message ID for recipient %d", userID))
		return false
	}
	task.Delivered++
	task.CurrentMessageID = copied.MessageID
	if task.Pin {
		return a.runBroadcastPin(ctx, task)
	}

	task.NextIndex++
	task.Status = "running"
	task.Operation = ""
	task.CurrentUserID = 0
	task.CurrentMessageID = 0
	if err := a.updateBroadcastTask(task); err != nil {
		log.Printf("Could not checkpoint successful recipient %d: %v", userID, err)
		return false
	}
	return true
}

func (a *App) runBroadcast(ctx context.Context, task BroadcastTaskDoc) {
	defer func() {
		a.broadcastMu.Lock()
		if a.broadcastContexts[task.OwnerID] != ctx {
			a.broadcastMu.Unlock()
			return
		}
		// A queued /cancel may interrupt a FloodWait before the command
		// reaches its UI handler. Persist it now and keep the cancellation
		// handle until the owner receives the correct acknowledgement.
		interrupted := ctx.Err() != nil && a.RootCtx.Err() == nil
		if !interrupted {
			if cancel := a.broadcastCancels[task.OwnerID]; cancel != nil {
				cancel()
			}
			delete(a.broadcastContexts, task.OwnerID)
			delete(a.broadcastCancels, task.OwnerID)
		}
		a.broadcastMu.Unlock()
		if interrupted && (task.Status == "running" || task.Status == "flood_wait" || task.Status == "copy_in_flight" || task.Status == "pin_in_flight") {
			task.Status = "cancelled"
			task.LastError = "cancelled by owner"
			task.RetryAt = nil
			if err := a.updateBroadcastTask(&task); err != nil {
				log.Printf("Broadcast cancellation checkpoint for %s: %v", task.ID, err)
			}
		}
	}()

	if ctx.Err() != nil || !a.isOwner(task.OwnerID) || (task.Status != "running" && task.Status != "flood_wait") {
		return
	}

	floodCtx := withFloodWaitHandler(ctx, func(_ string, retryAfter int, receivedAt time.Time) error {
		retryAt := retryDeadline(receivedAt, retryAfter)
		task.Status = "flood_wait"
		task.RetryAt = &retryAt
		if err := a.updateBroadcastTask(&task); err != nil {
			log.Printf("Could not persist broadcast FloodWait checkpoint for owner %d: %v", task.OwnerID, err)
			return err
		}
		return nil
	})

	// A crash after a retry starts must never leave a replayable flood_wait.
	floodCtx = context.WithValue(floodCtx, beforeRetryKey{}, func() error {
		task.Status = task.Operation + "_in_flight"
		task.RetryAt = nil
		return a.updateBroadcastTask(&task)
	})

	if task.NextIndex < 0 || task.NextIndex > len(task.RecipientIDs) ||
		(task.Status == "flood_wait" && (task.NextIndex == len(task.RecipientIDs) || task.CurrentUserID != task.RecipientIDs[task.NextIndex])) {
		a.markBroadcastNeedsReview(&task, fmt.Errorf("invalid recipient checkpoint"))
		return
	}
	if task.Status == "flood_wait" {
		if task.RetryAt == nil {
			a.markBroadcastNeedsReview(&task, fmt.Errorf("saved FloodWait checkpoint has no retry time"))
			return
		}
		delay := time.Until(task.RetryAt.UTC())
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		task.Status = "running"
		task.RetryAt = nil
		switch task.Operation {
		case "pin":
			if !task.Pin || task.CurrentUserID <= 0 || task.CurrentMessageID <= 0 {
				a.markBroadcastNeedsReview(&task, fmt.Errorf("saved pin FloodWait checkpoint is incomplete"))
				return
			}
			if !a.runBroadcastPin(floodCtx, &task) {
				return
			}
		case "copy":
			if task.CurrentUserID <= 0 || task.NextIndex >= len(task.RecipientIDs) ||
				task.RecipientIDs[task.NextIndex] != task.CurrentUserID {
				a.markBroadcastNeedsReview(&task, fmt.Errorf("saved copy FloodWait checkpoint does not match the next recipient"))
				return
			}
			if !a.runBroadcastCopy(floodCtx, &task) {
				return
			}
		default:
			a.markBroadcastNeedsReview(&task, fmt.Errorf("saved FloodWait checkpoint has an unknown operation %q", task.Operation))
			return
		}
	} else if task.Operation != "" {
		a.markBroadcastNeedsReview(&task, fmt.Errorf("unexpected pending operation %q", task.Operation))
		return
	}

	for task.NextIndex < len(task.RecipientIDs) {
		if ctx.Err() != nil {
			return
		}
		if !a.runBroadcastCopy(floodCtx, &task) {
			return
		}
	}

	if ctx.Err() != nil {
		return
	}
	task.Status = "completed"
	task.Operation = ""
	task.CurrentUserID = 0
	task.CurrentMessageID = 0
	task.RetryAt = nil
	if err := a.updateBroadcastTask(&task); err != nil {
		log.Printf("Could not persist completed broadcast for owner %d: %v", task.OwnerID, err)
		return
	}
	result := fmt.Sprintf(
		"<i>✨ Broadcast completed.\n\nUsers: %d\nDelivered: %d\nFailed: %d",
		len(task.RecipientIDs), task.Delivered, task.Failed,
	)
	if task.Pin {
		result += fmt.Sprintf("\nPinned: %d\nPin failed: %d", task.Pinned, task.PinFailed)
	}
	result += "</i>"
	notifyCtx, cancel := context.WithCancel(a.RootCtx)
	defer cancel()
	if sent, err := a.Bot.SendMessage(notifyCtx, SendMessageParams{ChatID: task.ChatID, Text: result}); err == nil && sent != nil {
		a.trackOwnerPrompt(notifyCtx, task.OwnerID, task.ChatID, sent.MessageID)
	}
}

func (a *App) runBroadcastPin(ctx context.Context, task *BroadcastTaskDoc) bool {
	task.Status = "pin_in_flight"
	task.Operation = "pin"
	if err := a.updateBroadcastTask(task); err != nil {
		log.Printf("Could not checkpoint pin for user %d: %v", task.CurrentUserID, err)
		return false
	}
	err := a.Bot.PinChatMessage(ctx, task.CurrentUserID, task.CurrentMessageID, true)
	if err != nil {
		if ctx.Err() != nil {
			return false
		}
		if !broadcastRequestDefinitelyRejected(err) {
			a.markBroadcastNeedsReview(task, err)
			return false
		}
		task.PinFailed++
	} else {
		task.Pinned++
	}
	task.NextIndex++
	task.Status = "running"
	task.Operation = ""
	task.CurrentUserID = 0
	task.CurrentMessageID = 0
	task.RetryAt = nil
	if err := a.updateBroadcastTask(task); err != nil {
		log.Printf("Could not checkpoint pin completion: %v", err)
		return false
	}
	return true
}

func (a *App) restorePendingBroadcasts(ctx context.Context) error {
	cursor, err := a.Store.BroadcastTasks.Find(ctx, bson.M{
		"status": bson.M{"$in": bson.A{"running", "flood_wait", "copy_in_flight", "pin_in_flight"}},
	})
	if err != nil {
		return err
	}
	defer cursor.Close(ctx)
	restoredOwners := make(map[int64]struct{})

	for cursor.Next(ctx) {
		var task BroadcastTaskDoc
		if err := cursor.Decode(&task); err != nil {
			log.Printf("Could not decode broadcast checkpoint: %v", err)
			continue
		}
		if !a.isOwner(task.OwnerID) {
			task.Status = "cancelled"
			task.LastError = "broadcast owner no longer authorized"
			if err := a.updateBroadcastTask(&task); err != nil {
				log.Printf("Could not retire broadcast %s: %v", task.ID, err)
			}
			continue
		}
		switch task.Status {
		case "copy_in_flight", "pin_in_flight":
			a.markBroadcastNeedsReview(&task, fmt.Errorf(
				"process restarted while %s was in flight for recipient %d; delivery status is uncertain",
				task.Operation, task.CurrentUserID,
			))
			continue
		case "flood_wait":
			if task.RetryAt == nil || (task.Operation != "copy" && task.Operation != "pin") {
				a.markBroadcastNeedsReview(&task, fmt.Errorf("saved FloodWait checkpoint is incomplete"))
				continue
			}
		case "running":
			if task.Operation != "" {
				a.markBroadcastNeedsReview(&task, fmt.Errorf("saved running checkpoint contains a pending operation"))
				continue
			}
		}
		if _, alreadyRestored := restoredOwners[task.OwnerID]; alreadyRestored {
			a.markBroadcastNeedsReview(&task, fmt.Errorf("multiple active broadcast checkpoints exist for this owner"))
			continue
		}
		restoredOwners[task.OwnerID] = struct{}{}
		taskCtx, cancel := context.WithCancel(a.RootCtx)
		a.broadcastMu.Lock()
		a.broadcastCancels[task.OwnerID] = cancel
		a.broadcastContexts[task.OwnerID] = taskCtx
		a.broadcastMu.Unlock()
		go a.runBroadcast(taskCtx, task)
	}
	return cursor.Err()
}

func (a *App) acceptsBroadcastInput(ownerID, promptID int64) bool {
	a.broadcastMu.Lock()
	defer a.broadcastMu.Unlock()
	ctx := a.broadcastContexts[ownerID]
	return promptID > 0 && a.broadcastInputs[ownerID] == promptID && ctx != nil && ctx.Err() == nil
}

func (a *App) interruptBroadcast(ownerID int64) bool {
	a.broadcastMu.Lock()
	defer a.broadcastMu.Unlock()
	stop := a.broadcastCancels[ownerID]
	if stop != nil {
		stop()
	}
	return stop != nil
}

func (a *App) cancelBroadcast(ctx context.Context, ownerID, chatID int64) bool {
	if _, stopped := a.stopBroadcast(ctx, ownerID); !stopped {
		return false
	}
	a.clearBroadcastPrompt(ctx, ownerID, chatID)
	return true
}

func (a *App) stopBroadcast(ctx context.Context, ownerID int64) (bool, bool) {
	a.broadcastMu.Lock()
	if cancel, ok := a.broadcastCancels[ownerID]; ok {
		cancel()
		delete(a.broadcastCancels, ownerID)
		delete(a.broadcastContexts, ownerID)
		delete(a.broadcastInputs, ownerID)
	}

	filter := bson.M{
		"owner_id": ownerID,
		"status":   bson.M{"$in": bson.A{"running", "flood_wait", "copy_in_flight", "pin_in_flight"}},
	}
	update := bson.M{"$set": bson.M{
		"status":     "cancelled",
		"retry_at":   nil,
		"last_error": "cancelled by owner",
		"updated_at": time.Now().UTC(),
	}}
	result, taskErr := a.Store.BroadcastTasks.UpdateMany(ctx, filter, update)
	if taskErr != nil {
		retryCtx, retryCancel := context.WithTimeout(a.RootCtx, 10*time.Second)
		result, taskErr = a.Store.BroadcastTasks.UpdateMany(retryCtx, filter, update)
		retryCancel()
	}
	a.broadcastMu.Unlock()
	if taskErr != nil {
		log.Printf("Could not persist broadcast cancellation for owner %d: %v", ownerID, taskErr)
		return false, false
	}

	return result.MatchedCount > 0, true
}

func (a *App) clearBroadcastPrompt(ctx context.Context, ownerID, chatID int64) {
	key := fmt.Sprintf("broadcast:%d", ownerID)
	var state UIStateDoc
	if err := a.Store.UIState.FindOneAndDelete(ctx, bson.M{"_id": key}).Decode(&state); err == nil && state.PromptMessageID != 0 {
		targetChat := state.ChatID
		if targetChat == 0 {
			targetChat = chatID
		}
		if targetChat != 0 {
			_ = a.Bot.DeleteMessage(ctx, targetChat, state.PromptMessageID)
		}
	}
}

func (a *App) broadcastTimeout(tCtx context.Context, ownerID, chatID int64) {
	timer := time.NewTimer(30 * time.Second)
	select {
	case <-tCtx.Done():
		timer.Stop()
		return
	case <-timer.C:
	}
	defer a.lockOwner(ownerID)()
	if tCtx.Err() != nil {
		return
	}
	ctx, cancel := context.WithCancel(a.RootCtx)
	defer cancel()
	key := fmt.Sprintf("broadcast:%d", ownerID)
	if a.Store.FindUIState(ctx, key) != nil {
		cancelled := a.cancelBroadcast(ctx, ownerID, chatID)
		body := "<i>Broadcast process stopped because no message was received within 30 seconds.</i>"
		if !cancelled {
			body = "<i>The broadcast stopped in this session, but the cancellation checkpoint could not be confirmed. Please review it after storage is available.</i>"
		}
		if sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: chatID,
			Text:   body,
		}); err == nil && sent != nil {
			a.trackOwnerPrompt(ctx, ownerID, chatID, sent.MessageID)
		}
	}
}

func (a *App) beginBroadcast(ctx context.Context, msg *Message, pin bool) {
	if msg == nil || msg.From == nil || msg.Chat == nil || !a.isOwner(msg.From.ID) {
		return
	}
	ownerID, chatID := msg.From.ID, msg.Chat.ID
	cleanup := a.snapshotOwnerUI(ctx, chatID, ownerID)

	if msg.ReplyToMessage != nil {
		response, err := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: chatID,
			Text:   "<i>Preparing the broadcast task...</i>",
		})
		if err != nil || response == nil {
			return
		}

		finishResponse := func(body string) {
			if editErr := a.Bot.EditMessageText(ctx, EditMessageTextParams{
				ChatID:             chatID,
				MessageID:          response.MessageID,
				Text:               body,
				LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
			}); editErr != nil && !isMessageNotModified(editErr) {
				log.Printf("Could not update broadcast command response: %v", editErr)
				fallback, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{ChatID: chatID, Text: body})
				if sendErr == nil && fallback != nil {
					_ = a.Bot.DeleteMessage(ctx, chatID, response.MessageID)
					a.trackOwnerPrompt(ctx, ownerID, chatID, fallback.MessageID)
					a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{ChatID: chatID, MessageID: fallback.MessageID})
					return
				}
			}
			a.trackOwnerPrompt(ctx, ownerID, chatID, response.MessageID)
			a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{ChatID: chatID, MessageID: response.MessageID})
		}

		if !a.cancelBroadcast(ctx, ownerID, chatID) {
			finishResponse("<i>Could not confirm cancellation of the previous broadcast. No new broadcast was started. Please retry when storage is available.</i>")
			return
		}
		source := *msg.ReplyToMessage
		if err := a.startBroadcastTask(ctx, &source, chatID, ownerID, pin); err != nil {
			finishResponse("<i>Could not start the broadcast task. Please try again.</i>")
			return
		}
		finishResponse("<i>✨ Broadcast started successfully.</i>")
		return
	}

	prompt, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID: chatID,
		Text:   "<i>Send or forward the message you want to broadcast. You have 30 seconds.</i>",
	})
	if err != nil || prompt == nil {
		return
	}
	if !a.cancelBroadcast(ctx, ownerID, chatID) {
		_ = a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:             chatID,
			MessageID:          prompt.MessageID,
			Text:               "<i>Could not confirm cancellation of the previous broadcast. No new broadcast was started. Please retry when storage is available.</i>",
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
		})
		a.trackOwnerPrompt(ctx, ownerID, chatID, prompt.MessageID)
		a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{ChatID: chatID, MessageID: prompt.MessageID})
		return
	}

	a.Store.UpsertUIState(ctx, fmt.Sprintf("broadcast:%d", ownerID), bson.M{
		"chat_id": chatID, "prompt_message_id": prompt.MessageID, "pin": pin,
	})
	taskCtx, cancel := context.WithCancel(a.RootCtx)
	a.broadcastMu.Lock()
	a.broadcastCancels[ownerID] = cancel
	a.broadcastContexts[ownerID] = taskCtx
	a.broadcastInputs[ownerID] = prompt.MessageID
	a.broadcastMu.Unlock()
	go a.broadcastTimeout(taskCtx, ownerID, chatID)
	a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{ChatID: chatID, MessageID: prompt.MessageID})
}

func (a *App) handleCancelCommand(ctx context.Context, msg *Message) {
	if msg == nil || msg.From == nil || msg.Chat == nil || !a.isOwner(msg.From.ID) {
		return
	}
	ownerID, chatID := msg.From.ID, msg.Chat.ID
	cleanup := a.snapshotOwnerUI(ctx, chatID, ownerID)

	hadTask := a.interruptBroadcast(ownerID)
	matched, stopped := a.stopBroadcast(ctx, ownerID)
	pending := a.Store.FindUIState(ctx, fmt.Sprintf("broadcast:%d", ownerID)) != nil
	text := "<i>No active broadcast task is running.</i>"
	if !stopped {
		text = "<i>Could not confirm cancellation in storage. Please retry when storage is available.</i>"
	} else if hadTask || matched || pending {
		text = "<i>✨ Broadcast task cancelled. It will not resume automatically.</i>"
	}
	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{ChatID: chatID, Text: text})
	if err != nil || sent == nil {
		return
	}
	if pending {
		a.clearBroadcastPrompt(ctx, ownerID, chatID)
	}
	a.trackOwnerPrompt(ctx, ownerID, chatID, sent.MessageID)
	a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{
		ChatID: chatID, MessageID: sent.MessageID,
	})
}
