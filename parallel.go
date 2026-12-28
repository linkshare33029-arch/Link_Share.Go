package main

import (
	"context"
	"errors"
	"fmt"
	"html"
	"log"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/options"
)

var errInviteExpired = errors.New("invite expired during Telegram wait")
var errRenewDeadline = errors.New("renew invite deadline after FloodWait")

// Take one read lock for both hot lookups. Never hold it across network I/O.
func (s *Store) linkSnapshot(code string) (ChatDoc, bool, *linkPost) {
	s.cacheMu.RLock()
	defer s.cacheMu.RUnlock()
	doc, ok := s.chatsByCode[code]
	if s.postConfig == nil {
		return doc, ok, nil
	}
	return doc, ok, s.postConfig.prepared
}

// GetPostConfig coalesces cold reads. The buffered result lets this job exit
// even if the destination is invalid or Telegram rejects invite creation.
func (s *Store) loadLinkPost(ctx context.Context) <-chan *linkPost {
	ready := make(chan *linkPost, 1)
	go func() {
		cfg, err := s.GetPostConfig(ctx)
		if err != nil {
			log.Printf("Could not load Links Post configuration: %v", err)
			cfg = defaultPostConfig()
		}
		if cfg.prepared == nil {
			cfg.prepared = prepareLinkPost(cfg)
		}
		ready <- cfg.prepared
	}()
	return ready
}

// The expiry deadline belongs to the invite, independent of post delivery.
// A lost insert response must never overwrite an existing recovery checkpoint.
func (a *App) checkpointInvite(rec IssuedLink) <-chan error {
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(a.RootCtx, 10*time.Second)
		_, err := a.Store.Issued.InsertOne(ctx, rec)
		cancel()
		if err != nil && a.RootCtx.Err() == nil {
			retry, stop := context.WithTimeout(a.RootCtx, 10*time.Second)
			_, err = a.Store.Issued.UpdateOne(retry, bson.M{"_id": rec.ID},
				bson.M{"$setOnInsert": rec}, options.Update().SetUpsert(true))
			stop()
		}
		if err == nil {
			a.scheduleExpiry(rec)
		}
		done <- err
	}()
	return done
}

func (a *App) revokeUntracked(ctx context.Context, rec IssuedLink) {
	err := a.Bot.RevokeChatInviteLink(ctx, rec.ChatID, rec.InviteLink)
	if err == nil || inviteAlreadyInactive(err) {
		return
	}
	log.Printf("Could not persist or revoke invite for chat %d: %v", rec.ChatID, err)
	details := fmt.Sprintf(
		"<i>⚠️ An invite could not be safely tracked or revoked.\n\nChat: %s\nInvite: <code>%s</code>\nError: <code>%s</code></i>",
		html.EscapeString(rec.ChatTitle), html.EscapeString(rec.InviteLink), html.EscapeString(err.Error()))
	for ownerID := range a.OwnerIDs {
		if _, notifyErr := a.Bot.SendMessage(a.RootCtx, SendMessageParams{ChatID: ownerID, Text: details}); notifyErr != nil {
			log.Printf("Could not notify owner %d about untracked invite: %v", ownerID, notifyErr)
		}
	}
}

// Chain public UI writes in delivery order per chat. Different chats can
// finish concurrently. At saturation the caller provides backpressure.
func (a *App) afterPublicDelivery(ctx context.Context, chatID int64, work func(context.Context)) {
	done := make(chan struct{})
	previous, busy := a.cleanupTails.Swap(chatID, done)
	run := func() {
		defer close(done)
		defer a.cleanupTails.CompareAndDelete(chatID, done)
		if busy {
			select {
			case <-previous.(chan struct{}):
			case <-ctx.Done():
				return
			}
		}
		if ctx.Err() == nil {
			work(ctx)
		}
	}
	select {
	case a.cleanupSlots <- struct{}{}:
		a.cleanupDone.Add(1)
		go func() {
			defer a.cleanupDone.Done()
			defer func() { <-a.cleanupSlots }()
			run()
		}()
	default:
		run()
	}
}

// Request-local state retains the prepared post across confirmed FloodWait
// retries. A split photo/animation already sent must never be sent again.
type linkDelivery struct {
	post    *linkPost
	loading <-chan *linkPost
	started time.Time
	prior   []*Message
}

func (d *linkDelivery) readyPost() *linkPost {
	if d.post == nil {
		if d.loading != nil {
			d.post = <-d.loading
		} else {
			d.post = prepareLinkPost(defaultPostConfig())
		}
	}
	if len(d.prior) > 0 && d.post.fileID != "" {
		text := *d.post
		text.fileID = ""
		d.post = &text
	}
	return d.post
}
