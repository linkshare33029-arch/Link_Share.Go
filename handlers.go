package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"html"
	"log"
	"math/big"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type App struct {
	Bot      *Bot
	Store    *Store
	OwnerIDs map[int64]bool
	RootCtx  context.Context

	expiryMu      sync.Mutex
	expiryCancels map[string]context.CancelFunc

	broadcastMu       sync.Mutex
	broadcastCancels  map[int64]context.CancelFunc
	broadcastContexts map[int64]context.Context
}

func NewApp(rootCtx context.Context, bot *Bot, store *Store, ownerIDs map[int64]bool) *App {
	return &App{
		Bot:               bot,
		Store:             store,
		OwnerIDs:          ownerIDs,
		RootCtx:           rootCtx,
		expiryCancels:     make(map[string]context.CancelFunc),
		broadcastCancels:  make(map[int64]context.CancelFunc),
		broadcastContexts: make(map[int64]context.Context),
	}
}

func (a *App) isOwner(userID int64) bool {
	return a.OwnerIDs[userID]
}

func randomRequestID() int64 {
	n, err := rand.Int(rand.Reader, big.NewInt(2_000_000_000))
	if err != nil {
		return time.Now().UnixNano()%2_000_000_000 + 1
	}
	return n.Int64() + 1
}

func randomDeepCode(length int) string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	out := make([]byte, length)
	max := big.NewInt(int64(len(alphabet)))
	for i := 0; i < length; i++ {
		n, err := rand.Int(rand.Reader, max)
		if err != nil {
			out[i] = alphabet[int(time.Now().UnixNano()+int64(i))%len(alphabet)]
		} else {
			out[i] = alphabet[n.Int64()]
		}
	}
	return string(out)
}

func parseCommand(text string) (cmd string, arg string, ok bool) {
	trimmed := strings.TrimLeftFunc(text, unicode.IsSpace)
	if !strings.HasPrefix(trimmed, "/") {
		return "", "", false
	}
	splitIdx := strings.IndexFunc(trimmed, unicode.IsSpace)
	head := trimmed
	if splitIdx >= 0 {
		head = trimmed[:splitIdx]
		arg = strings.TrimSpace(trimmed[splitIdx:])
	}
	if idx := strings.IndexByte(head, '@'); idx >= 0 {
		head = head[:idx]
	}
	return strings.ToLower(head), arg, true
}

func (a *App) handleUpdate(u Update) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("Recovered panic while handling update %d: %v", u.UpdateID, r)
		}
	}()

	ctx, cancel := context.WithCancel(a.RootCtx)
	defer cancel()

	// Track private chat users with 0ms hot-path latency.
	if u.Message != nil && u.Message.From != nil && u.Message.Chat != nil && u.Message.Chat.Type == "private" {
		a.Store.TrackUserAsync(u.Message.From.ID)
	} else if u.CallbackQuery != nil && u.CallbackQuery.From != nil && u.CallbackQuery.Message != nil && u.CallbackQuery.Message.Chat != nil && u.CallbackQuery.Message.Chat.Type == "private" {
		a.Store.TrackUserAsync(u.CallbackQuery.From.ID)
	}

	// Passively sync Public<->Private status & title from incoming group/channel updates (0 API calls, 0 bandwidth).
	if u.Message != nil && u.Message.Chat != nil && u.Message.Chat.ID < 0 {
		a.syncChatFromUpdate(u.Message.Chat)
	} else if u.ChannelPost != nil && u.ChannelPost.Chat != nil && u.ChannelPost.Chat.ID < 0 {
		a.syncChatFromUpdate(u.ChannelPost.Chat)
	} else if u.ChatMember != nil && u.ChatMember.Chat != nil && u.ChatMember.Chat.ID < 0 {
		a.syncChatFromUpdate(u.ChatMember.Chat)
	}

	switch {
	case u.CallbackQuery != nil:
		a.handleCallbackQuery(ctx, u.CallbackQuery)
	case u.Message != nil:
		a.handleMessage(ctx, u.Message)
	case u.ChannelPost != nil:
		if u.ChannelPost.NewChatTitle != "" {
			a.updateChatTitleFromService(ctx, u.ChannelPost)
		}
	case u.ChatMember != nil:
		a.handleChatMember(ctx, u.ChatMember)
	}
}

func (a *App) handleMessage(ctx context.Context, msg *Message) {
	if msg.NewChatTitle != "" {
		a.updateChatTitleFromService(ctx, msg)
		return
	}
	if msg.ChatShared != nil {
		a.handleChatShared(ctx, msg)
		return
	}
	if msg.Text == "❮❮ ʙᴀᴄᴋ" {
		a.handlePickerBack(ctx, msg)
		return
	}
	if cmd, arg, ok := parseCommand(msg.Text); ok {
		switch cmd {
		case "/start":
			a.handleStart(ctx, msg, arg)
		case "/broadcast":
			a.beginBroadcast(ctx, msg, false)
		case "/pbroadcast":
			a.beginBroadcast(ctx, msg, true)
		case "/setttings":
			a.handleAllSettingsCommand(ctx, msg)
		case "/commands":
			a.handleCommandsCommand(ctx, msg)
		case "/cancel":
			a.handleCancelCommand(ctx, msg)
		case "/set":
			a.handleSetCommand(ctx, msg)
		case "/setstart":
			a.handleSetStartCommand(ctx, msg)
		default:
			a.handleUnknownOwnerCommand(ctx, msg)
		}
		return
	}
	if a.handlePickerText(ctx, msg) {
		return
	}
	a.handleOwnerInput(ctx, msg)
}

// --- Start & Ultra-Fast Link Delivery ---

func (a *App) handleStart(ctx context.Context, msg *Message, code string) {
	if msg.From == nil || msg.Chat == nil {
		return
	}
	owner := a.isOwner(msg.From.ID)
	var cleanup *ownerUICleanup
	if owner {
		cleanup = a.snapshotOwnerUI(ctx, msg.Chat.ID, msg.From.ID)
	}

	if code != "" {
		doc, ok := a.Store.GetChatByCodeCached(code)
		if !ok {
			// Fallback to DB in case an external process added a chat.
			var dbDoc ChatDoc
			if err := a.Store.Chats.FindOne(ctx, bson.M{"code": code, "active": true}).Decode(&dbDoc); err == nil {
				doc = dbDoc
				ok = true
				go func() {
					c, cancel := context.WithTimeout(a.RootCtx, 10*time.Second)
					defer cancel()
					_ = a.Store.ReloadChatsCache(c)
				}()
			}
		}
		if !ok {
			_, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
				ChatID: msg.Chat.ID,
				Text:   "<i>This link is invalid or no longer available.</i>",
			})
			if sendErr == nil && owner {
				a.cancelBroadcast(ctx, msg.From.ID, msg.Chat.ID)
				a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{})
			}
			return
		}
		if a.sendFreshLink(ctx, msg, doc) && owner {
			a.cancelBroadcast(ctx, msg.From.ID, msg.Chat.ID)
			a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{})
		}
		return
	}

	if a.sendStartPage(ctx, msg) && owner {
		a.cancelBroadcast(ctx, msg.From.ID, msg.Chat.ID)
		a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{})
	}
}

func (a *App) sendStartPage(ctx context.Context, msg *Message) bool {
	protectContent := msg.From != nil && !a.isOwner(msg.From.ID)
	cfg, err := a.Store.GetStartConfig(ctx)
	if err != nil {
		log.Printf("Failed to load start config: %v", err)
	}
	if !cfg.IsEnabled() {
		_, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:         msg.Chat.ID,
			Text:           "<i>This page is currently unavailable.</i>",
			ProtectContent: protectContent,
		})
		return sendErr == nil
	}
	body := renderStartText(cfg, a.Bot.Me, msg.From)
	markup := startConfigKeyboard(cfg)
	mediaID := ""
	mediaType := ""
	if cfg.MediaFileID != nil {
		mediaID = *cfg.MediaFileID
	}
	if cfg.MediaType != nil {
		mediaType = *cfg.MediaType
	}

	var sendErr error
	if mediaID != "" && mediaType == "photo" {
		if telegramHTMLLength(body) <= 1024 {
			_, sendErr = a.Bot.SendPhoto(ctx, SendMediaParams{
				ChatID:         msg.Chat.ID,
				Photo:          mediaID,
				Caption:        body,
				ReplyMarkup:    markup,
				ProtectContent: protectContent,
			})
		} else {
			_, sendErr = a.Bot.SendPhoto(ctx, SendMediaParams{
				ChatID:         msg.Chat.ID,
				Photo:          mediaID,
				ReplyMarkup:    markup,
				ProtectContent: protectContent,
			})
			if sendErr == nil {
				_, sendErr = a.Bot.SendMessage(ctx, SendMessageParams{
					ChatID:             msg.Chat.ID,
					Text:               body,
					LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
					ProtectContent:     protectContent,
				})
			}
		}
	} else if mediaID != "" && mediaType == "animation" {
		if telegramHTMLLength(body) <= 1024 {
			_, sendErr = a.Bot.SendAnimation(ctx, SendMediaParams{
				ChatID:         msg.Chat.ID,
				Animation:      mediaID,
				Caption:        body,
				ReplyMarkup:    markup,
				ProtectContent: protectContent,
			})
		} else {
			_, sendErr = a.Bot.SendAnimation(ctx, SendMediaParams{
				ChatID:         msg.Chat.ID,
				Animation:      mediaID,
				ReplyMarkup:    markup,
				ProtectContent: protectContent,
			})
			if sendErr == nil {
				_, sendErr = a.Bot.SendMessage(ctx, SendMessageParams{
					ChatID:             msg.Chat.ID,
					Text:               body,
					LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
					ProtectContent:     protectContent,
				})
			}
		}
	} else {
		_, sendErr = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:             msg.Chat.ID,
			Text:               body,
			ReplyMarkup:        markup,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
			ProtectContent:     protectContent,
		})
	}

	if sendErr != nil {
		log.Printf("Could not send configured Start page; using text fallback: %v", sendErr)
		fallback, fallbackErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:             msg.Chat.ID,
			Text:               body,
			ReplyMarkup:        markup,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
			ProtectContent:     protectContent,
		})
		_ = fallback
		return fallbackErr == nil
	}
	return true
}

func (a *App) sendFreshLink(ctx context.Context, msg *Message, chatDoc ChatDoc) bool {
	protectContent := msg.From != nil && !a.isOwner(msg.From.ID)
	cfg, err := a.Store.GetPostConfig(ctx)
	if err != nil {
		cfg = defaultPostConfig()
	}

	expiresAt := time.Now().UTC().Add(2 * time.Minute)
	inviteName := fmt.Sprintf("LS-%d", msg.From.ID)
	if len(inviteName) > 32 {
		inviteName = inviteName[:32]
	}

	makeParams := func(isPrivate bool) CreateInviteLinkParams {
		p := CreateInviteLinkParams{
			ChatID:             chatDoc.ChatID,
			ExpireDate:         expiresAt.Unix(),
			CreatesJoinRequest: isPrivate,
			Name:               inviteName,
		}
		if !isPrivate {
			p.MemberLimit = 1
		}
		return p
	}

	// Hot path: create invite directly using cached privacy status (0ms DB, no live getChat!).
	invite, err := a.Bot.CreateChatInviteLink(ctx, makeParams(chatDoc.IsPrivate))
	if err != nil && isBadRequest(err) {
		// Rare fallback: chat privacy might have changed on Telegram; refresh once and retry.
		if liveChat, gErr := a.Bot.GetChat(ctx, chatDoc.ChatID); gErr == nil {
			livePrivate := liveChat.Username == ""
			var unamePtr *string
			if liveChat.Username != "" {
				u := liveChat.Username
				unamePtr = &u
			}
			title := liveChat.Title
			if title == "" {
				title = chatDoc.Title
			}
			chatDoc.IsPrivate = livePrivate
			chatDoc.Username = unamePtr
			chatDoc.Title = title
			a.Store.UpdateCachedChatMeta(chatDoc.Code, title, unamePtr, livePrivate)
			invite, err = a.Bot.CreateChatInviteLink(ctx, makeParams(livePrivate))
		}
	}

	if err != nil {
		log.Printf("Invite creation failed for chat %d: %v", chatDoc.ChatID, err)
		errText := "<i>Something went wrong while creating your link. Please try again later.</i>"
		if isBadRequest(err) || isForbidden(err) {
			errText = "<i>I couldn't create or send the invite. Please check that I'm an administrator with permission to invite users in that chat.</i>"
		}
		_, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:         msg.Chat.ID,
			Text:           errText,
			ProtectContent: protectContent,
		})
		return sendErr == nil
	}

	// Persist invite record in parallel with post delivery (0ms added latency, zero race condition).
	chatTitle := chatDoc.Title
	if chatTitle == "" {
		chatTitle = strconv.FormatInt(chatDoc.ChatID, 10)
	}
	record := IssuedLink{
		ID:         primitive.NewObjectID(),
		InviteLink: invite.InviteLink,
		ChatID:     chatDoc.ChatID,
		Code:       chatDoc.Code,
		ChatTitle:  chatTitle,
		UserID:     msg.From.ID,
		BotID:      a.Bot.Me.ID,
		CreatedAt:  time.Now().UTC(),
		ExpiresAt:  expiresAt,
		Revoked:    false,
	}
	insertDone := make(chan struct{})
	go func(rec IssuedLink) {
		defer close(insertDone)
		dbCtx, dbCancel := context.WithTimeout(a.RootCtx, 10*time.Second)
		defer dbCancel()
		if _, err := a.Store.Issued.InsertOne(dbCtx, rec); err != nil {
			log.Printf("Failed to persist issued invite record: %v", err)
		}
	}(record)

	buttonText := cfg.Button
	if buttonText == "" {
		buttonText = DefaultButton
	}
	buttonText = truncateRunes(buttonText, 64)
	markup := &InlineKeyboardMarkup{
		InlineKeyboard: [][]InlineKeyboardButton{
			{{Text: buttonText, URL: invite.InviteLink}},
		},
	}

	caption := cfg.Caption
	if caption == "" {
		caption = DefaultCaption
	}
	entities := cfg.RawEntities()
	parseMode := "HTML"
	if len(entities) > 0 {
		parseMode = ""
	}
	mediaID := ""
	mediaType := ""
	if cfg.MediaFileID != nil {
		mediaID = *cfg.MediaFileID
	}
	if cfg.MediaType != nil {
		mediaType = *cfg.MediaType
	}

	var sendErr error
	if mediaID != "" && (mediaType == "photo" || mediaType == "animation") && telegramTextLength(caption) > 1024 {
		if mediaType == "photo" {
			_, sendErr = a.Bot.SendPhoto(ctx, SendMediaParams{
				ChatID:         msg.Chat.ID,
				Photo:          mediaID,
				ProtectContent: protectContent,
			})
		} else {
			_, sendErr = a.Bot.SendAnimation(ctx, SendMediaParams{
				ChatID:         msg.Chat.ID,
				Animation:      mediaID,
				ProtectContent: protectContent,
			})
		}
		if sendErr == nil {
			_, sendErr = a.Bot.SendMessage(ctx, SendMessageParams{
				ChatID:             msg.Chat.ID,
				Text:               caption,
				ParseMode:          parseMode,
				Entities:           entities,
				ReplyMarkup:        markup,
				LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
				ProtectContent:     protectContent,
			})
		}
	} else if mediaID != "" && mediaType == "photo" {
		_, sendErr = a.Bot.SendPhoto(ctx, SendMediaParams{
			ChatID:          msg.Chat.ID,
			Photo:           mediaID,
			Caption:         caption,
			ParseMode:       parseMode,
			CaptionEntities: entities,
			ReplyMarkup:     markup,
			ProtectContent:  protectContent,
		})
	} else if mediaID != "" && mediaType == "animation" {
		_, sendErr = a.Bot.SendAnimation(ctx, SendMediaParams{
			ChatID:          msg.Chat.ID,
			Animation:       mediaID,
			Caption:         caption,
			ParseMode:       parseMode,
			CaptionEntities: entities,
			ReplyMarkup:     markup,
			ProtectContent:  protectContent,
		})
	} else {
		_, sendErr = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:             msg.Chat.ID,
			Text:               caption,
			ParseMode:          parseMode,
			Entities:           entities,
			ReplyMarkup:        markup,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
			ProtectContent:     protectContent,
		})
	}

	if sendErr != nil {
		log.Printf("Link-post delivery failed for chat %d: %v", chatDoc.ChatID, sendErr)
		_ = a.Bot.RevokeChatInviteLink(ctx, chatDoc.ChatID, invite.InviteLink)
		go func(id primitive.ObjectID) {
			<-insertDone
			delCtx, delCancel := context.WithTimeout(a.RootCtx, 10*time.Second)
			defer delCancel()
			_, _ = a.Store.Issued.DeleteOne(delCtx, bson.M{"_id": id})
		}(record.ID)
		errText := "<i>Something went wrong while creating your link. Please try again later.</i>"
		if isBadRequest(sendErr) || isForbidden(sendErr) {
			errText = "<i>I couldn't create or send the invite. Please check that I'm an administrator with permission to invite users in that chat.</i>"
		}
		_, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:         msg.Chat.ID,
			Text:           errText,
			ProtectContent: protectContent,
		})
		return sendErr == nil
	}

	a.scheduleExpiry(record)

	// On-demand lightweight privacy check ONLY when a user actually taps this deeplink (30s cooldown, zero idle traffic).
	if a.Store.ShouldRefreshChatMeta(chatDoc.ChatID, 30*time.Second) {
		go a.syncSingleChatMeta(chatDoc)
	}

	return true
}

func (a *App) syncChatFromUpdate(chat *Chat) {
	doc, ok := a.Store.GetChatByChatIDCached(chat.ID)
	if !ok {
		return
	}
	livePrivate := chat.Username == ""
	var unamePtr *string
	if chat.Username != "" {
		u := chat.Username
		unamePtr = &u
	}
	title := chat.Title
	if title == "" {
		title = doc.Title
	}
	oldUname := ""
	if doc.Username != nil {
		oldUname = *doc.Username
	}
	if livePrivate != doc.IsPrivate || chat.Username != oldUname || title != doc.Title {
		a.Store.UpdateCachedChatMeta(doc.Code, title, unamePtr, livePrivate)
		go func(id primitive.ObjectID, t string, u *string, priv bool) {
			ctx, cancel := context.WithTimeout(a.RootCtx, 10*time.Second)
			defer cancel()
			_, _ = a.Store.Chats.UpdateOne(ctx, bson.M{"_id": id}, bson.M{
				"$set": bson.M{
					"title":      t,
					"username":   u,
					"is_private": priv,
				},
			})
		}(doc.ID, title, unamePtr, livePrivate)
	}
}

func (a *App) syncSingleChatMeta(doc ChatDoc) {
	ctx, cancel := context.WithTimeout(a.RootCtx, 10*time.Second)
	defer cancel()
	liveChat, err := a.Bot.GetChat(ctx, doc.ChatID)
	if err != nil {
		return
	}
	livePrivate := liveChat.Username == ""
	var unamePtr *string
	if liveChat.Username != "" {
		u := liveChat.Username
		unamePtr = &u
	}
	title := liveChat.Title
	if title == "" {
		title = doc.Title
	}
	oldUname := ""
	if doc.Username != nil {
		oldUname = *doc.Username
	}
	if livePrivate != doc.IsPrivate || liveChat.Username != oldUname || title != doc.Title {
		a.Store.UpdateCachedChatMeta(doc.Code, title, unamePtr, livePrivate)
		_, _ = a.Store.Chats.UpdateOne(ctx, bson.M{"_id": doc.ID}, bson.M{
			"$set": bson.M{
				"title":      title,
				"username":   unamePtr,
				"is_private": livePrivate,
			},
		})
	}
}

// --- Expiry Engine & Chat Member Revocation ---

func (a *App) revokeRecord(ctx context.Context, rec *IssuedLink) bool {
	err := a.Bot.RevokeChatInviteLink(ctx, rec.ChatID, rec.InviteLink)
	if err != nil {
		if isBadRequest(err) {
			lower := strings.ToLower(err.Error())
			alreadyInactive := strings.Contains(lower, "invite link is already revoked") ||
				strings.Contains(lower, "invite link has already been revoked") ||
				strings.Contains(lower, "invite link has expired") ||
				strings.Contains(lower, "invite link is expired")
			if !alreadyInactive {
				rec.LastRevokeError = err.Error()
				log.Printf("Telegram rejected invite revoke for %d: %v", rec.ChatID, err)
				return false
			}
			log.Printf("Invite is already inactive: %v", err)
		} else {
			rec.LastRevokeError = err.Error()
			log.Printf("Invite revoke API failure for chat %d: %v", rec.ChatID, err)
			return false
		}
	}
	now := time.Now().UTC()
	_, _ = a.Store.Issued.UpdateOne(ctx, bson.M{"_id": rec.ID}, bson.M{
		"$set": bson.M{"revoked": true, "revoked_at": now},
	})
	return true
}

func (a *App) cancelExpiryTask(key string) {
	a.expiryMu.Lock()
	if cancel, ok := a.expiryCancels[key]; ok {
		cancel()
		delete(a.expiryCancels, key)
	}
	a.expiryMu.Unlock()
}

func (a *App) scheduleExpiry(rec IssuedLink) {
	key := rec.ID.Hex()
	taskCtx, cancel := context.WithCancel(a.RootCtx)
	a.expiryMu.Lock()
	if old, ok := a.expiryCancels[key]; ok {
		old()
	}
	a.expiryCancels[key] = cancel
	a.expiryMu.Unlock()

	go a.expireOneLink(taskCtx, key, rec)
}

func (a *App) expireOneLink(taskCtx context.Context, key string, rec IssuedLink) {
	defer func() {
		a.expiryMu.Lock()
		delete(a.expiryCancels, key)
		a.expiryMu.Unlock()
	}()

	// Revoke exactly 5 seconds after the invite link expires.
	delay := time.Until(rec.ExpiresAt.UTC().Add(5 * time.Second))
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-taskCtx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}

	lastError := "Unknown revoke failure"
	for attempt := 0; attempt < 4; attempt++ {
		if taskCtx.Err() != nil {
			return
		}
		var latest IssuedLink
		err := a.Store.Issued.FindOne(taskCtx, bson.M{"_id": rec.ID}).Decode(&latest)
		if err != nil {
			return // already deleted or storage unavailable
		}
		if latest.Revoked || a.revokeRecord(taskCtx, &latest) {
			_, _ = a.Store.Issued.DeleteOne(taskCtx, bson.M{"_id": rec.ID})
			return
		}
		if latest.LastRevokeError != "" {
			lastError = latest.LastRevokeError
		} else {
			lastError = "Telegram did not confirm revocation; no API error text was returned."
		}
		if attempt < 3 {
			timer := time.NewTimer(30 * time.Second)
			select {
			case <-taskCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}

	title := rec.ChatTitle
	if title == "" {
		title = strconv.FormatInt(rec.ChatID, 10)
	}
	details := fmt.Sprintf(
		"⚠️ <b>INVITE REVOKE FAILED</b>\n\n"+
			"<b>Chat:</b> %s\n"+
			"<b>Chat ID:</b> <code>%d</code>\n"+
			"<b>Invite:</b> <code>%s</code>\n"+
			"<b>Error:</b> <code>%s</code>\n"+
			"<b>Attempts:</b> 1 initial + 3 retries",
		html.EscapeString(title),
		rec.ChatID,
		html.EscapeString(rec.InviteLink),
		html.EscapeString(lastError),
	)
	notifyCtx, cancel := context.WithTimeout(a.RootCtx, 20*time.Second)
	defer cancel()
	for ownerID := range a.OwnerIDs {
		if _, err := a.Bot.SendMessage(notifyCtx, SendMessageParams{
			ChatID: ownerID,
			Text:   details,
		}); err != nil {
			log.Printf("Could not notify owner %d about failed invite revoke: %v", ownerID, err)
		}
	}
	_, _ = a.Store.Issued.DeleteOne(notifyCtx, bson.M{"_id": rec.ID})
}

func (a *App) handleChatMember(ctx context.Context, upd *ChatMemberUpdated) {
	if upd.NewChatMember == nil || upd.Chat == nil {
		return
	}
	switch upd.NewChatMember.Status {
	case "member", "administrator", "creator":
	default:
		return
	}

	var rec IssuedLink
	found := false
	if upd.InviteLink != nil && upd.InviteLink.InviteLink != "" {
		if err := a.Store.Issued.FindOne(ctx, bson.M{
			"invite_link": upd.InviteLink.InviteLink,
			"revoked":     false,
		}).Decode(&rec); err == nil {
			found = true
		}
	}
	if !found && upd.NewChatMember.User != nil {
		if err := a.Store.Issued.FindOne(
			ctx,
			bson.M{
				"chat_id": upd.Chat.ID,
				"user_id": upd.NewChatMember.User.ID,
				"revoked": false,
			},
			options.FindOne().SetSort(bson.D{{Key: "created_at", Value: -1}}),
		).Decode(&rec); err == nil {
			found = true
		}
	}
	if found && a.revokeRecord(ctx, &rec) {
		a.cancelExpiryTask(rec.ID.Hex())
		_, _ = a.Store.Issued.DeleteOne(ctx, bson.M{"_id": rec.ID})
	}
}

// --- Owner UI Panel Helpers ---

func (a *App) clearOwnerPrompt(ctx context.Context, ownerID int64) {
	key := fmt.Sprintf("prompt:%d", ownerID)
	pending := a.Store.FindUIState(ctx, key)
	a.Store.DeleteUIState(ctx, key)
	if pending != nil && pending.PromptMessageID != 0 && pending.PanelChatID != 0 {
		_ = a.Bot.DeleteMessage(ctx, pending.PanelChatID, pending.PromptMessageID)
	}
}

type ownerMessageRef struct {
	ChatID    int64
	MessageID int64
}

type ownerUICleanup struct {
	States    map[string]*UIStateDoc
	Panels    []ownerMessageRef
	Prompts   []ownerMessageRef
	HasPicker bool
}

func (a *App) snapshotOwnerUI(ctx context.Context, chatID, ownerID int64) *ownerUICleanup {
	keys := []string{
		fmt.Sprintf("home:%d", chatID),
		fmt.Sprintf("settings:%d", chatID),
		fmt.Sprintf("commands:%d", chatID),
		fmt.Sprintf("picker:%d", ownerID),
		fmt.Sprintf("prompt:%d", ownerID),
	}
	cleanup := &ownerUICleanup{States: make(map[string]*UIStateDoc, len(keys))}
	saved := make([]*UIStateDoc, len(keys))
	var wg sync.WaitGroup
	for i, key := range keys {
		wg.Add(1)
		go func(i int, key string) {
			defer wg.Done()
			saved[i] = a.Store.FindUIState(ctx, key)
		}(i, key)
	}
	wg.Wait()
	for i, key := range keys {
		cleanup.States[key] = saved[i]
	}

	seenPanels := make(map[ownerMessageRef]bool)
	seenPrompts := make(map[ownerMessageRef]bool)
	addPanel := func(ref ownerMessageRef) {
		if ref.ChatID != 0 && ref.MessageID != 0 && !seenPanels[ref] {
			seenPanels[ref] = true
			cleanup.Panels = append(cleanup.Panels, ref)
		}
	}
	addPrompt := func(ref ownerMessageRef) {
		if ref.ChatID != 0 && ref.MessageID != 0 && !seenPrompts[ref] {
			seenPrompts[ref] = true
			cleanup.Prompts = append(cleanup.Prompts, ref)
		}
	}
	for i, key := range keys {
		state := cleanup.States[key]
		if state == nil {
			continue
		}
		switch i {
		case 0, 1, 2:
			addPanel(ownerMessageRef{ChatID: chatID, MessageID: state.MessageID})
		case 3:
			cleanup.HasPicker = state.PromptMessageID != 0
			addPanel(ownerMessageRef{ChatID: state.PanelChatID, MessageID: state.PanelMessageID})
			addPrompt(ownerMessageRef{ChatID: state.PanelChatID, MessageID: state.PromptMessageID})
		case 4:
			addPrompt(ownerMessageRef{ChatID: state.PanelChatID, MessageID: state.PromptMessageID})
		}
	}
	return cleanup
}

func sameOwnerUIState(before, current *UIStateDoc) bool {
	if before == nil || current == nil {
		return false
	}
	return (before.MessageID != 0 && current.MessageID == before.MessageID) ||
		(before.PromptMessageID != 0 && current.PromptMessageID == before.PromptMessageID)
}

func (a *App) finishOwnerCommandAfterResponse(ctx context.Context, msg *Message, cleanup *ownerUICleanup, keepPanel ownerMessageRef) {
	if cleanup != nil {
		if cleanup.HasPicker {
			a.closeReplyKeyboard(ctx, msg.Chat.ID)
		}
		var wg sync.WaitGroup
		deleteMessage := func(ref ownerMessageRef) {
			if ref.MessageID == 0 || (ref.ChatID == keepPanel.ChatID && ref.MessageID == keepPanel.MessageID) {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = a.Bot.DeleteMessage(ctx, ref.ChatID, ref.MessageID)
			}()
		}
		for _, ref := range cleanup.Prompts {
			deleteMessage(ref)
		}
		for _, ref := range cleanup.Panels {
			deleteMessage(ref)
		}
		wg.Wait()

		for key, before := range cleanup.States {
			current := a.Store.FindUIState(ctx, key)
			if sameOwnerUIState(before, current) {
				a.Store.DeleteUIState(ctx, key)
			}
		}
	}
	if msg != nil && msg.Chat != nil {
		_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
	}
}

func (a *App) finishOwnerCommand(ctx context.Context, msg *Message, oldPanelIDs []int64, keepPanelID int64) {
	var wg sync.WaitGroup
	for _, oldID := range oldPanelIDs {
		if oldID == keepPanelID || oldID == 0 {
			continue
		}
		wg.Add(1)
		go func(mid int64) {
			defer wg.Done()
			_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, mid)
		}(oldID)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
	}()
	wg.Wait()
}

func (a *App) editPanel(ctx context.Context, msg *Message, body string, markup *InlineKeyboardMarkup) {
	if msg == nil || msg.Chat == nil {
		return
	}
	err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
		ChatID:             msg.Chat.ID,
		MessageID:          msg.MessageID,
		Text:               body,
		ReplyMarkup:        markup,
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	})
	if err != nil && !isMessageNotModified(err) {
		log.Printf("Panel edit failed: %v", err)
	}
}

func (a *App) showStartSettings(ctx context.Context, msg *Message, backCallback string) {
	cfg, _ := a.Store.GetStartConfig(ctx)
	body := startSettingsBody(cfg)
	markup := startSettingsKeyboard(backCallback)
	panelKey := fmt.Sprintf("settings:%d", msg.Chat.ID)
	homeKey := fmt.Sprintf("home:%d", msg.Chat.ID)

	existing := a.Store.FindUIState(ctx, panelKey)
	if existing == nil {
		existing = a.Store.FindUIState(ctx, homeKey)
	}
	if existing != nil && existing.MessageID != 0 {
		err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:      msg.Chat.ID,
			MessageID:   existing.MessageID,
			Text:        body,
			ReplyMarkup: markup,
		})
		if err == nil || isMessageNotModified(err) {
			a.Store.UpsertUIState(ctx, panelKey, bson.M{"message_id": existing.MessageID})
			a.Store.DeleteUIState(ctx, homeKey)
			return
		}
		log.Printf("Could not reuse previous owner panel; creating a replacement.")
	}
	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:      msg.Chat.ID,
		Text:        body,
		ReplyMarkup: markup,
	})
	if err == nil {
		a.Store.UpsertUIState(ctx, panelKey, bson.M{"message_id": sent.MessageID})
		a.Store.DeleteUIState(ctx, homeKey)
	}
}

func (a *App) showSettings(ctx context.Context, msg *Message, backCallback string) {
	body := "<b><i>LINKS POST</i></b>\n\n<i>Edit caption, media, and button using the buttons below:</i>"
	a.editPanel(ctx, msg, body, settingsKeyboard(backCallback))
	a.Store.UpsertUIState(ctx, fmt.Sprintf("settings:%d", msg.Chat.ID), bson.M{"message_id": msg.MessageID})
}

func (a *App) renderHome(ctx context.Context, msg *Message, editExisting bool) {
	items := a.Store.GetActiveChatsCached()
	body := homeText()
	homeKey := fmt.Sprintf("home:%d", msg.Chat.ID)
	panel := a.Store.FindUIState(ctx, homeKey)
	page := 0
	backCallback := ""
	var savedID int64
	if panel != nil {
		page = panel.Page
		backCallback = panel.BackCallback
		savedID = panel.MessageID
	}
	markup := mainKeyboard(items, page, backCallback, true)
	targetID := savedID
	if editExisting {
		targetID = msg.MessageID
	}
	if targetID != 0 {
		err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:      msg.Chat.ID,
			MessageID:   targetID,
			Text:        body,
			ReplyMarkup: markup,
		})
		if err == nil || isMessageNotModified(err) {
			a.Store.UpsertUIState(ctx, homeKey, bson.M{"message_id": targetID})
			return
		}
		log.Printf("Could not edit saved home panel; sending a new one: %v", err)
	}
	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:      msg.Chat.ID,
		Text:        body,
		ReplyMarkup: markup,
	})
	if err == nil {
		a.Store.UpsertUIState(ctx, homeKey, bson.M{"message_id": sent.MessageID})
	}
}

func (a *App) refreshHomePanels(ctx context.Context) {
	items := a.Store.GetActiveChatsCached()
	cur, err := a.Store.UIState.Find(ctx, bson.M{"_id": bson.M{"$regex": "^home:"}})
	if err != nil {
		return
	}
	defer cur.Close(ctx)
	for cur.Next(ctx) {
		var panel UIStateDoc
		if err := cur.Decode(&panel); err != nil {
			continue
		}
		parts := strings.SplitN(panel.ID, ":", 2)
		if len(parts) != 2 {
			continue
		}
		chatID, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			continue
		}
		markup := mainKeyboard(items, panel.Page, panel.BackCallback, true)
		if err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:      chatID,
			MessageID:   panel.MessageID,
			Text:        homeText(),
			ReplyMarkup: markup,
		}); err != nil && !isMessageNotModified(err) {
			log.Printf("Could not refresh owner home panel %s: %v", panel.ID, err)
		}
	}
}

// --- Broadcast ---

func (a *App) cancelBroadcast(ctx context.Context, ownerID, chatID int64) bool {
	a.broadcastMu.Lock()
	_, hadActiveTask := a.broadcastCancels[ownerID]
	if cancel, ok := a.broadcastCancels[ownerID]; ok {
		cancel()
		delete(a.broadcastCancels, ownerID)
		delete(a.broadcastContexts, ownerID)
	}
	a.broadcastMu.Unlock()

	key := fmt.Sprintf("broadcast:%d", ownerID)
	state := a.Store.FindUIState(ctx, key)
	a.Store.DeleteUIState(ctx, key)
	if state != nil && state.PromptMessageID != 0 {
		targetChat := state.ChatID
		if targetChat == 0 {
			targetChat = chatID
		}
		if targetChat != 0 {
			_ = a.Bot.DeleteMessage(ctx, targetChat, state.PromptMessageID)
		}
	}
	return hadActiveTask || state != nil
}

func (a *App) startBroadcastTask(sourceMsg *Message, chatID, ownerID int64, pin bool) {
	if sourceMsg == nil || sourceMsg.Chat == nil {
		return
	}
	taskCtx, cancel := context.WithCancel(a.RootCtx)
	a.broadcastMu.Lock()
	if oldCancel, ok := a.broadcastCancels[ownerID]; ok {
		oldCancel()
	}
	a.broadcastCancels[ownerID] = cancel
	a.broadcastContexts[ownerID] = taskCtx
	a.broadcastMu.Unlock()
	go a.runBroadcast(taskCtx, sourceMsg, chatID, ownerID, pin)
}

func (a *App) runBroadcast(ctx context.Context, sourceMsg *Message, chatID, ownerID int64, pin bool) {
	defer func() {
		a.broadcastMu.Lock()
		if current, ok := a.broadcastContexts[ownerID]; ok && current == ctx {
			delete(a.broadcastContexts, ownerID)
			delete(a.broadcastCancels, ownerID)
		}
		a.broadcastMu.Unlock()
	}()
	if sourceMsg == nil || sourceMsg.Chat == nil {
		return
	}

	var usersDoc struct {
		ID string `bson:"id"`
	}
	if err := a.Store.Users.FindOne(ctx, bson.M{"_id": "all"}).Decode(&usersDoc); err != nil && ctx.Err() != nil {
		return
	}

	var recipientIDs []int64
	seen := make(map[int64]bool)
	for _, raw := range strings.Split(usersDoc.ID, ",") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		uid, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			log.Printf("Ignoring invalid user ID in users collection: %q", raw)
			continue
		}
		if uid > 0 && !seen[uid] {
			seen[uid] = true
			recipientIDs = append(recipientIDs, uid)
		}
	}

	if len(recipientIDs) == 0 {
		_, _ = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: chatID,
			Text:   "<i>No users are saved in the users collection yet.</i>",
		})
		return
	}

	delivered, failed, pinned, pinFailed := 0, 0, 0, 0
	for _, uid := range recipientIDs {
		if ctx.Err() != nil {
			return
		}
		copied, err := a.Bot.CopyMessage(ctx, uid, sourceMsg.Chat.ID, sourceMsg.MessageID, sourceMsg.ReplyMarkup, !a.isOwner(uid))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			var apiErr *TelegramAPIError
			if !errors.As(err, &apiErr) || apiErr.ErrorCode == 429 || apiErr.ErrorCode >= 500 {
				// Transport and server errors can have uncertain delivery status.
				// Stop rather than blindly retrying or skipping this recipient.
				log.Printf("Broadcast delivery outcome is uncertain for user %d; task stopped for review: %v", uid, err)
				_, _ = a.Bot.SendMessage(ctx, SendMessageParams{
					ChatID: chatID,
					Text:   "<i>Broadcast stopped because a delivery result could not be confirmed. Review the last recipient before starting another broadcast.</i>",
				})
				return
			}
			failed++
			log.Printf("Broadcast delivery failed for user %d: %v", uid, err)
			continue
		}

		delivered++
		if pin {
			if ctx.Err() != nil {
				return
			}
			if pErr := a.Bot.PinChatMessage(ctx, uid, copied.MessageID, true); pErr != nil {
				if ctx.Err() != nil {
					return
				}
				pinFailed++
				log.Printf("Broadcast pin failed for user %d: %v", uid, pErr)
			} else {
				pinned++
			}
		}
	}

	if ctx.Err() != nil {
		return
	}
	result := fmt.Sprintf(
		"<i>✨ Broadcast completed.\n\nUsers: %d\nDelivered: %d\nFailed: %d",
		len(recipientIDs), delivered, failed,
	)
	if pin {
		result += fmt.Sprintf("\nPinned: %d\nPin failed: %d", pinned, pinFailed)
	}
	result += "</i>"
	_, _ = a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID: chatID,
		Text:   result,
	})
}

func (a *App) broadcastTimeout(tCtx context.Context, ownerID, chatID int64) {
	timer := time.NewTimer(30 * time.Second)
	select {
	case <-tCtx.Done():
		timer.Stop()
		return
	case <-timer.C:
	}

	ctx, cancel := context.WithTimeout(a.RootCtx, 15*time.Second)
	defer cancel()
	key := fmt.Sprintf("broadcast:%d", ownerID)
	if a.Store.FindUIState(ctx, key) != nil {
		a.cancelBroadcast(ctx, ownerID, chatID)
		_, _ = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: chatID,
			Text:   "<i>Broadcast process cancelled because no message was received within 30 seconds.</i>",
		})
	}
}

func (a *App) beginBroadcast(ctx context.Context, msg *Message, pin bool) {
	if msg.From == nil || !a.isOwner(msg.From.ID) || msg.Chat == nil {
		return
	}
	ownerID, chatID := msg.From.ID, msg.Chat.ID
	cleanup := a.snapshotOwnerUI(ctx, chatID, ownerID)

	promptText := "<i>Send or forward the message you want to broadcast. You have 30 seconds.</i>"
	if msg.ReplyToMessage != nil {
		promptText = "<i>✨ Broadcast started.</i>"
	}
	prompt, err := a.Bot.SendMessage(ctx, SendMessageParams{ChatID: chatID, Text: promptText})
	if err != nil {
		return
	}

	a.cancelBroadcast(ctx, ownerID, chatID)
	if msg.ReplyToMessage == nil {
		a.Store.UpsertUIState(ctx, fmt.Sprintf("broadcast:%d", ownerID), bson.M{
			"chat_id":           chatID,
			"prompt_message_id": prompt.MessageID,
			"pin":               pin,
		})
		taskCtx, cancel := context.WithCancel(a.RootCtx)
		a.broadcastMu.Lock()
		a.broadcastCancels[ownerID] = cancel
		a.broadcastContexts[ownerID] = taskCtx
		a.broadcastMu.Unlock()
		go a.broadcastTimeout(taskCtx, ownerID, chatID)
	} else {
		replyCopy := *msg.ReplyToMessage
		a.startBroadcastTask(&replyCopy, chatID, ownerID, pin)
	}
	a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{})
}

func (a *App) handleCancelCommand(ctx context.Context, msg *Message) {
	if msg == nil || msg.From == nil || msg.Chat == nil || !a.isOwner(msg.From.ID) {
		return
	}
	ownerID, chatID := msg.From.ID, msg.Chat.ID
	cleanup := a.snapshotOwnerUI(ctx, chatID, ownerID)
	cancelled := a.cancelBroadcast(ctx, ownerID, chatID)

	text := "<i>No active broadcast task is running.</i>"
	if cancelled {
		text = "<i>✨ Broadcast task cancelled. It will not resume automatically.</i>"
	}
	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID: chatID,
		Text:   text,
	})
	if err != nil {
		return
	}
	a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{
		ChatID: chatID, MessageID: sent.MessageID,
	})
}

func (a *App) handleAllSettingsCommand(ctx context.Context, msg *Message) {
	if msg.From == nil || !a.isOwner(msg.From.ID) || msg.Chat == nil {
		return
	}
	ownerID, chatID := msg.From.ID, msg.Chat.ID
	cleanup := a.snapshotOwnerUI(ctx, chatID, ownerID)

	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:             chatID,
		Text:               allSettingsBody(a.Bot.Me),
		ReplyMarkup:        allSettingsKeyboard(false),
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	})
	if err != nil {
		return
	}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("settings:%d", chatID), bson.M{
		"message_id":    sent.MessageID,
		"settings_root": true,
	})
	a.cancelBroadcast(ctx, ownerID, chatID)
	a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{ChatID: chatID, MessageID: sent.MessageID})
}

func (a *App) handleCommandsCommand(ctx context.Context, msg *Message) {
	if msg.From == nil || !a.isOwner(msg.From.ID) || msg.Chat == nil {
		return
	}
	ownerID, chatID := msg.From.ID, msg.Chat.ID
	cleanup := a.snapshotOwnerUI(ctx, chatID, ownerID)

	body, markup, page := commandsPage(0)
	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:             chatID,
		Text:               body,
		ReplyMarkup:        markup,
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	})
	if err != nil {
		return
	}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("commands:%d", chatID), bson.M{
		"message_id": sent.MessageID,
		"page":       page,
	})
	a.cancelBroadcast(ctx, ownerID, chatID)
	a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{ChatID: chatID, MessageID: sent.MessageID})
}

func (a *App) handleSetCommand(ctx context.Context, msg *Message) {
	if msg.From == nil || !a.isOwner(msg.From.ID) || msg.Chat == nil {
		return
	}
	ownerID, chatID := msg.From.ID, msg.Chat.ID
	cleanup := a.snapshotOwnerUI(ctx, chatID, ownerID)
	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:             chatID,
		Text:               "<b><u>LINKS POST</u></b>\n\n<i>Customize the caption, media, and button for generated invite posts.</i>",
		ReplyMarkup:        settingsKeyboard(""),
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	})
	if err != nil {
		return
	}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("settings:%d", chatID), bson.M{"message_id": sent.MessageID})
	a.cancelBroadcast(ctx, ownerID, chatID)
	a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{ChatID: chatID, MessageID: sent.MessageID})
}

func (a *App) handleSetStartCommand(ctx context.Context, msg *Message) {
	if msg.From == nil || !a.isOwner(msg.From.ID) || msg.Chat == nil {
		return
	}
	ownerID, chatID := msg.From.ID, msg.Chat.ID
	cleanup := a.snapshotOwnerUI(ctx, chatID, ownerID)
	cfg, _ := a.Store.GetStartConfig(ctx)
	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:             chatID,
		Text:               startSettingsBody(cfg),
		ReplyMarkup:        startSettingsKeyboard(""),
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	})
	if err != nil {
		return
	}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("settings:%d", chatID), bson.M{"message_id": sent.MessageID})
	a.cancelBroadcast(ctx, ownerID, chatID)
	a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{ChatID: chatID, MessageID: sent.MessageID})
}

func (a *App) handleUnknownOwnerCommand(ctx context.Context, msg *Message) {
	if msg.From == nil || !a.isOwner(msg.From.ID) || msg.Chat == nil {
		return
	}
	ownerID, chatID := msg.From.ID, msg.Chat.ID
	cleanup := a.snapshotOwnerUI(ctx, chatID, ownerID)
	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:             chatID,
		Text:               homeText(),
		ReplyMarkup:        mainKeyboard(a.Store.GetActiveChatsCached(), 0, "", true),
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	})
	if err != nil {
		return
	}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("home:%d", chatID), bson.M{
		"message_id": sent.MessageID,
		"page":       0,
	})
	a.cancelBroadcast(ctx, ownerID, chatID)
	a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{ChatID: chatID, MessageID: sent.MessageID})
}

func (a *App) handleCallbackQuery(ctx context.Context, call *CallbackQuery) {
	if call.From == nil || call.Message == nil {
		return
	}
	data := call.Data

	// Public Start callbacks
	if data == "start:about" {
		a.handleStartAbout(ctx, call)
		return
	}
	if data == "start:back" {
		a.handleStartBack(ctx, call)
		return
	}

	// All remaining callbacks are owner-only.
	if !a.isOwner(call.From.ID) {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Not allowed", true)
		return
	}
	if data != "add" && !strings.HasPrefix(data, "replace:") {
		a.closePickerSession(ctx, call.From.ID)
	}

	switch {
	case strings.HasPrefix(data, "allsettings:"):
		a.handleAllSettingsNav(ctx, call, strings.TrimPrefix(data, "allsettings:"))
	case strings.HasPrefix(data, "commands:page:"):
		a.handleCommandsPageNav(ctx, call, strings.TrimPrefix(data, "commands:page:"))
	case strings.HasPrefix(data, "startcfg:"):
		a.handleStartCfgCallback(ctx, call, strings.TrimPrefix(data, "startcfg:"))
	case strings.HasPrefix(data, "home:page:"):
		a.handleHomePageNav(ctx, call, strings.TrimPrefix(data, "home:page:"))
	case data == "home":
		a.clearOwnerPrompt(ctx, call.From.ID)
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		a.renderHome(ctx, call.Message, true)
	case data == "add":
		a.handleAddMenu(ctx, call)
	case strings.HasPrefix(data, "replace:"):
		a.handleReplaceMenu(ctx, call, strings.TrimPrefix(data, "replace:"))
	case strings.HasPrefix(data, "chat:"):
		a.handleChatDetail(ctx, call, strings.TrimPrefix(data, "chat:"))
	case data == "settings":
		a.handleSettingsCallback(ctx, call)
	case data == "cfg:default":
		a.handleCfgDefault(ctx, call)
	case data == "cfg:media" || data == "cfg:caption" || data == "cfg:button":
		a.handleCfgPrompt(ctx, call, strings.TrimPrefix(data, "cfg:"))
	}
}

func (a *App) handleStartAbout(ctx context.Context, call *CallbackQuery) {
	body := renderAbout(a.Bot.Me)
	markup := &InlineKeyboardMarkup{
		InlineKeyboard: [][]InlineKeyboardButton{
			{{Text: smallCapsLabel("Back"), CallbackData: "start:back"}},
		},
	}
	isMedia := len(call.Message.Photo) > 0 || call.Message.Animation != nil || call.Message.Document != nil
	if isMedia {
		if telegramHTMLLength(body) > 1024 {
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID,
				"About text exceeds Telegram's 1024-character media-caption limit. Shorten it in about.go to show it on this same media message.",
				true,
			)
			return
		}
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		if err := a.Bot.EditMessageCaption(ctx, EditMessageCaptionParams{
			ChatID:      call.Message.Chat.ID,
			MessageID:   call.Message.MessageID,
			Caption:     body,
			ReplyMarkup: markup,
		}); err != nil {
			log.Printf("Could not edit Start message caption to show About: %v", err)
		}
	} else {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		if err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:             call.Message.Chat.ID,
			MessageID:          call.Message.MessageID,
			Text:               body,
			ReplyMarkup:        markup,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
		}); err != nil {
			log.Printf("Could not edit Start message text to show About: %v", err)
		}
	}
}

func (a *App) handleStartBack(ctx context.Context, call *CallbackQuery) {
	cfg, _ := a.Store.GetStartConfig(ctx)
	body := renderStartText(cfg, a.Bot.Me, call.From)
	markup := startConfigKeyboard(cfg)
	isMedia := len(call.Message.Photo) > 0 || call.Message.Animation != nil || call.Message.Document != nil
	if isMedia {
		if telegramHTMLLength(body) > 1024 {
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID,
				"The configured Start caption exceeds Telegram's 1024-character media-caption limit.",
				true,
			)
			return
		}
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		if err := a.Bot.EditMessageCaption(ctx, EditMessageCaptionParams{
			ChatID:      call.Message.Chat.ID,
			MessageID:   call.Message.MessageID,
			Caption:     body,
			ReplyMarkup: markup,
		}); err != nil {
			log.Printf("Could not restore Start page caption after About: %v", err)
		}
	} else {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		if err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:             call.Message.Chat.ID,
			MessageID:          call.Message.MessageID,
			Text:               body,
			ReplyMarkup:        markup,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
		}); err != nil {
			log.Printf("Could not restore Start page text after About: %v", err)
		}
	}
}

func (a *App) handleAllSettingsNav(ctx context.Context, call *CallbackQuery, action string) {
	a.clearOwnerPrompt(ctx, call.From.ID)
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	chatID := call.Message.Chat.ID

	switch action {
	case "links":
		body := "<b><i>LINKS POST</i></b>\n\n<i>Edit caption, media, and button using the options below.</i>"
		a.editPanel(ctx, call.Message, body, settingsKeyboard("allsettings:home"))
	case "start":
		a.showStartSettings(ctx, call.Message, "allsettings:home")
	case "chats", "chatsroot":
		a.editPanel(ctx, call.Message, chatsRootBody(), chatsRootKeyboard())
		a.Store.UpsertUIState(ctx, fmt.Sprintf("home:%d", chatID), bson.M{
			"message_id":    call.Message.MessageID,
			"page":          0,
			"back_callback": "allsettings:chatsroot",
		})
	case "addedchats":
		items := a.Store.GetActiveChatsCached()
		homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", chatID))
		page := 0
		if homeState != nil {
			page = homeState.Page
		}
		a.editPanel(ctx, call.Message, homeText(), mainKeyboard(items, page, "allsettings:chats", false))
		a.Store.UpsertUIState(ctx, fmt.Sprintf("home:%d", chatID), bson.M{
			"message_id":    call.Message.MessageID,
			"page":          page,
			"back_callback": "allsettings:chats",
		})
	case "home":
		a.editPanel(ctx, call.Message, allSettingsBody(a.Bot.Me), allSettingsKeyboard(false))
		a.Store.UpsertUIState(ctx, fmt.Sprintf("settings:%d", chatID), bson.M{"settings_root": true})
	case "back":
		a.renderHome(ctx, call.Message, true)
	}
}

func (a *App) handleCommandsPageNav(ctx context.Context, call *CallbackQuery, pageStr string) {
	page, err := strconv.Atoi(pageStr)
	if err != nil {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Invalid page", true)
		return
	}
	a.clearOwnerPrompt(ctx, call.From.ID)
	body, markup, page := commandsPage(page)
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	a.editPanel(ctx, call.Message, body, markup)
	a.Store.UpsertUIState(ctx, fmt.Sprintf("commands:%d", call.Message.Chat.ID), bson.M{
		"message_id": call.Message.MessageID,
		"page":       page,
	})
}

func (a *App) handleStartCfgCallback(ctx context.Context, call *CallbackQuery, action string) {
	cfg, _ := a.Store.GetStartConfig(ctx)
	navState := a.Store.FindUIState(ctx, fmt.Sprintf("settings:%d", call.Message.Chat.ID))
	backCallback := ""
	if navState != nil && navState.SettingsRoot {
		backCallback = "allsettings:home"
	}
	if action != "cancel" {
		a.clearOwnerPrompt(ctx, call.From.ID)
	}

	if action == "cancel" {
		pending := a.Store.FindUIState(ctx, fmt.Sprintf("prompt:%d", call.From.ID))
		a.clearOwnerPrompt(ctx, call.From.ID)
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Cancelled", false)
		if pending != nil {
			var body string
			var markup *InlineKeyboardMarkup
			switch {
			case strings.HasPrefix(pending.Action, "start_button_"):
				body, markup = startButtonsBody(cfg), startButtonsKeyboard(cfg)
			case pending.Action == "start_caption":
				body, markup = "<b><u>CAPTION</u></b>\n\n<i>Customize your bot's start message Caption.</i>", startSubmenuKeyboard("caption", cfg)
			case pending.Action == "start_media":
				body, markup = "<b><u>MEDIA</u></b>\n\n<i>Include an image or GIF with your start message.</i>", startSubmenuKeyboard("media", cfg)
			default:
				body, markup = startSettingsBody(cfg), startSettingsKeyboard(backCallback)
			}
			_ = a.Bot.EditMessageText(ctx, EditMessageTextParams{
				ChatID:      pending.PanelChatID,
				MessageID:   pending.PanelMessageID,
				Text:        body,
				ReplyMarkup: markup,
			})
		}
		return
	}

	if action == "home" || action == "close" {
		a.clearOwnerPrompt(ctx, call.From.ID)
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		a.editPanel(ctx, call.Message, startSettingsBody(cfg), startSettingsKeyboard(backCallback))
		return
	}

	if action == "about_toggle" {
		enabled := !cfg.IsAboutEnabled()
		if enabled {
			_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$unset": bson.M{"about_enabled": ""}})
			a.Store.CleanupEmptyStartConfig(ctx)
		} else {
			_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$set": bson.M{"about_enabled": false}}, options.Update().SetUpsert(true))
			a.Store.InvalidateStartConfig()
		}
		cfg, _ = a.Store.GetStartConfig(ctx)
		if enabled {
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "About enabled", false)
		} else {
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "About disabled", false)
		}
		a.editPanel(ctx, call.Message, startSettingsBody(cfg), startSettingsKeyboard(backCallback))
		return
	}

	if action == "buttons" {
		a.clearOwnerPrompt(ctx, call.From.ID)
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		a.editPanel(ctx, call.Message, startButtonsBody(cfg), startButtonsKeyboard(cfg))
		return
	}

	if action == "caption" {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		a.editPanel(ctx, call.Message, "<b><u>CAPTION</u></b>\n\n<i>Customize your bot's start message Caption.</i>", startSubmenuKeyboard("caption", cfg))
		return
	}

	if action == "caption_show" {
		val := cfg.Text
		if val == "" {
			val = renderStartText(cfg, a.Bot.Me, call.From)
		}
		val = html.UnescapeString(htmlTagRe.ReplaceAllString(val, ""))
		val = strings.TrimSpace(whitespaceRe.ReplaceAllString(val, " "))
		if len([]rune(val)) > 200 {
			val = truncateRunes(val, 197) + "..."
		}
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, val, true)
		return
	}

	if action == "caption_default" {
		_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$unset": bson.M{"text": ""}})
		a.Store.CleanupEmptyStartConfig(ctx)
		cfg, _ = a.Store.GetStartConfig(ctx)
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "✨ Successfully Restored to default.", true)
		a.editPanel(ctx, call.Message, "<b><u>CAPTION</u></b>\n\n<i>Customize your bot's start message Caption.</i>", startSubmenuKeyboard("caption", cfg))
		return
	}

	if action == "media" {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		a.editPanel(ctx, call.Message, "<b><u>MEDIA</u></b>\n\n<i>Include an image or GIF with your start message.</i>", startSubmenuKeyboard("media", cfg))
		return
	}

	if action == "media_remove" {
		_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$unset": bson.M{"media_type": "", "media_file_id": ""}})
		a.Store.CleanupEmptyStartConfig(ctx)
		cfg, _ = a.Store.GetStartConfig(ctx)
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "✨ Successfully removed your bot start poster.", true)
		a.editPanel(ctx, call.Message, "<b><u>MEDIA</u></b>\n\n<i>Include an image or GIF with your start message.</i>", startSubmenuKeyboard("media", cfg))
		return
	}

	var promptAction, promptText string
	switch {
	case action == "caption_edit":
		promptAction = "start_caption"
		promptText = "Send The New Caption text.\n\n" +
			"Available variables (tap any item to copy):\n" +
			"<code>{bot_name}</code> — Bot display name\n" +
			"<code>{bot_mention}</code> — Linked bot name\n" +
			"<code>{user_name}</code> — User display name\n" +
			"<code>{mention}</code> — Linked user name\n" +
			"<code>{anime}</code> — Lexi Anime link"
	case action == "media_edit":
		promptAction = "start_media"
		promptText = "Only GIFs and images are supported. Send the new start media here."
	case strings.HasPrefix(action, "button"):
		idx, err := strconv.Atoi(strings.TrimPrefix(action, "button"))
		if err != nil || idx < 1 || idx > 4 {
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Invalid button", true)
			return
		}
		lbl, u := cfg.Button(idx)
		if strings.TrimSpace(lbl) != "" && strings.TrimSpace(u) != "" {
			_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$unset": bson.M{
				fmt.Sprintf("button%d_text", idx): "",
				fmt.Sprintf("button%d_url", idx):  "",
			}})
			a.Store.InvalidateStartConfig()
			cfg, _ = a.Store.GetStartConfig(ctx)
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, fmt.Sprintf("Button %d disabled", idx), false)
			a.editPanel(ctx, call.Message, startButtonsBody(cfg), startButtonsKeyboard(cfg))
			return
		}
		promptAction = fmt.Sprintf("start_button_text_%d", idx)
		promptText = fmt.Sprintf("Send text for Start Message Button %d.", idx)
	default:
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Unknown setting", true)
		return
	}

	prompt, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID: call.Message.Chat.ID,
		Text:   fmt.Sprintf("<i>%s</i>", promptText),
		ReplyMarkup: &InlineKeyboardMarkup{
			InlineKeyboard: [][]InlineKeyboardButton{
				{{Text: smallCapsLabel("Cancel"), CallbackData: "startcfg:cancel"}},
			},
		},
	})
	if err == nil {
		now := time.Now().UTC()
		a.Store.UpsertUIState(ctx, fmt.Sprintf("prompt:%d", call.From.ID), bson.M{
			"action":            promptAction,
			"panel_chat_id":     call.Message.Chat.ID,
			"panel_message_id":  call.Message.MessageID,
			"prompt_message_id": prompt.MessageID,
			"updated_at":        now,
		})
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
}

func (a *App) handleHomePageNav(ctx context.Context, call *CallbackQuery, pageStr string) {
	page, err := strconv.Atoi(pageStr)
	if err != nil {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Invalid page", true)
		return
	}
	if page < 0 {
		page = 0
	}
	a.clearOwnerPrompt(ctx, call.From.ID)
	items := a.Store.GetActiveChatsCached()
	totalPages := (len(items) + HomePageSize - 1) / HomePageSize
	if totalPages < 1 {
		totalPages = 1
	}
	if page >= totalPages {
		page = totalPages - 1
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)

	chatID := call.Message.Chat.ID
	settingsState := a.Store.FindUIState(ctx, fmt.Sprintf("settings:%d", chatID))
	homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", chatID))
	backCallback := ""
	if homeState != nil {
		backCallback = homeState.BackCallback
	}
	if backCallback == "" && settingsState != nil && settingsState.SettingsRoot {
		backCallback = "allsettings:home"
	}
	a.editPanel(ctx, call.Message, homeText(), mainKeyboard(items, page, backCallback, backCallback != "allsettings:chats"))
	a.Store.UpsertUIState(ctx, fmt.Sprintf("home:%d", chatID), bson.M{
		"message_id":    call.Message.MessageID,
		"page":          page,
		"back_callback": backCallback,
	})
}

func pickerReplyKeyboard() *ReplyKeyboardMarkup {
	userRights := &ChatAdministratorRights{
		CanManageChat:  true,
		CanInviteUsers: true,
	}
	botRights := &ChatAdministratorRights{
		CanInviteUsers: true,
	}
	return &ReplyKeyboardMarkup{
		Keyboard: [][]KeyboardButton{{
			{
				Text: "Cʜᴀɴɴᴇʟ",
				RequestChat: &KeyboardButtonRequestChat{
					RequestID:               randomRequestID(),
					ChatIsChannel:           true,
					UserAdministratorRights: userRights,
					BotAdministratorRights:  botRights,
					RequestTitle:            true,
					RequestUsername:         true,
				},
			},
			{
				Text: "Gʀᴏᴜᴘ",
				RequestChat: &KeyboardButtonRequestChat{
					RequestID:               randomRequestID(),
					ChatIsChannel:           false,
					UserAdministratorRights: userRights,
					BotAdministratorRights:  botRights,
					RequestTitle:            true,
					RequestUsername:         true,
				},
			},
		}},
		ResizeKeyboard:  true,
		OneTimeKeyboard: true,
	}
}

func (a *App) handleAddMenu(ctx context.Context, call *CallbackQuery) {
	if err := a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false); err != nil {
		lower := strings.ToLower(err.Error())
		if !strings.Contains(lower, "query is too old") && !strings.Contains(lower, "query id is invalid") {
			log.Printf("Add-chat callback answer failed: %v", err)
		}
	}
	homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", call.Message.Chat.ID))
	homePage := 0
	backCallback := "home"
	if homeState != nil {
		homePage = homeState.Page
		if homeState.BackCallback != "" {
			backCallback = homeState.BackCallback
		}
	}
	a.editPanel(
		ctx,
		call.Message,
		"<b><u>ADD CHAT</u></b>\n\n<i>Select the destination channel or group for this operation.</i>",
		pickerPanelKeyboard(backCallback),
	)
	prompt, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:      call.Message.Chat.ID,
		Text:        "<i>Select a option below.👇</i>",
		ReplyMarkup: pickerReplyKeyboard(),
	})
	if err != nil {
		return
	}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("picker:%d", call.From.ID), bson.M{
		"prompt_message_id": prompt.MessageID,
		"panel_chat_id":     call.Message.Chat.ID,
		"panel_message_id":  call.Message.MessageID,
		"home_page":         homePage,
		"back_callback":     backCallback,
	})
}

func (a *App) handleReplaceMenu(ctx context.Context, call *CallbackQuery, code string) {
	if _, ok := a.Store.GetChatByCodeCached(code); !ok {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Chat not found", true)
		return
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	panelBack := "home"
	parentBack := "home"
	homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", call.Message.Chat.ID))
	homePage := 0
	if homeState != nil {
		homePage = homeState.Page
		if homeState.BackCallback != "" {
			parentBack = homeState.BackCallback
		}
	}
	panelBack = "chat:" + code
	a.editPanel(
		ctx,
		call.Message,
		"<b><u>REPLACE CHAT</u></b>\n\n<i>Select the replacement channel or group. The existing deeplink will remain unchanged.</i>",
		pickerPanelKeyboard(panelBack),
	)
	prompt, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:      call.Message.Chat.ID,
		Text:        "<i>Select a option below.👇</i>",
		ReplyMarkup: pickerReplyKeyboard(),
	})
	if err != nil {
		return
	}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("picker:%d", call.From.ID), bson.M{
		"action":            "replace",
		"target_code":       code,
		"prompt_message_id": prompt.MessageID,
		"panel_chat_id":     call.Message.Chat.ID,
		"panel_message_id":  call.Message.MessageID,
		"home_page":         homePage,
		"back_callback":     parentBack,
	})
}

func (a *App) closeReplyKeyboard(ctx context.Context, chatID int64) {
	msg, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:      chatID,
		Text:        "\u2063",
		ReplyMarkup: &ReplyKeyboardRemove{RemoveKeyboard: true},
	})
	if err != nil {
		// Telegram clients require a non-empty message to deliver keyboard
		// removal. Fall back to the documented visible placeholder, then clean it.
		msg, err = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:      chatID,
			Text:        "...",
			ReplyMarkup: &ReplyKeyboardRemove{RemoveKeyboard: true},
		})
	}
	if err == nil && msg != nil {
		_ = a.Bot.DeleteMessage(ctx, chatID, msg.MessageID)
	}
}

func (a *App) closePickerSession(ctx context.Context, ownerID int64) {
	key := fmt.Sprintf("picker:%d", ownerID)
	state := a.Store.FindUIState(ctx, key)
	if state == nil {
		return
	}
	a.Store.DeleteUIState(ctx, key)
	if state.PromptMessageID != 0 && state.PanelChatID != 0 {
		_ = a.Bot.DeleteMessage(ctx, state.PanelChatID, state.PromptMessageID)
	}
	if state.PanelChatID != 0 {
		a.closeReplyKeyboard(ctx, state.PanelChatID)
	}
}

func (a *App) restorePickerPanel(ctx context.Context, state *UIStateDoc, notice string, copyLink string) {
	if state == nil {
		return
	}
	if state.PromptMessageID != 0 {
		_ = a.Bot.DeleteMessage(ctx, state.PanelChatID, state.PromptMessageID)
	}
	a.closeReplyKeyboard(ctx, state.PanelChatID)

	var restoreBody string
	var restoreMarkup *InlineKeyboardMarkup
	switch {
	case state.Action == "replace" && state.TargetCode != "":
		code := state.TargetCode
		if item, ok := a.Store.GetChatByCodeCached(code); ok {
			deepLink := fmt.Sprintf("https://t.me/%s?start=%s", a.Bot.Me.Username, code)
			restoreBody = chatDetailBody(item, deepLink)
			restoreMarkup = detailKeyboard(code, state.BackCallback)
		}
	case state.BackCallback == "allsettings:chatsroot":
		restoreBody = chatsRootBody()
		restoreMarkup = chatsRootKeyboard()
	default:
		restoreBody = homeText()
		restoreMarkup = mainKeyboard(
			a.Store.GetActiveChatsCached(),
			state.HomePage,
			state.BackCallback,
			state.BackCallback != "allsettings:chats",
		)
	}
	if err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
		ChatID:             state.PanelChatID,
		MessageID:          state.PanelMessageID,
		Text:               restoreBody,
		ReplyMarkup:        restoreMarkup,
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	}); err != nil && !isMessageNotModified(err) {
		log.Printf("Could not restore parent panel after chat selection: %v", err)
	}

	if copyLink != "" {
		successText := "<i>✨ Chat added successfully. Your unique deeplink is below.</i>"
		if state.Action == "replace" {
			successText = "<i>✨ Destination updated successfully. The existing deeplink remains unchanged.</i>"
		}
		_, _ = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: state.PanelChatID,
			Text:   successText,
		})
		_, _ = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:             state.PanelChatID,
			Text:               copyLink,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
			ReplyMarkup: &InlineKeyboardMarkup{
				InlineKeyboard: [][]InlineKeyboardButton{{
					{Text: smallCapsLabel("Copy"), CopyText: &CopyTextButton{Text: copyLink}},
				}},
			},
		})
	} else if notice != "" {
		_, _ = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: state.PanelChatID,
			Text:   "<i>" + notice + "</i>",
		})
	}
}

func (a *App) handlePickerBack(ctx context.Context, msg *Message) {
	if msg.From == nil || !a.isOwner(msg.From.ID) {
		return
	}
	key := fmt.Sprintf("picker:%d", msg.From.ID)
	state := a.Store.FindUIState(ctx, key)
	if state == nil {
		return
	}
	_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
	a.Store.DeleteUIState(ctx, key)
	a.restorePickerPanel(ctx, state, "Chat selection cancelled.", "")
}

func (a *App) handleChatShared(ctx context.Context, msg *Message) {
	if msg == nil || msg.ChatShared == nil {
		return
	}
	a.processChatSelection(ctx, msg, msg.ChatShared.ChatID, msg.ChatShared.Title, msg.ChatShared.Username, "")
}

func (a *App) handlePickerText(ctx context.Context, msg *Message) bool {
	if msg == nil || msg.From == nil || !a.isOwner(msg.From.ID) {
		return false
	}
	state := a.Store.FindUIState(ctx, fmt.Sprintf("picker:%d", msg.From.ID))
	if state == nil {
		return false
	}
	chatID, username, err := chatPickerTarget(msg)
	if err != nil {
		_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
		_, _ = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: state.PanelChatID,
			Text:   "<i>Please send a forwarded chat, public Telegram chat link, @username, or chat ID.</i>",
		})
		return true
	}
	a.processChatSelection(ctx, msg, chatID, "", "", username)
	return true
}

func (a *App) processChatSelection(ctx context.Context, msg *Message, chatID int64, sharedTitle, sharedUsername, lookupUsername string) {
	if msg == nil || msg.From == nil || !a.isOwner(msg.From.ID) || msg.Chat == nil {
		return
	}
	key := fmt.Sprintf("picker:%d", msg.From.ID)
	state := a.Store.FindUIState(ctx, key)
	if state == nil {
		return
	}
	_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)

	var chat *Chat
	var member *ChatMember
	var chatErr, memberErr error
	if lookupUsername != "" {
		chat, chatErr = a.Bot.GetChat(ctx, lookupUsername)
		if chatErr == nil {
			chatID = chat.ID
			member, memberErr = a.Bot.GetChatMember(ctx, chatID, a.Bot.Me.ID)
		}
	} else {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			chat, chatErr = a.Bot.GetChat(ctx, chatID)
		}()
		go func() {
			defer wg.Done()
			member, memberErr = a.Bot.GetChatMember(ctx, chatID, a.Bot.Me.ID)
		}()
		wg.Wait()
	}

	if chatErr != nil || memberErr != nil {
		err := chatErr
		if err == nil {
			err = memberErr
		}
		a.Store.DeleteUIState(ctx, key)
		a.restorePickerPanel(ctx, state, fmt.Sprintf("Could not add the chat: %s", html.EscapeString(truncateRunes(err.Error(), 300))), "")
		return
	}
	if chat.Type != "channel" && chat.Type != "group" && chat.Type != "supergroup" {
		a.Store.DeleteUIState(ctx, key)
		a.restorePickerPanel(ctx, state, "Only channels, groups, and supergroups can be selected.", "")
		return
	}
	if member.Status != "administrator" && member.Status != "creator" {
		a.Store.DeleteUIState(ctx, key)
		a.restorePickerPanel(ctx, state, "Please make the bot an administrator in the selected chat and grant it permission to invite users.", "")
		return
	}
	if !member.CanInviteUsers && member.Status != "creator" {
		a.Store.DeleteUIState(ctx, key)
		a.restorePickerPanel(ctx, state, "Please grant the bot permission to invite users, then select the chat again.", "")
		return
	}

	title := chat.Title
	if title == "" {
		title = sharedTitle
	}
	if title == "" {
		title = strconv.FormatInt(chatID, 10)
	}
	var usernamePtr *string
	if chat.Username != "" {
		u := chat.Username
		usernamePtr = &u
	}
	isPrivate := chat.Username == ""

	var linkCode string
	if state.Action == "replace" {
		var target ChatDoc
		if err := a.Store.Chats.FindOne(ctx, bson.M{"code": state.TargetCode, "active": true}).Decode(&target); err != nil {
			a.Store.DeleteUIState(ctx, key)
			a.restorePickerPanel(ctx, state, "Could not add the chat: The chat selected for replacement could not be found.", "")
			return
		}
		var existing ChatDoc
		if err := a.Store.Chats.FindOne(ctx, bson.M{"chat_id": chatID, "active": true}).Decode(&existing); err == nil && existing.ID != target.ID {
			a.Store.DeleteUIState(ctx, key)
			exTitle := existing.Title
			if exTitle == "" {
				exTitle = strconv.FormatInt(chatID, 10)
			}
			a.restorePickerPanel(ctx, state, fmt.Sprintf("This chat has already been added: %s", html.EscapeString(exTitle)), "")
			return
		}

		// Revoke all active invites for the old chat before switching.
		cur, err := a.Store.Issued.Find(ctx, bson.M{"chat_id": target.ChatID, "revoked": false})
		if err == nil {
			var failedDetails []string
			for cur.Next(ctx) {
				var rec IssuedLink
				if err := cur.Decode(&rec); err != nil {
					continue
				}
				if !a.revokeRecord(ctx, &rec) {
					reason := rec.LastRevokeError
					if reason == "" {
						reason = "revocation failed"
					}
					failedDetails = append(failedDetails, fmt.Sprintf("%s: %s", rec.InviteLink, reason))
				} else {
					a.cancelExpiryTask(rec.ID.Hex())
					_, _ = a.Store.Issued.DeleteOne(ctx, bson.M{"_id": rec.ID})
				}
			}
			_ = cur.Close(ctx)
			if len(failedDetails) > 0 {
				a.Store.DeleteUIState(ctx, key)
				detail := truncateRunes(strings.Join(failedDetails, "; "), 500)
				a.restorePickerPanel(ctx, state, "Could not add the chat: "+html.EscapeString("Could not revoke every active invite for the old chat. No replacement was made. "+detail), "")
				return
			}
		}

		now := time.Now().UTC()
		if _, err := a.Store.Chats.UpdateOne(ctx, bson.M{"_id": target.ID}, bson.M{
			"$set": bson.M{
				"chat_id":     chatID,
				"title":       title,
				"username":    usernamePtr,
				"is_private":  isPrivate,
				"active":      true,
				"replaced_at": now,
			},
		}); err != nil {
			a.Store.DeleteUIState(ctx, key)
			a.restorePickerPanel(ctx, state, fmt.Sprintf("Could not add the chat: %s", html.EscapeString(truncateRunes(err.Error(), 300))), "")
			return
		}
		linkCode = target.Code
	} else {
		var existing ChatDoc
		if err := a.Store.Chats.FindOne(ctx, bson.M{"chat_id": chatID, "active": true}).Decode(&existing); err == nil {
			a.Store.DeleteUIState(ctx, key)
			exTitle := existing.Title
			if exTitle == "" {
				exTitle = strconv.FormatInt(chatID, 10)
			}
			a.restorePickerPanel(ctx, state, fmt.Sprintf("This chat has already been added: %s", html.EscapeString(exTitle)), "")
			return
		}
		code := randomDeepCode(25)
		_, err := a.Store.Chats.InsertOne(ctx, ChatDoc{
			ChatID:    chatID,
			Title:     title,
			Code:      code,
			Username:  usernamePtr,
			IsPrivate: isPrivate,
			Active:    true,
			CreatedAt: time.Now().UTC(),
		})
		if err != nil {
			a.Store.DeleteUIState(ctx, key)
			a.restorePickerPanel(ctx, state, fmt.Sprintf("Could not add the chat: %s", html.EscapeString(truncateRunes(err.Error(), 300))), "")
			return
		}
		linkCode = code
	}

	_ = a.Store.ReloadChatsCache(ctx)
	a.Store.DeleteUIState(ctx, key)
	deepLink := fmt.Sprintf("https://t.me/%s?start=%s", a.Bot.Me.Username, linkCode)
	a.restorePickerPanel(ctx, state, "", deepLink)
}

func (a *App) handleChatDetail(ctx context.Context, call *CallbackQuery, code string) {
	item, ok := a.Store.GetChatByCodeCached(code)
	if !ok {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Chat not found", true)
		return
	}
	deepLink := fmt.Sprintf("https://t.me/%s?start=%s", a.Bot.Me.Username, code)
	backCallback := "home"
	if state := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", call.Message.Chat.ID)); state != nil && state.BackCallback != "" {
		backCallback = state.BackCallback
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	a.editPanel(ctx, call.Message, chatDetailBody(item, deepLink), detailKeyboard(code, backCallback))
}

func (a *App) handleSettingsCallback(ctx context.Context, call *CallbackQuery) {
	a.clearOwnerPrompt(ctx, call.From.ID)
	chatID := call.Message.Chat.ID
	state := a.Store.FindUIState(ctx, fmt.Sprintf("settings:%d", chatID))
	homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", chatID))
	backCallback := ""
	if state != nil && state.SettingsRoot {
		backCallback = "allsettings:home"
	} else if homeState != nil {
		backCallback = "home"
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	a.showSettings(ctx, call.Message, backCallback)
}

func (a *App) handleCfgDefault(ctx context.Context, call *CallbackQuery) {
	_, _ = a.Store.Settings.DeleteOne(ctx, bson.M{"_id": "post"})
	a.Store.InvalidatePostConfig()
	chatID := call.Message.Chat.ID
	state := a.Store.FindUIState(ctx, fmt.Sprintf("settings:%d", chatID))
	homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", chatID))
	backCallback := ""
	if state != nil && state.SettingsRoot {
		backCallback = "allsettings:home"
	} else if homeState != nil {
		backCallback = "home"
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "✨ ✅ Successfully reset all to defaults", false)
	a.showSettings(ctx, call.Message, backCallback)
}

func (a *App) handleCfgPrompt(ctx context.Context, call *CallbackQuery, action string) {
	a.clearOwnerPrompt(ctx, call.From.ID)
	prompts := map[string]string{
		"media":   "<i>Send new media for the links post. Only GIF and picture are supported.</i>",
		"caption": "<i>Send new caption for the Link Post.</i>",
		"button":  "<i>Send new button text for the Link Post Button.</i>",
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	prompt, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID: call.Message.Chat.ID,
		Text:   prompts[action],
		ReplyMarkup: &InlineKeyboardMarkup{
			InlineKeyboard: [][]InlineKeyboardButton{
				{{Text: smallCapsLabel("Cancel"), CallbackData: "settings"}},
			},
		},
	})
	if err == nil {
		now := time.Now().UTC()
		a.Store.UpsertUIState(ctx, fmt.Sprintf("prompt:%d", call.From.ID), bson.M{
			"action":            action,
			"panel_chat_id":     call.Message.Chat.ID,
			"panel_message_id":  call.Message.MessageID,
			"prompt_message_id": prompt.MessageID,
			"updated_at":        now,
		})
	}
}

// --- Owner Interactive Input Handler ---

func (a *App) handleOwnerInput(ctx context.Context, msg *Message) {
	if msg.From == nil || !a.isOwner(msg.From.ID) {
		return
	}
	bKey := fmt.Sprintf("broadcast:%d", msg.From.ID)
	if bState := a.Store.FindUIState(ctx, bKey); bState != nil {
		a.broadcastMu.Lock()
		if cancel, ok := a.broadcastCancels[msg.From.ID]; ok {
			cancel()
			delete(a.broadcastCancels, msg.From.ID)
			delete(a.broadcastContexts, msg.From.ID)
		}
		a.broadcastMu.Unlock()
		a.Store.DeleteUIState(ctx, bKey)
		if bState.PromptMessageID != 0 {
			_ = a.Bot.DeleteMessage(ctx, bState.ChatID, bState.PromptMessageID)
		}
		msgCopy := *msg
		a.startBroadcastTask(&msgCopy, bState.ChatID, msg.From.ID, bState.Pin)
		_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
		return
	}

	pKey := fmt.Sprintf("prompt:%d", msg.From.ID)
	pending := a.Store.FindUIState(ctx, pKey)
	if pending == nil {
		return
	}
	action := pending.Action

	rejectInput := func(notice string) {
		_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
		prompt := notice
		switch {
		case strings.HasPrefix(action, "start_button_text_"):
			prompt += "\n\nSend button text (1–64 characters)."
		case strings.HasPrefix(action, "start_button_url_"):
			prompt += "\n\nSend a complete http:// or https:// URL."
		case action == "start_caption":
			prompt += "\n\nSend the new /start caption."
		case action == "start_media":
			prompt += "\n\nSend one photo or GIF."
		case action == "caption":
			prompt += "\n\nSend the new Link Post caption."
		case action == "button":
			prompt += "\n\nSend button text (1–64 characters)."
		case action == "media":
			prompt += "\n\nSend a photo or GIF."
		}
		if pending.PromptMessageID != 0 {
			_ = a.Bot.DeleteMessage(ctx, pending.PanelChatID, pending.PromptMessageID)
		}
		cancelCB := "settings"
		if strings.HasPrefix(action, "start_") {
			cancelCB = "startcfg:cancel"
		}
		retry, err := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: pending.PanelChatID,
			Text:   fmt.Sprintf("<i>%s</i>", html.EscapeString(prompt)),
			ReplyMarkup: &InlineKeyboardMarkup{
				InlineKeyboard: [][]InlineKeyboardButton{
					{{Text: smallCapsLabel("Cancel"), CallbackData: cancelCB}},
				},
			},
		})
		if err == nil {
			a.Store.UpsertUIState(ctx, pKey, bson.M{"prompt_message_id": retry.MessageID})
		}
	}

	if strings.HasPrefix(action, "start_button_text_") {
		textVal := strings.TrimSpace(msg.Text)
		if textVal == "" || len([]rune(textVal)) > 64 {
			rejectInput("Invalid button text.")
			return
		}
		idx := strings.TrimPrefix(action, "start_button_text_")
		a.Store.UpsertUIState(ctx, pKey, bson.M{
			"button_text": textVal,
			"action":      "start_button_url_" + idx,
		})
		_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
		if pending.PromptMessageID != 0 {
			_ = a.Bot.DeleteMessage(ctx, pending.PanelChatID, pending.PromptMessageID)
		}
		nextPrompt, err := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: pending.PanelChatID,
			Text:   fmt.Sprintf("<i>Now send the URL for Start Message Button %s.</i>", idx),
			ReplyMarkup: &InlineKeyboardMarkup{
				InlineKeyboard: [][]InlineKeyboardButton{
					{{Text: smallCapsLabel("Cancel"), CallbackData: "startcfg:cancel"}},
				},
			},
		})
		if err == nil {
			a.Store.UpsertUIState(ctx, pKey, bson.M{"prompt_message_id": nextPrompt.MessageID})
		}
		return
	}

	switch {
	case strings.HasPrefix(action, "start_button_url_"):
		idx := strings.TrimPrefix(action, "start_button_url_")
		rawURL := strings.TrimSpace(msg.Text)
		if !isValidHTTPURL(rawURL) {
			rejectInput("Invalid URL.")
			return
		}
		if pending.ButtonText == "" {
			rejectInput("Button text is missing. Cancel and start again.")
			return
		}
		_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$set": bson.M{
			fmt.Sprintf("button%s_text", idx): pending.ButtonText,
			fmt.Sprintf("button%s_url", idx):  rawURL,
		}}, options.Update().SetUpsert(true))
		a.Store.InvalidateStartConfig()

	case action == "start_caption":
		val := msg.Text
		if val == "" {
			val = msg.Caption
		}
		if val == "" {
			rejectInput("Please send text for the Start caption.")
			return
		}
		startCfg, _ := a.Store.GetStartConfig(ctx)
		limit := 4096
		if startCfg.MediaFileID != nil && *startCfg.MediaFileID != "" {
			limit = 1024
		}
		if telegramHTMLLength(val) > limit {
			rejectInput(fmt.Sprintf("Caption is too long. Telegram allows %d characters here.", limit))
			return
		}
		_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$set": bson.M{"text": val}}, options.Update().SetUpsert(true))
		a.Store.InvalidateStartConfig()

	case action == "start_media":
		var mediaType, fileID string
		if len(msg.Photo) > 0 {
			mediaType = "photo"
			fileID = msg.Photo[len(msg.Photo)-1].FileID
		} else if msg.Animation != nil {
			mediaType = "animation"
			fileID = msg.Animation.FileID
		} else {
			rejectInput("Please send a photo or GIF.")
			return
		}
		startCfg, _ := a.Store.GetStartConfig(ctx)
		curText := startCfg.Text
		if curText == "" {
			curText = renderStartText(startCfg, a.Bot.Me, msg.From)
		}
		if telegramHTMLLength(curText) > 1024 {
			rejectInput("Media not changed: shorten the Start caption to 1024 characters first.")
			return
		}
		_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$set": bson.M{
			"media_type":    mediaType,
			"media_file_id": fileID,
		}}, options.Update().SetUpsert(true))
		a.Store.InvalidateStartConfig()

	case action == "caption":
		val := msg.Text
		entities := msg.Entities
		if val == "" {
			val = msg.Caption
			entities = msg.CaptionEntities
		}
		if val == "" {
			rejectInput("Please send text for the caption.")
			return
		}
		cfgNow, _ := a.Store.GetPostConfig(ctx)
		limit := 4096
		if cfgNow.MediaFileID != nil && *cfgNow.MediaFileID != "" {
			limit = 1024
		}
		if telegramTextLength(val) > limit {
			rejectInput(fmt.Sprintf("Caption is too long. Telegram allows up to %d characters.", limit))
			return
		}
		_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": "post"}, bson.M{"$set": bson.M{
			"caption":          val,
			"caption_entities": rawEntitiesToBSON(entities),
		}}, options.Update().SetUpsert(true))
		a.Store.InvalidatePostConfig()

	case action == "button":
		if msg.Text == "" || len([]rune(msg.Text)) > 64 {
			rejectInput("Please send button text between 1 and 64 characters.")
			return
		}
		_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": "post"}, bson.M{"$set": bson.M{
			"button": msg.Text,
		}}, options.Update().SetUpsert(true))
		a.Store.InvalidatePostConfig()

	case action == "media":
		var mediaType, fileID string
		if len(msg.Photo) > 0 {
			mediaType = "photo"
			fileID = msg.Photo[len(msg.Photo)-1].FileID
		} else if msg.Animation != nil {
			mediaType = "animation"
			fileID = msg.Animation.FileID
		} else {
			rejectInput("Please send only a picture or GIF.")
			return
		}
		cfgNow, _ := a.Store.GetPostConfig(ctx)
		capText := cfgNow.Caption
		if capText == "" {
			capText = DefaultCaption
		}
		if telegramTextLength(capText) > 1024 {
			rejectInput("Media not changed: shorten the post caption to 1024 characters first.")
			return
		}
		_, _ = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": "post"}, bson.M{"$set": bson.M{
			"media_type":    mediaType,
			"media_file_id": fileID,
		}}, options.Update().SetUpsert(true))
		a.Store.InvalidatePostConfig()

	default:
		a.Store.DeleteUIState(ctx, pKey)
		return
	}

	a.clearOwnerPrompt(ctx, msg.From.ID)
	_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)

	if strings.HasPrefix(action, "start_") {
		cfg, _ := a.Store.GetStartConfig(ctx)
		var success string
		var markup *InlineKeyboardMarkup
		switch {
		case action == "start_caption":
			success = "<i>✨ Successfully Updated New Start Message Caption.</i>"
			markup = startSubmenuKeyboard("caption", cfg)
		case action == "start_media":
			success = "<i>✨ Start Message media added successfully.</i>"
			markup = startSubmenuKeyboard("media", cfg)
		case strings.HasPrefix(action, "start_button_url_"):
			idx := strings.TrimPrefix(action, "start_button_url_")
			success = fmt.Sprintf("<i>✨ Start Message Button %s added successfully.</i>\n\n%s", idx, startButtonsBody(cfg))
			markup = startButtonsKeyboard(cfg)
		default:
			success = startSettingsBody(cfg)
			markup = startSettingsKeyboard("")
		}
		if err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:      pending.PanelChatID,
			MessageID:   pending.PanelMessageID,
			Text:        success,
			ReplyMarkup: markup,
		}); err != nil && !isMessageNotModified(err) {
			log.Printf("Could not restore start settings panel: %v", err)
		}
	} else {
		if err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:      pending.PanelChatID,
			MessageID:   pending.PanelMessageID,
			Text:        "<b><i>LINKS POST</i></b>\n\n<i>Edit caption, media, and button using the buttons below:</i>",
			ReplyMarkup: settingsKeyboard(""),
		}); err != nil && !isMessageNotModified(err) {
			log.Printf("Could not restore settings panel: %v", err)
		}
	}
}

func (a *App) updateChatTitleFromService(ctx context.Context, msg *Message) {
	if msg.NewChatTitle == "" || msg.Chat == nil {
		return
	}
	res, err := a.Store.Chats.UpdateOne(
		ctx,
		bson.M{"chat_id": msg.Chat.ID, "active": true},
		bson.M{"$set": bson.M{"title": msg.NewChatTitle}},
	)
	if err == nil && res.ModifiedCount > 0 {
		_ = a.Store.ReloadChatsCache(ctx)
		a.refreshHomePanels(ctx)
	}
}

func (a *App) restorePendingExpiries(ctx context.Context) error {
	cur, err := a.Store.Issued.Find(ctx, bson.M{"revoked": false})
	if err != nil {
		return err
	}
	defer cur.Close(ctx)
	count := 0
	for cur.Next(ctx) {
		var rec IssuedLink
		if err := cur.Decode(&rec); err != nil {
			continue
		}
		a.scheduleExpiry(rec)
		count++
	}
	if err := cur.Err(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	log.Printf("Restored %d pending invite expiry tasks from MongoDB.", count)
	return nil
}
