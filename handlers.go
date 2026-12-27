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
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type App struct {
	Bot      *Bot
	Store    *Store
	OwnerIDs map[int64]bool
	RootCtx  context.Context

	expiryMu       sync.Mutex
	expiryCancels  map[string]context.CancelFunc
	expiryContexts map[string]context.Context
	pickerLocks    sync.Map
	ownerLocks     sync.Map
	ownerPanels    sync.Map

	broadcastMu       sync.Mutex
	broadcastCancels  map[int64]context.CancelFunc
	broadcastContexts map[int64]context.Context
	broadcastInputs   map[int64]int64
}

func NewApp(rootCtx context.Context, bot *Bot, store *Store, ownerIDs map[int64]bool) *App {
	return &App{
		Bot:               bot,
		Store:             store,
		OwnerIDs:          ownerIDs,
		RootCtx:           rootCtx,
		expiryCancels:     make(map[string]context.CancelFunc),
		expiryContexts:    make(map[string]context.Context),
		broadcastCancels:  make(map[int64]context.CancelFunc),
		broadcastContexts: make(map[int64]context.Context),
		broadcastInputs:   make(map[int64]int64),
	}
}

func (a *App) isOwner(userID int64) bool {
	return a.OwnerIDs[userID]
}

func (a *App) lockPicker(ownerID int64) func() {
	value, _ := a.pickerLocks.LoadOrStore(ownerID, &sync.Mutex{})
	lock := value.(*sync.Mutex)
	lock.Lock()
	return lock.Unlock
}

func randomRequestID() int64 {
	n, err := rand.Int(rand.Reader, big.NewInt(2_000_000_000))
	if err != nil {
		return time.Now().UnixNano()%2_000_000_000 + 1
	}
	return n.Int64() + 1
}

const (
	inviteLinkTTL             = 2 * time.Minute
	inviteRevokeRetryInterval = 30 * time.Second
	inviteRevokeMaxRetries    = 3
)

func telegramExpiryAfter(now time.Time, ttl time.Duration) time.Time {
	target := now.UTC().Add(ttl)
	unix := target.Unix()
	if target.Nanosecond() > 0 {
		unix++
	}
	return time.Unix(unix, 0).UTC()
}

func inviteExpiryFromTelegram(requested time.Time, invite *ChatInviteLink) time.Time {
	if invite != nil && invite.ExpireDate > 0 {
		return time.Unix(invite.ExpireDate, 0).UTC()
	}
	return requested.UTC()
}

func randomDeepCode(length int) (string, error) {
	if length < 3 {
		return "", fmt.Errorf("deeplink code length must be at least 3")
	}
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	var pool [64]byte
	pos := len(pool)
	out := make([]byte, length)
	for {
		mask := 0
		for i := 0; i < length; {
			if pos == len(pool) {
				if _, err := rand.Read(pool[:]); err != nil {
					return "", fmt.Errorf("generate secure deeplink code: %w", err)
				}
				pos = 0
			}
			index := int(pool[pos] & 63)
			pos++
			if index >= len(alphabet) {
				continue
			}
			out[i] = alphabet[index]
			mask |= 1 << (index / 26)
			i++
		}
		if mask == 7 {
			return string(out), nil
		}
	}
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

func (a *App) lockOwner(id int64) func() {
	value, _ := a.ownerLocks.LoadOrStore(id, &sync.Mutex{})
	lock := value.(*sync.Mutex)
	lock.Lock()
	return lock.Unlock
}

func (a *App) interruptOnCancel(u Update) {
	if u.Message == nil || !a.isOwner(u.actorID()) || !a.commandForMe(u.Message.Text) {
		return
	}
	if cmd, _, ok := parseCommand(u.Message.Text); ok && cmd == "/cancel" {
		a.interruptBroadcast(u.actorID())
	}
}

func (a *App) commandForMe(text string) bool {
	head := strings.TrimLeftFunc(text, unicode.IsSpace)
	if end := strings.IndexFunc(head, unicode.IsSpace); end >= 0 {
		head = head[:end]
	}
	_, target, addressed := strings.Cut(head, "@")
	return !addressed || (a.Bot.Me != nil && strings.EqualFold(target, a.Bot.Me.Username))
}

func (a *App) handleUpdate(u Update) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("Recovered panic while handling update %d: %v", u.UpdateID, r)
		}
	}()

	ctx, cancel := context.WithCancel(a.RootCtx)
	defer cancel()

	// Keep an owner's panel edits and state transitions in the same critical section.
	if id := u.actorID(); a.isOwner(id) {
		defer a.lockOwner(id)()
		ctx = context.WithValue(ctx, panelTrackerKey{}, a.ownerTracker(id))
	}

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
	}
}

func (a *App) handleMessage(ctx context.Context, msg *Message) {
	if msg == nil || msg.Chat == nil {
		return
	}
	if msg.NewChatTitle != "" {
		a.updateChatTitleFromService(ctx, msg)
		return
	}
	if msg.ChatShared != nil {
		a.handleChatShared(ctx, msg)
		return
	}
	if msg.Text == pickerBackText {
		a.handlePickerBack(ctx, msg)
		return
	}
	if cmd, arg, ok := parseCommand(msg.Text); ok {
		if !a.commandForMe(msg.Text) {
			return
		}
		switch cmd {
		case "/start":
			a.handleStart(ctx, msg, arg)
		case "/broadcast":
			a.beginBroadcast(ctx, msg, false)
		case "/pbroadcast":
			a.beginBroadcast(ctx, msg, true)
		case "/owner", "/admin", "/settings", "/setttings":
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
	if msg == nil || msg.From == nil || msg.Chat == nil {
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
			response, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
				ChatID: msg.Chat.ID,
				Text:   "<i>This link is invalid or no longer available.</i>",
			})
			if sendErr == nil && !owner {
				a.rememberPublicStart(ctx, msg, response)
			}
			if sendErr == nil && owner {
				a.trackOwnerPrompt(ctx, msg.From.ID, msg.Chat.ID, response.MessageID)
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

func (a *App) rememberPublicStart(ctx context.Context, msg *Message, sent ...*Message) {
	if msg.Chat.Type != "private" || a.Store.UIState == nil {
		return
	}
	var ids []int64
	for _, m := range sent {
		if m != nil && m.MessageID > 0 {
			ids = append(ids, m.MessageID)
		}
	}
	if len(ids) == 0 {
		return
	}
	var previous UIStateDoc
	err := a.Store.UIState.FindOneAndReplace(ctx, bson.M{"_id": fmt.Sprintf("public:%d", msg.Chat.ID)}, bson.M{
		"panel_chat_id":            msg.Chat.ID,
		"extra_prompt_message_ids": ids,
	}, options.FindOneAndReplace().SetUpsert(true)).Decode(&previous)
	if err == nil || errors.Is(err, mongo.ErrNoDocuments) {
		previous.PanelChatID = msg.Chat.ID
		previous.PromptMessageID = msg.MessageID
		a.deletePromptMessages(ctx, &previous)
	}
}

func (a *App) sendStartPage(ctx context.Context, msg *Message) bool {
	protectContent := msg.From != nil && !a.isOwner(msg.From.ID)
	cfg, err := a.Store.GetStartConfig(ctx)
	if err != nil {
		log.Printf("Failed to load start config: %v", err)
	}
	if err != nil || !cfg.IsEnabled() {
		response, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:         msg.Chat.ID,
			Text:           "<i>This page is currently unavailable.</i>",
			ProtectContent: protectContent,
		})
		if sendErr == nil && protectContent {
			a.rememberPublicStart(ctx, msg, response)
		}
		if sendErr == nil && msg.From != nil && a.isOwner(msg.From.ID) && response != nil {
			a.trackOwnerPrompt(ctx, msg.From.ID, msg.Chat.ID, response.MessageID)
		}
		return sendErr == nil
	}

	body, entities, length := startContent(cfg, a.Bot.Me, msg.From)
	markup := startConfigKeyboard(cfg)
	mediaID := ""
	mediaType := ""
	if cfg.MediaFileID != nil {
		mediaID = *cfg.MediaFileID
	}
	if cfg.MediaType != nil {
		mediaType = *cfg.MediaType
	}

	var panelMessage *Message
	var companionMediaMessage *Message
	var sendErr error
	if mediaID != "" && mediaType == "photo" && length <= 1024 {
		panelMessage, sendErr = a.Bot.SendPhoto(ctx, SendMediaParams{
			ChatID:          msg.Chat.ID,
			Photo:           mediaID,
			Caption:         body,
			CaptionEntities: entities,
			ReplyMarkup:     markup,
			ProtectContent:  protectContent,
		})
	} else if mediaID != "" && mediaType == "animation" && length <= 1024 {
		panelMessage, sendErr = a.Bot.SendAnimation(ctx, SendMediaParams{
			ChatID:          msg.Chat.ID,
			Animation:       mediaID,
			Caption:         body,
			CaptionEntities: entities,
			ReplyMarkup:     markup,
			ProtectContent:  protectContent,
		})
	} else {
		if mediaID != "" && mediaType == "photo" {
			companionMediaMessage, sendErr = a.Bot.SendPhoto(ctx, SendMediaParams{
				ChatID:         msg.Chat.ID,
				Photo:          mediaID,
				ProtectContent: protectContent,
			})
		} else if mediaID != "" && mediaType == "animation" {
			companionMediaMessage, sendErr = a.Bot.SendAnimation(ctx, SendMediaParams{
				ChatID:         msg.Chat.ID,
				Animation:      mediaID,
				ProtectContent: protectContent,
			})
		}
		if sendErr == nil {
			panelMessage, sendErr = a.Bot.SendMessage(ctx, SendMessageParams{
				ChatID:             msg.Chat.ID,
				Text:               body,
				Entities:           entities,
				ReplyMarkup:        markup,
				LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
				ProtectContent:     protectContent,
			})
		}
	}

	if isBadRequest(sendErr) && mediaID != "" && companionMediaMessage == nil {
		log.Printf("Could not send configured Start page; using text fallback: %v", sendErr)
		panelMessage, sendErr = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:             msg.Chat.ID,
			Text:               body,
			Entities:           entities,
			ReplyMarkup:        markup,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
			ProtectContent:     protectContent,
		})
	}
	if sendErr != nil || panelMessage == nil {
		return false
	}
	if protectContent {
		a.rememberPublicStart(ctx, msg, panelMessage, companionMediaMessage)
	}
	if msg.From != nil && a.isOwner(msg.From.ID) {
		var extraMessageIDs []int64
		if companionMediaMessage != nil && companionMediaMessage.MessageID != 0 {
			extraMessageIDs = append(extraMessageIDs, companionMediaMessage.MessageID)
		}
		a.Store.UpsertUIState(ctx, fmt.Sprintf("start:%d", msg.From.ID), bson.M{
			"message_id":               panelMessage.MessageID,
			"panel_chat_id":            msg.Chat.ID,
			"extra_prompt_message_ids": extraMessageIDs,
		})
	}
	return true
}

func (a *App) sendFreshLink(ctx context.Context, msg *Message, chatDoc ChatDoc) bool {
	protectContent := msg.From != nil && !a.isOwner(msg.From.ID)
	cfg, err := a.Store.GetPostConfig(ctx)
	if err != nil {
		cfg = defaultPostConfig()
	}

	// Telegram stores invite expiry at whole-second precision. Round up so the
	// invite is never revoked before its full two-minute lifetime has elapsed.
	expiresAt := telegramExpiryAfter(time.Now().UTC(), inviteLinkTTL)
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

	// Hot path uses cached privacy. Refresh only if Telegram explicitly rejects it.
	invite, err := a.Bot.CreateChatInviteLink(ctx, makeParams(chatDoc.IsPrivate))
	if err != nil && isBadRequest(err) {
		if liveChat, getErr := a.Bot.GetChat(ctx, chatDoc.ChatID); getErr == nil {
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

	if err == nil {
		expiresAt = inviteExpiryFromTelegram(expiresAt, invite)
	}
	if err != nil {
		log.Printf("Invite creation failed for chat %d: %v", chatDoc.ChatID, err)
		errText := "<i>Something went wrong while creating your link. Please try again later.</i>"
		if isBadRequest(err) || isForbidden(err) {
			errText = "<i>I couldn't create or send the invite. Please check that I'm an administrator with permission to invite users in that chat.</i>"
		}
		response, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:         msg.Chat.ID,
			Text:           errText,
			ProtectContent: protectContent,
		})
		if sendErr == nil && protectContent {
			a.rememberPublicStart(ctx, msg, response)
		}
		if sendErr == nil && msg.From != nil && a.isOwner(msg.From.ID) && response != nil {
			a.trackOwnerPrompt(ctx, msg.From.ID, msg.Chat.ID, response.MessageID)
		}
		return sendErr == nil
	}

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
	insertResult := make(chan error, 1)
	go func(rec IssuedLink) {
		dbCtx, dbCancel := context.WithTimeout(a.RootCtx, 10*time.Second)
		defer dbCancel()
		_, insertErr := a.Store.Issued.InsertOne(dbCtx, rec)
		insertResult <- insertErr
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
	captionLength := telegramTextLength(caption)
	if parseMode == "HTML" {
		captionLength = telegramHTMLLength(caption)
	}

	mediaID := ""
	mediaType := ""
	if cfg.MediaFileID != nil {
		mediaID = *cfg.MediaFileID
	}
	if cfg.MediaType != nil {
		mediaType = *cfg.MediaType
	}
	replyToStart := &ReplyParameters{MessageID: msg.MessageID}
	var delivered []*Message
	var postMessage *Message
	var sendErr error

	if mediaID != "" && (mediaType == "photo" || mediaType == "animation") && captionLength > 1024 {
		var mediaMessage *Message
		if mediaType == "photo" {
			mediaMessage, sendErr = a.Bot.SendPhoto(ctx, SendMediaParams{
				ChatID:          msg.Chat.ID,
				Photo:           mediaID,
				ReplyParameters: replyToStart,
				ProtectContent:  protectContent,
			})
		} else {
			mediaMessage, sendErr = a.Bot.SendAnimation(ctx, SendMediaParams{
				ChatID:          msg.Chat.ID,
				Animation:       mediaID,
				ReplyParameters: replyToStart,
				ProtectContent:  protectContent,
			})
		}
		if sendErr == nil && mediaMessage != nil {
			delivered = append(delivered, mediaMessage)
			postMessage, sendErr = a.Bot.SendMessage(ctx, SendMessageParams{
				ChatID:             msg.Chat.ID,
				Text:               caption,
				ParseMode:          parseMode,
				Entities:           entities,
				ReplyMarkup:        markup,
				ReplyParameters:    replyToStart,
				LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
				ProtectContent:     protectContent,
			})
		}
	} else if mediaID != "" && mediaType == "photo" {
		postMessage, sendErr = a.Bot.SendPhoto(ctx, SendMediaParams{
			ChatID:          msg.Chat.ID,
			Photo:           mediaID,
			Caption:         caption,
			ParseMode:       parseMode,
			CaptionEntities: entities,
			ReplyMarkup:     markup,
			ReplyParameters: replyToStart,
			ProtectContent:  protectContent,
		})
	} else if mediaID != "" && mediaType == "animation" {
		postMessage, sendErr = a.Bot.SendAnimation(ctx, SendMediaParams{
			ChatID:          msg.Chat.ID,
			Animation:       mediaID,
			Caption:         caption,
			ParseMode:       parseMode,
			CaptionEntities: entities,
			ReplyMarkup:     markup,
			ReplyParameters: replyToStart,
			ProtectContent:  protectContent,
		})
	} else {
		postMessage, sendErr = a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:             msg.Chat.ID,
			Text:               caption,
			ParseMode:          parseMode,
			Entities:           entities,
			ReplyMarkup:        markup,
			ReplyParameters:    replyToStart,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
			ProtectContent:     protectContent,
		})
	}
	if postMessage != nil {
		delivered = append(delivered, postMessage)
	}

	if sendErr != nil {
		log.Printf("Link-post delivery failed for chat %d: %v", chatDoc.ChatID, sendErr)
		for _, deliveredMessage := range delivered {
			_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, deliveredMessage.MessageID)
		}

		// Keep every created invite under expiry management even when delivery
		// fails. Never discard its checkpoint merely because an immediate
		// revoke request failed or the initial MongoDB write had an ambiguous
		// outcome.
		insertErr := <-insertResult
		if insertErr != nil {
			log.Printf("Initial invite checkpoint failed for chat %d: %v; retrying idempotently", chatDoc.ChatID, insertErr)
			persistCtx, persistCancel := context.WithTimeout(a.RootCtx, 10*time.Second)
			_, persistErr := a.Store.Issued.ReplaceOne(
				persistCtx,
				bson.M{"_id": record.ID},
				record,
				options.Replace().SetUpsert(true),
			)
			persistCancel()
			if persistErr != nil {
				log.Printf("Could not persist failed-delivery invite checkpoint for chat %d: %v", chatDoc.ChatID, persistErr)
				revokeErr := a.Bot.RevokeChatInviteLink(ctx, chatDoc.ChatID, invite.InviteLink)
				if revokeErr != nil && !inviteAlreadyInactive(revokeErr) {
					log.Printf("CRITICAL: could not persist or revoke undelivered invite for chat %d (invite %s): %v", chatDoc.ChatID, invite.InviteLink, revokeErr)
					details := fmt.Sprintf(
						"<i>⚠️ An undelivered invite could not be safely tracked or revoked.\n\nChat: %s\nInvite: <code>%s</code>\nError: <code>%s</code></i>",
						html.EscapeString(chatTitle),
						html.EscapeString(invite.InviteLink),
						html.EscapeString(revokeErr.Error()),
					)
					notifyCtx, notifyCancel := context.WithCancel(a.RootCtx)
					for ownerID := range a.OwnerIDs {
						if _, notifyErr := a.Bot.SendMessage(notifyCtx, SendMessageParams{
							ChatID: ownerID,
							Text:   details,
						}); notifyErr != nil {
							log.Printf("Could not notify owner %d about untracked invite %s: %v", ownerID, invite.InviteLink, notifyErr)
						}
					}
					notifyCancel()
				}
			} else {
				a.scheduleExpiry(record)
			}
		} else {
			a.scheduleExpiry(record)
		}

		errText := "<i>Something went wrong while creating your link. Please try again later.</i>"
		if isBadRequest(sendErr) || isForbidden(sendErr) {
			errText = "<i>I couldn't create or send the invite. Please check that I'm an administrator with permission to invite users in that chat.</i>"
		}
		response, promptErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:         msg.Chat.ID,
			Text:           errText,
			ProtectContent: protectContent,
		})
		if promptErr == nil && protectContent {
			a.rememberPublicStart(ctx, msg, response)
		}
		if promptErr == nil && msg.From != nil && a.isOwner(msg.From.ID) && response != nil {
			a.trackOwnerPrompt(ctx, msg.From.ID, msg.Chat.ID, response.MessageID)
		}
		return promptErr == nil
	}

	if insertErr := <-insertResult; insertErr != nil {
		log.Printf("Failed to persist issued invite record for chat %d: %v", chatDoc.ChatID, insertErr)
		_ = a.Bot.RevokeChatInviteLink(ctx, chatDoc.ChatID, invite.InviteLink)
		for _, deliveredMessage := range delivered {
			_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, deliveredMessage.MessageID)
		}
		response, promptErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID:         msg.Chat.ID,
			Text:           "<i>Something went wrong while saving your invite. The link has been revoked. Please try again.</i>",
			ProtectContent: protectContent,
		})
		if promptErr == nil && protectContent {
			a.rememberPublicStart(ctx, msg, response)
		}
		if promptErr == nil && msg.From != nil && a.isOwner(msg.From.ID) && response != nil {
			a.trackOwnerPrompt(ctx, msg.From.ID, msg.Chat.ID, response.MessageID)
		}
		return promptErr == nil
	}
	a.scheduleExpiry(record)

	if protectContent {
		a.rememberPublicStart(ctx, msg, delivered...)
	}
	if msg.From != nil && a.isOwner(msg.From.ID) && postMessage != nil {
		var extraMessageIDs []int64
		for _, deliveredMessage := range delivered {
			if deliveredMessage != nil && deliveredMessage.MessageID != 0 && deliveredMessage.MessageID != postMessage.MessageID {
				extraMessageIDs = append(extraMessageIDs, deliveredMessage.MessageID)
			}
		}
		a.Store.UpsertUIState(ctx, fmt.Sprintf("start:%d", msg.From.ID), bson.M{
			"message_id":               postMessage.MessageID,
			"panel_chat_id":            msg.Chat.ID,
			"extra_prompt_message_ids": extraMessageIDs,
		})
	}

	// Refresh chat privacy only after a user requests a link, never on an idle timer.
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
			result, err := a.Store.Chats.UpdateOne(ctx, bson.M{"_id": id}, bson.M{
				"$set": bson.M{
					"title":      t,
					"username":   u,
					"is_private": priv,
				},
			})
			if err != nil {
				log.Printf("Could not persist updated metadata for chat %d: %v", id, err)
				return
			}
			if result.ModifiedCount > 0 && t != doc.Title {
				a.refreshHomePanels(a.RootCtx)
			}
		}(doc.ID, title, unamePtr, livePrivate)
	}
}

func (a *App) syncSingleChatMeta(doc ChatDoc) {
	ctx, cancel := context.WithCancel(a.RootCtx)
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

func inviteAlreadyInactive(err error) bool {
	if !isBadRequest(err) {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "invite link is already revoked") ||
		strings.Contains(lower, "invite link has already been revoked") ||
		strings.Contains(lower, "invite link has expired") ||
		strings.Contains(lower, "invite link is expired")
}

func (a *App) revokeRecord(ctx context.Context, rec *IssuedLink) bool {
	err := a.Bot.RevokeChatInviteLink(ctx, rec.ChatID, rec.InviteLink)
	if err != nil {
		if !inviteAlreadyInactive(err) {
			rec.LastRevokeError = err.Error()
			log.Printf("Telegram invite revoke failed for chat %d: %v", rec.ChatID, err)
			return false
		}
		log.Printf("Invite is already inactive: %v", err)
	}
	now := time.Now().UTC()
	if _, updateErr := a.Store.Issued.UpdateOne(ctx, bson.M{"_id": rec.ID}, bson.M{
		"$set":   bson.M{"revoked": true, "revoked_at": now},
		"$unset": bson.M{"next_revoke_at": "", "last_revoke_error": ""},
	}); updateErr != nil {
		rec.LastRevokeError = fmt.Sprintf("Telegram revoke succeeded but the database could not record it: %v", updateErr)
		log.Printf("Could not persist revoked invite for chat %d: %v", rec.ChatID, updateErr)
		return false
	}
	return true
}

func (a *App) cancelExpiryTask(key string) {
	a.expiryMu.Lock()
	if cancel, ok := a.expiryCancels[key]; ok {
		cancel()
		delete(a.expiryCancels, key)
	}
	if a.expiryContexts != nil {
		delete(a.expiryContexts, key)
	}
	a.expiryMu.Unlock()
}

func (a *App) scheduleExpiry(rec IssuedLink) {
	key := rec.ID.Hex()
	taskCtx, cancel := context.WithCancel(a.RootCtx)
	a.expiryMu.Lock()
	if a.expiryCancels == nil {
		a.expiryCancels = make(map[string]context.CancelFunc)
	}
	if a.expiryContexts == nil {
		a.expiryContexts = make(map[string]context.Context)
	}
	if old, ok := a.expiryCancels[key]; ok {
		old()
	}
	a.expiryCancels[key] = cancel
	a.expiryContexts[key] = taskCtx
	a.expiryMu.Unlock()

	go a.expireOneLink(taskCtx, key, rec)
}

func (a *App) scheduleRevokeReportRetry(rec IssuedLink) {
	next := time.Now().UTC().Add(inviteRevokeRetryInterval)
	ctx, cancel := context.WithTimeout(a.RootCtx, 10*time.Second)
	result, err := a.Store.Issued.UpdateOne(ctx, bson.M{"_id": rec.ID, "revoked": false}, bson.M{
		"$set": bson.M{"next_revoke_at": next},
	})
	cancel()
	if err != nil {
		log.Printf("Could not persist invite revoke report retry for chat %d: %v", rec.ChatID, err)
		return
	}
	if result.MatchedCount == 0 {
		return
	}
	rec.NextRevokeAt = &next
	a.scheduleExpiry(rec)
}

func (a *App) expireOneLink(taskCtx context.Context, key string, rec IssuedLink) {
	defer func() {
		a.expiryMu.Lock()
		if current, ok := a.expiryContexts[key]; ok && current == taskCtx {
			delete(a.expiryCancels, key)
			delete(a.expiryContexts, key)
		}
		a.expiryMu.Unlock()
	}()

	// Resume from the persisted retry deadline after a process restart.
	waitUntil := rec.ExpiresAt.UTC()
	if rec.NextRevokeAt != nil && rec.NextRevokeAt.After(waitUntil) {
		waitUntil = rec.NextRevokeAt.UTC()
	}
	if delay := time.Until(waitUntil); delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-taskCtx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}

	lastError := rec.LastRevokeError
	totalAttempts := 1 + inviteRevokeMaxRetries
	for rec.RevokeAttempts < totalAttempts {
		if taskCtx.Err() != nil {
			return
		}
		latest := rec
		revokeCtx := withFloodWaitHandler(taskCtx, func(_ string, seconds int, received time.Time) error {
			next := retryDeadline(received, seconds)
			_, err := a.Store.Issued.UpdateOne(taskCtx, bson.M{"_id": rec.ID}, bson.M{
				"$set": bson.M{"next_revoke_at": next},
			})
			return err
		})
		if latest.Revoked || a.revokeRecord(revokeCtx, &latest) {
			_, _ = a.Store.Issued.DeleteOne(taskCtx, bson.M{"_id": rec.ID})
			return
		}
		if latest.LastRevokeError != "" {
			lastError = latest.LastRevokeError
		} else {
			lastError = "Telegram did not confirm revocation; no API error text was returned."
		}

		rec.RevokeAttempts++
		rec.LastRevokeError = lastError
		update := bson.M{"$set": bson.M{
			"revoke_attempts":   rec.RevokeAttempts,
			"last_revoke_error": lastError,
		}}
		if rec.RevokeAttempts < totalAttempts {
			next := time.Now().UTC().Add(inviteRevokeRetryInterval)
			rec.NextRevokeAt = &next
			update["$set"].(bson.M)["next_revoke_at"] = next
		} else {
			rec.NextRevokeAt = nil
			update["$unset"] = bson.M{"next_revoke_at": ""}
		}
		if _, persistErr := a.Store.Issued.UpdateOne(taskCtx, bson.M{"_id": rec.ID, "revoked": false}, update); persistErr != nil {
			log.Printf("Could not persist invite revoke retry checkpoint for chat %d: %v", rec.ChatID, persistErr)
			return
		}

		if rec.RevokeAttempts < totalAttempts {
			delay := time.Until(*rec.NextRevokeAt)
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-taskCtx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
		}
	}

	title := rec.ChatTitle
	if title == "" {
		title = strconv.FormatInt(rec.ChatID, 10)
	}
	details := fmt.Sprintf(
		"<i>⚠️ <b>INVITE REVOKE FAILED</b>\n\n"+
			"<b>Chat:</b> %s\n"+
			"<b>Chat ID:</b> <code>%d</code>\n"+
			"<b>Invite:</b> <code>%s</code>\n"+
			"<b>Error:</b> <code>%s</code>\n"+
			"<b>Attempts:</b> 1 initial + %d retries</i>",
		html.EscapeString(title),
		rec.ChatID,
		html.EscapeString(rec.InviteLink),
		html.EscapeString(lastError),
		inviteRevokeMaxRetries,
	)
	notifyCtx, cancel := context.WithCancel(taskCtx)
	notified := make(map[int64]struct{}, len(rec.NotifiedOwnerIDs))
	for _, ownerID := range rec.NotifiedOwnerIDs {
		notified[ownerID] = struct{}{}
	}
	review := false
	for ownerID := range a.OwnerIDs {
		if _, alreadyNotified := notified[ownerID]; alreadyNotified {
			continue
		}
		// Claim each report before sending. A crash or an ambiguous response
		// leaves this owner marked for review instead of sending a duplicate.
		claim := func() error {
			result, err := a.Store.Issued.UpdateOne(notifyCtx, bson.M{
				"_id":                rec.ID,
				"notified_owner_ids": bson.M{"$ne": ownerID},
				"report_in_flight":   bson.M{"$ne": ownerID},
			}, bson.M{"$addToSet": bson.M{"report_in_flight": ownerID}})
			if err == nil && result.MatchedCount == 0 {
				return fmt.Errorf("report for owner %d already claimed or delivered", ownerID)
			}
			return err
		}
		if err := claim(); err != nil {
			log.Printf("Invite report needs review: %v", err)
			review = true
			continue
		}
		reportCtx := withFloodWaitHandler(notifyCtx, func(_ string, seconds int, received time.Time) error {
			_, err := a.Store.Issued.UpdateOne(notifyCtx, bson.M{"_id": rec.ID}, bson.M{
				"$pull": bson.M{"report_in_flight": ownerID},
				"$set":  bson.M{"next_revoke_at": retryDeadline(received, seconds)},
			})
			return err
		})
		reportCtx = context.WithValue(reportCtx, beforeRetryKey{}, claim)
		if _, err := a.Bot.SendMessage(reportCtx, SendMessageParams{
			ChatID: ownerID,
			Text:   details,
		}); err != nil {
			log.Printf("Could not notify owner %d about failed invite revoke: %v", ownerID, err)
			if broadcastRequestDefinitelyRejected(err) {
				_, _ = a.Store.Issued.UpdateOne(notifyCtx, bson.M{"_id": rec.ID}, bson.M{"$pull": bson.M{"report_in_flight": ownerID}})
			} else {
				review = true
			}
			continue
		}
		if _, err := a.Store.Issued.UpdateOne(notifyCtx, bson.M{"_id": rec.ID}, bson.M{
			"$addToSet": bson.M{"notified_owner_ids": ownerID},
			"$pull":     bson.M{"report_in_flight": ownerID},
		}); err != nil {
			log.Printf("Could not persist invite revoke report delivery for owner %d: %v", ownerID, err)
			review = true
			continue
		}
		notified[ownerID] = struct{}{}
		rec.NotifiedOwnerIDs = append(rec.NotifiedOwnerIDs, ownerID)
	}
	cancel()

	allOwnersNotified := len(a.OwnerIDs) > 0
	for ownerID := range a.OwnerIDs {
		if _, ok := notified[ownerID]; !ok {
			allOwnersNotified = false
			break
		}
	}
	if review {
		return
	}
	if !allOwnersNotified {
		a.scheduleRevokeReportRetry(rec)
		return
	}

	deleteCtx, deleteCancel := context.WithTimeout(a.RootCtx, 10*time.Second)
	if _, err := a.Store.Issued.DeleteOne(deleteCtx, bson.M{"_id": rec.ID}); err != nil {
		log.Printf("Could not delete invite record after owner report delivery for chat %d: %v", rec.ChatID, err)
		a.scheduleRevokeReportRetry(rec)
	}
	deleteCancel()
}

// --- Owner UI Panel Helpers ---

func (a *App) deletePromptMessages(ctx context.Context, pending *UIStateDoc) {
	if pending == nil || pending.PanelChatID == 0 {
		return
	}
	seen := make(map[int64]struct{}, 1+len(pending.ExtraPromptMessageIDs))
	messageIDs := make([]int64, 0, 1+len(pending.ExtraPromptMessageIDs))
	if pending.PromptMessageID != 0 {
		messageIDs = append(messageIDs, pending.PromptMessageID)
	}
	messageIDs = append(messageIDs, pending.ExtraPromptMessageIDs...)
	for _, messageID := range messageIDs {
		if messageID == 0 {
			continue
		}
		if _, exists := seen[messageID]; exists {
			continue
		}
		seen[messageID] = struct{}{}
		_ = a.Bot.DeleteMessage(ctx, pending.PanelChatID, messageID)
	}
}

func (a *App) trackOwnerPrompt(ctx context.Context, ownerID, chatID, messageID int64) {
	if ownerID <= 0 || chatID == 0 || messageID == 0 {
		return
	}
	a.Store.TrackUIStatePrompt(ctx, fmt.Sprintf("result_prompt:%d", ownerID), chatID, messageID)
}

func (a *App) clearOwnerPrompt(ctx context.Context, ownerID int64) {
	for _, prefix := range []string{"prompt:", "result_prompt:"} {
		var pending UIStateDoc
		key := prefix + strconv.FormatInt(ownerID, 10)
		if err := a.Store.UIState.FindOneAndDelete(ctx, bson.M{"_id": key}).Decode(&pending); err == nil {
			a.deletePromptMessages(ctx, &pending)
		}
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
		fmt.Sprintf("start:%d", ownerID),
		fmt.Sprintf("result_prompt:%d", ownerID),
	}
	loaded := a.Store.FindUIStates(ctx, keys)
	cleanup := &ownerUICleanup{States: loaded}
	for _, key := range keys {
		if _, ok := cleanup.States[key]; !ok {
			cleanup.States[key] = nil
		}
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
			for _, messageID := range state.ExtraPromptMessageIDs {
				addPrompt(ownerMessageRef{ChatID: state.PanelChatID, MessageID: messageID})
			}
		case 4:
			addPrompt(ownerMessageRef{ChatID: state.PanelChatID, MessageID: state.PromptMessageID})
			for _, messageID := range state.ExtraPromptMessageIDs {
				addPrompt(ownerMessageRef{ChatID: state.PanelChatID, MessageID: messageID})
			}
		case 5:
			addPanel(ownerMessageRef{ChatID: state.PanelChatID, MessageID: state.MessageID})
			for _, messageID := range state.ExtraPromptMessageIDs {
				addPrompt(ownerMessageRef{ChatID: state.PanelChatID, MessageID: messageID})
			}
		case 6:
			addPrompt(ownerMessageRef{ChatID: state.PanelChatID, MessageID: state.PromptMessageID})
			for _, messageID := range state.ExtraPromptMessageIDs {
				addPrompt(ownerMessageRef{ChatID: state.PanelChatID, MessageID: messageID})
			}
		}
	}
	return cleanup
}

func sameOwnerUIState(before, current *UIStateDoc) bool {
	if before == nil || current == nil {
		return false
	}
	return (before.PanelMessageID != 0 && before.PanelMessageID == current.PanelMessageID && before.Action == current.Action) ||
		(before.MessageID != 0 && current.MessageID == before.MessageID) ||
		(before.PromptMessageID != 0 && current.PromptMessageID == before.PromptMessageID)
}

func (a *App) finishOwnerCommandAfterResponse(ctx context.Context, msg *Message, cleanup *ownerUICleanup, keepPanel ownerMessageRef) {
	if cleanup != nil {
		if tracker, _ := ctx.Value(panelTrackerKey{}).(*panelTracker); tracker != nil && (keepPanel.MessageID == 0 || tracker.messageID != keepPanel.MessageID) {
			*tracker = panelTracker{chatID: msg.Chat.ID}
		}
		if cleanup.HasPicker {
			a.closeReplyKeyboard(ctx, msg.Chat.ID)
		}
		var wg sync.WaitGroup
		seen := make(map[ownerMessageRef]bool)
		deleteMessage := func(ref ownerMessageRef) {
			if ref.MessageID == 0 || ref == keepPanel || seen[ref] {
				return
			}
			seen[ref] = true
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
		deleteMessage(ownerMessageRef{ChatID: msg.Chat.ID, MessageID: msg.MessageID})
		wg.Wait()

		for key, before := range cleanup.States {
			if before == nil {
				continue
			}
			if strings.HasPrefix(key, "result_prompt:") {
				_, _ = a.Store.UIState.UpdateOne(ctx, bson.M{"_id": key}, bson.M{
					"$pull": bson.M{"extra_prompt_message_ids": bson.M{"$in": append(before.ExtraPromptMessageIDs, before.PromptMessageID)}},
				})
			}
			current := a.Store.FindUIState(ctx, key)
			if sameOwnerUIState(before, current) {
				a.Store.DeleteUIState(ctx, key)
			}
		}
	} else if msg != nil && msg.Chat != nil {
		_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
	}
}

func (a *App) editPanel(ctx context.Context, msg *Message, body string, markup *InlineKeyboardMarkup) bool {
	if msg == nil || msg.Chat == nil {
		return false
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
		return false
	}
	return true
}

func (a *App) showStartSettings(ctx context.Context, msg *Message, backCallback string) bool {
	if msg == nil || msg.Chat == nil {
		return false
	}
	cfg, _ := a.Store.GetStartConfig(ctx)
	if !a.editPanel(ctx, msg, startSettingsBody(cfg), startSettingsKeyboard(backCallback, cfg)) {
		return false
	}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("settings:%d", msg.Chat.ID), bson.M{
		"message_id":    msg.MessageID,
		"settings_root": backCallback == "allsettings:home",
	})
	a.Store.DeleteUIState(ctx, fmt.Sprintf("home:%d", msg.Chat.ID))
	return true
}

func (a *App) showSettings(ctx context.Context, msg *Message, backCallback string) bool {
	if msg == nil || msg.Chat == nil {
		return false
	}
	body := "<b><u>Lɪɴᴋꜱ ᴘᴏꜱᴛ</u></b>\n\n<i>Customize the caption, media, and button for generated invite posts.</i>"
	if !a.editPanel(ctx, msg, body, settingsKeyboard(backCallback)) {
		return false
	}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("settings:%d", msg.Chat.ID), bson.M{"message_id": msg.MessageID})
	return true
}

func (a *App) renderHome(ctx context.Context, msg *Message, editExisting bool) bool {
	if msg == nil || msg.Chat == nil {
		return false
	}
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
	markup := a.Store.chatKeyboard(page, backCallback, shouldShowAddChatButton(backCallback))
	targetID := savedID
	if editExisting {
		targetID = msg.MessageID
	}
	if targetID != 0 {
		err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:             msg.Chat.ID,
			MessageID:          targetID,
			Text:               body,
			ReplyMarkup:        markup,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
		})
		if err == nil || isMessageNotModified(err) {
			a.Store.UpsertUIState(ctx, homeKey, bson.M{"message_id": targetID, "action": homeActionForBackCallback(backCallback)})
			return true
		}
		log.Printf("Could not edit saved home panel: %v", err)
		return false
	}
	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:             msg.Chat.ID,
		Text:               body,
		ReplyMarkup:        markup,
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	})
	if err != nil {
		return false
	}
	a.Store.UpsertUIState(ctx, homeKey, bson.M{"message_id": sent.MessageID, "action": homeActionForBackCallback(backCallback)})
	return true
}

func (a *App) refreshHomePanels(ctx context.Context) {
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
		if !shouldRefreshHomePanel(panel.Action) {
			continue
		}
		markup := a.Store.chatKeyboard(panel.Page, panel.BackCallback, shouldShowAddChatButton(panel.BackCallback))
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
		Text:               "<b><u>Lɪɴᴋꜱ ᴘᴏꜱᴛ</u></b>\n\n<i>Customize the caption, media, and button for generated invite posts.</i>",
		ReplyMarkup:        settingsKeyboard("allsettings:home"),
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
		ReplyMarkup:        startSettingsKeyboard("allsettings:home", cfg),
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

func (a *App) handleUnknownOwnerCommand(ctx context.Context, msg *Message) {
	if msg.From == nil || !a.isOwner(msg.From.ID) || msg.Chat == nil {
		return
	}
	ownerID, chatID := msg.From.ID, msg.Chat.ID
	cleanup := a.snapshotOwnerUI(ctx, chatID, ownerID)
	sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:             chatID,
		Text:               homeText(),
		ReplyMarkup:        a.Store.chatKeyboard(0, "", true),
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	})
	if err != nil {
		return
	}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("home:%d", chatID), bson.M{
		"message_id":    sent.MessageID,
		"page":          0,
		"action":        "",
		"back_callback": "",
	})
	a.cancelBroadcast(ctx, ownerID, chatID)
	a.finishOwnerCommandAfterResponse(ctx, msg, cleanup, ownerMessageRef{ChatID: chatID, MessageID: sent.MessageID})
}

func (a *App) handleCallbackQuery(ctx context.Context, call *CallbackQuery) {
	if call == nil || call.From == nil || call.Message == nil || call.Message.Chat == nil {
		return
	}
	data := call.Data

	// Public Start callbacks
	if data == "start:about" {
		cfg, err := a.Store.GetStartConfig(ctx)
		if err != nil || !cfg.IsEnabled() || !cfg.IsAboutEnabled() {
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "About is currently unavailable.", true)
			return
		}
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
	if !a.currentOwnerButton(ctx, call) {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "This page has changed. Use the latest menu.", false)
		return
	}
	var pickerState *UIStateDoc
	if data != "add" && !strings.HasPrefix(data, "replace:") {
		pickerState = a.closePickerSession(ctx, call.From.ID)
	}
	pickerCancelled := pickerState != nil &&
		pickerState.PanelChatID == call.Message.Chat.ID &&
		pickerState.PanelMessageID == call.Message.MessageID &&
		isPickerBackCallback(pickerState, data)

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
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		if a.renderHome(ctx, call.Message, true) {
			a.clearOwnerPrompt(ctx, call.From.ID)
		}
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

	if pickerCancelled {
		promptText := "<i>✨ Chat selection cancelled.</i>"
		if pickerState.Action == "replace" {
			promptText = "<i>✨ Chat replacement cancelled.</i>"
		}
		if prompt, err := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: call.Message.Chat.ID,
			Text:   promptText,
		}); err == nil && prompt != nil {
			a.trackOwnerPrompt(ctx, call.From.ID, call.Message.Chat.ID, prompt.MessageID)
		} else if err != nil {
			log.Printf("Could not send chat picker cancellation prompt: %v", err)
		}
	}
}

func (a *App) handleStartAbout(ctx context.Context, call *CallbackQuery) {
	body := renderAbout(a.Bot.Me)
	markup := &InlineKeyboardMarkup{
		InlineKeyboard: [][]InlineKeyboardButton{
			{{Text: "❮❮ " + smallCapsLabel("Back"), CallbackData: "start:back"}},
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
	cfg, err := a.Store.GetStartConfig(ctx)
	if err != nil || !cfg.IsEnabled() {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "The Start page is currently unavailable.", true)
		return
	}
	body, entities, length := startContent(cfg, a.Bot.Me, call.From)
	markup := startConfigKeyboard(cfg)
	isMedia := len(call.Message.Photo) > 0 || call.Message.Animation != nil || call.Message.Document != nil
	if isMedia {
		if length > 1024 {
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
			Entities:    entities,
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
			Entities:           entities,
			ReplyMarkup:        markup,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
		}); err != nil {
			log.Printf("Could not restore Start page text after About: %v", err)
		}
	}
}

func (a *App) handleAllSettingsNav(ctx context.Context, call *CallbackQuery, action string) {
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	chatID := call.Message.Chat.ID
	updated := false

	switch action {
	case "links":
		body := "<b><u>Lɪɴᴋꜱ ᴘᴏꜱᴛ</u></b>\n\n<i>Customize the caption, media, and button for generated invite posts.</i>"
		updated = a.editPanel(ctx, call.Message, body, settingsKeyboard("allsettings:home"))
	case "start":
		updated = a.showStartSettings(ctx, call.Message, "allsettings:home")
	case "chats", "chatsroot":
		updated = a.editPanel(ctx, call.Message, chatsRootBody(), chatsRootKeyboard())
		if updated {
			a.Store.UpsertUIState(ctx, fmt.Sprintf("home:%d", chatID), bson.M{
				"message_id":    call.Message.MessageID,
				"page":          0,
				"action":        "chatsroot",
				"back_callback": "allsettings:home",
			})
		}
	case "addedchats":
		homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", chatID))
		page := 0
		if homeState != nil {
			page = homeState.Page
		}
		updated = a.editPanel(ctx, call.Message, homeText(), a.Store.chatKeyboard(page, "allsettings:chats", false))
		if updated {
			a.Store.UpsertUIState(ctx, fmt.Sprintf("home:%d", chatID), bson.M{
				"message_id":    call.Message.MessageID,
				"page":          page,
				"action":        "addedchats",
				"back_callback": "allsettings:chats",
			})
		}
	case "home":
		updated = a.editPanel(ctx, call.Message, allSettingsBody(a.Bot.Me), allSettingsKeyboard(false))
		if updated {
			a.Store.UpsertUIState(ctx, fmt.Sprintf("settings:%d", chatID), bson.M{"message_id": call.Message.MessageID, "settings_root": true})
		}
	case "back":
		updated = a.renderHome(ctx, call.Message, true)
	}
	if updated {
		a.clearOwnerPrompt(ctx, call.From.ID)
	}
}

func (a *App) handleCommandsPageNav(ctx context.Context, call *CallbackQuery, pageStr string) {
	page, err := strconv.Atoi(pageStr)
	if err != nil {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Invalid page", true)
		return
	}
	body, markup, page := commandsPage(page)
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	if a.editPanel(ctx, call.Message, body, markup) {
		a.Store.UpsertUIState(ctx, fmt.Sprintf("commands:%d", call.Message.Chat.ID), bson.M{
			"message_id": call.Message.MessageID,
			"page":       page,
		})
		a.clearOwnerPrompt(ctx, call.From.ID)
	}
}

func (a *App) handleStartCfgCallback(ctx context.Context, call *CallbackQuery, action string) {
	cfg, _ := a.Store.GetStartConfig(ctx)
	navState := a.Store.FindUIState(ctx, fmt.Sprintf("settings:%d", call.Message.Chat.ID))
	backCallback := ""
	if navState != nil && navState.SettingsRoot {
		backCallback = "allsettings:home"
	}

	if action == "cancel" {
		pending := a.Store.FindUIState(ctx, fmt.Sprintf("prompt:%d", call.From.ID))
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Cancelled", false)
		if pending != nil {
			var body string
			var markup *InlineKeyboardMarkup
			switch {
			case strings.HasPrefix(pending.Action, "start_button_"):
				body, markup = startButtonsBody(cfg), startButtonsKeyboard(cfg)
			case pending.Action == "start_caption":
				body, markup = "<b><u>Cᴀᴘᴛɪᴏɴ</u></b>\n\n<i>Choose the caption that visitors see on the Start page.</i>", startSubmenuKeyboard("caption", cfg)
			case pending.Action == "start_media":
				body, markup = "<b><u>Mᴇᴅɪᴀ</u></b>\n\n<i>Choose a photo or GIF to display with the Start message.</i>", startSubmenuKeyboard("media", cfg)
			default:
				body, markup = startSettingsBody(cfg), startSettingsKeyboard(backCallback, cfg)
			}
			err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
				ChatID:             pending.PanelChatID,
				MessageID:          pending.PanelMessageID,
				Text:               body,
				ReplyMarkup:        markup,
				LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
			})
			if err == nil || isMessageNotModified(err) {
				a.clearOwnerPrompt(ctx, call.From.ID)
			}
		}
		return
	}

	if action == "home" || action == "close" {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		if a.editPanel(ctx, call.Message, startSettingsBody(cfg), startSettingsKeyboard(backCallback, cfg)) {
			a.clearOwnerPrompt(ctx, call.From.ID)
		}
		return
	}

	if action == "about_toggle" || action == "about_enable" || action == "about_disable" {
		enabled := action == "about_enable" || (action == "about_toggle" && !cfg.IsAboutEnabled())
		var updateErr error
		if enabled {
			_, updateErr = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$unset": bson.M{"about_enabled": ""}})
		} else {
			_, updateErr = a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$set": bson.M{"about_enabled": false}}, options.Update().SetUpsert(true))
		}
		if updateErr != nil {
			log.Printf("Could not update About visibility: %v", updateErr)
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Could not save this setting. Please try again.", true)
			return
		}
		if enabled {
			a.Store.CleanupEmptyStartConfig(ctx)
		} else {
			a.Store.InvalidateStartConfig()
		}
		cfg, _ = a.Store.GetStartConfig(ctx)
		if enabled {
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "✨ About enabled", false)
		} else {
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "✨ About disabled", false)
		}
		if a.editPanel(ctx, call.Message, startSettingsBody(cfg), startSettingsKeyboard(backCallback, cfg)) {
			a.clearOwnerPrompt(ctx, call.From.ID)
		}
		return
	}

	if action == "buttons" {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		if a.editPanel(ctx, call.Message, startButtonsBody(cfg), startButtonsKeyboard(cfg)) {
			a.clearOwnerPrompt(ctx, call.From.ID)
		}
		return
	}

	if action == "caption" {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		if a.editPanel(ctx, call.Message, "<b><u>Cᴀᴘᴛɪᴏɴ</u></b>\n\n<i>Choose the caption that visitors see on the Start page.</i>", startSubmenuKeyboard("caption", cfg)) {
			a.clearOwnerPrompt(ctx, call.From.ID)
		}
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
		if _, updateErr := a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$unset": bson.M{"text": "", "entities": ""}}); updateErr != nil {
			log.Printf("Could not reset Start caption: %v", updateErr)
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Could not restore the default caption. Please try again.", true)
			return
		}
		a.Store.CleanupEmptyStartConfig(ctx)
		cfg, _ = a.Store.GetStartConfig(ctx)
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "✨ Successfully Restored to default.", true)
		if a.editPanel(ctx, call.Message, "<b><u>Cᴀᴘᴛɪᴏɴ</u></b>\n\n<i>Choose the caption that visitors see on the Start page.</i>", startSubmenuKeyboard("caption", cfg)) {
			a.clearOwnerPrompt(ctx, call.From.ID)
		}
		return
	}

	if action == "media" {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
		if a.editPanel(ctx, call.Message, "<b><u>Mᴇᴅɪᴀ</u></b>\n\n<i>Choose a photo or GIF to display with the Start message.</i>", startSubmenuKeyboard("media", cfg)) {
			a.clearOwnerPrompt(ctx, call.From.ID)
		}
		return
	}

	if action == "media_remove" {
		if _, updateErr := a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$unset": bson.M{"media_type": "", "media_file_id": ""}}); updateErr != nil {
			log.Printf("Could not remove Start media: %v", updateErr)
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Could not remove the Start media. Please try again.", true)
			return
		}
		a.Store.CleanupEmptyStartConfig(ctx)
		cfg, _ = a.Store.GetStartConfig(ctx)
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "✨ Successfully removed your bot start poster.", true)
		if a.editPanel(ctx, call.Message, "<b><u>Mᴇᴅɪᴀ</u></b>\n\n<i>Choose a photo or GIF to display with the Start message.</i>", startSubmenuKeyboard("media", cfg)) {
			a.clearOwnerPrompt(ctx, call.From.ID)
		}
		return
	}

	var promptAction, promptText string
	switch {
	case action == "caption_edit":
		promptAction = "start_caption"
		promptText = "Send the new caption for the Start page.\n\n" +
			"Available variables (tap any item to copy):\n" +
			"<code>{bot_name}</code> — Bot display name\n" +
			"<code>{bot_mention}</code> — Linked bot name\n" +
			"<code>{user_name}</code> — User display name\n" +
			"<code>{mention}</code> — Linked user name\n" +
			"<code>{anime}</code> — Lexi Anime link"
	case action == "media_edit":
		promptAction = "start_media"
		promptText = "Send a photo or GIF to display with the Start message."
	case strings.HasPrefix(action, "label:"):
		idx, err := strconv.Atoi(strings.TrimPrefix(action, "label:"))
		if err != nil || idx < 1 || idx > 4 {
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Invalid button", true)
			return
		}
		promptAction = fmt.Sprintf("start_button_text_%d", idx)
		promptText = fmt.Sprintf("Send a label of 1 to 64 characters for Start button %d.", idx)
	case strings.HasPrefix(action, "button"):
		idx, err := strconv.Atoi(strings.TrimPrefix(action, "button"))
		if err != nil || idx < 1 || idx > 4 {
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Invalid button", true)
			return
		}
		lbl, u := cfg.Button(idx)
		if strings.TrimSpace(lbl) != "" && strings.TrimSpace(u) != "" {
			if _, updateErr := a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$unset": bson.M{
				fmt.Sprintf("button%d_text", idx): "",
				fmt.Sprintf("button%d_url", idx):  "",
			}}); updateErr != nil {
				log.Printf("Could not disable Start button %d: %v", idx, updateErr)
				_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Could not disable this button. Please try again.", true)
				return
			}
			a.Store.InvalidateStartConfig()
			cfg, _ = a.Store.GetStartConfig(ctx)
			_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, fmt.Sprintf("✨ Button %d disabled", idx), false)
			if a.editPanel(ctx, call.Message, startButtonsBody(cfg), startButtonsKeyboard(cfg)) {
				a.clearOwnerPrompt(ctx, call.From.ID)
			}
			return
		}
		promptAction = fmt.Sprintf("start_button_text_%d", idx)
		promptText = fmt.Sprintf("Send a label of 1 to 64 characters for Start button %d.", idx)
	default:
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Unknown setting", true)
		return
	}

	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	a.openInput(ctx, call, promptAction, promptText)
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
	totalPages := a.Store.chatPages()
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
	if a.editPanel(ctx, call.Message, homeText(), a.Store.chatKeyboard(page, backCallback, shouldShowAddChatButton(backCallback))) {
		stateUpdate := bson.M{
			"message_id":    call.Message.MessageID,
			"page":          page,
			"back_callback": backCallback,
		}
		if homeState != nil && homeState.Action != "" {
			stateUpdate["action"] = homeState.Action
		}
		a.Store.UpsertUIState(ctx, fmt.Sprintf("home:%d", chatID), stateUpdate)
		a.clearOwnerPrompt(ctx, call.From.ID)
	}
}

const pickerBackText = "❮❮ ʙᴀᴄᴋ"

func pickerReplyKeyboard() (*ReplyKeyboardMarkup, int64, int64) {
	channelRequestID := randomRequestID()
	groupRequestID := randomRequestID()
	for groupRequestID == channelRequestID {
		groupRequestID = randomRequestID()
	}
	userRights := &ChatAdministratorRights{
		CanManageChat:  true,
		CanInviteUsers: true,
	}
	botRights := &ChatAdministratorRights{
		CanManageChat:  true,
		CanInviteUsers: true,
	}
	botMustBeMember := true
	markup := &ReplyKeyboardMarkup{
		Keyboard: [][]KeyboardButton{
			{
				{
					Text: "Cʜᴀɴɴᴇʟ",
					RequestChat: &KeyboardButtonRequestChat{
						RequestID:               channelRequestID,
						ChatIsChannel:           true,
						UserAdministratorRights: userRights,
						BotAdministratorRights:  botRights,
						BotIsMember:             &botMustBeMember,
						RequestTitle:            true,
						RequestUsername:         true,
					},
				},
				{
					Text: "Gʀᴏᴜᴘ",
					RequestChat: &KeyboardButtonRequestChat{
						RequestID:               groupRequestID,
						ChatIsChannel:           false,
						UserAdministratorRights: userRights,
						BotAdministratorRights:  botRights,
						BotIsMember:             &botMustBeMember,
						RequestTitle:            true,
						RequestUsername:         true,
					},
				},
			},
		},
		ResizeKeyboard: true,
	}
	return markup, channelRequestID, groupRequestID
}

func isCurrentPickerRequest(state *UIStateDoc, requestID int64) bool {
	return state != nil && requestID > 0 &&
		(requestID == state.ChannelRequestID || requestID == state.GroupRequestID)
}

func (a *App) handleAddMenu(ctx context.Context, call *CallbackQuery) {
	a.closePickerSession(ctx, call.From.ID)
	if err := a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false); err != nil {
		lower := strings.ToLower(err.Error())
		if !strings.Contains(lower, "query is too old") && !strings.Contains(lower, "query id is invalid") {
			log.Printf("Add-chat callback answer failed: %v", err)
		}
	}
	homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", call.Message.Chat.ID))
	homePage := 0
	panelBack := "home"
	parentBack := ""
	pickerAction := "add_from_home"
	if homeState != nil {
		homePage = homeState.Page
		parentBack = homeState.BackCallback
		if homeState.Action == "chatsroot" {
			panelBack = "allsettings:chatsroot"
			pickerAction = "add_from_chatsroot"
		}
	}
	if !a.editPanel(
		ctx,
		call.Message,
		"<b><u>Aᴅᴅ ᴄʜᴀᴛ</u></b>\n\n<i>Select the destination channel or group for this operation.</i>",
		pickerPanelKeyboard(panelBack),
	) {
		return
	}
	a.openPicker(ctx, call, "add_picker", bson.M{
		"action":           pickerAction,
		"panel_chat_id":    call.Message.Chat.ID,
		"panel_message_id": call.Message.MessageID,
		"home_page":        homePage,
		"back_callback":    parentBack,
	})
}

func (a *App) handleReplaceMenu(ctx context.Context, call *CallbackQuery, code string) {
	a.closePickerSession(ctx, call.From.ID)
	if _, ok := a.Store.GetChatByCodeCached(code); !ok {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Chat not found", true)
		return
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", call.Message.Chat.ID))
	homePage := 0
	if homeState != nil {
		homePage = homeState.Page
	}
	panelBack := "chat:" + code
	parentBack := "home"
	if !a.editPanel(
		ctx,
		call.Message,
		"<b><u>Rᴇᴘʟᴀᴄᴇ ᴄʜᴀᴛ</u></b>\n\n<i>Select the replacement channel or group. The existing deeplink will remain unchanged.</i>",
		pickerPanelKeyboard(panelBack),
	) {
		return
	}
	a.openPicker(ctx, call, "replace_picker", bson.M{
		"action":           "replace",
		"target_code":      code,
		"panel_chat_id":    call.Message.Chat.ID,
		"panel_message_id": call.Message.MessageID,
		"home_page":        homePage,
		"back_callback":    parentBack,
	})
}

func (a *App) openPicker(ctx context.Context, call *CallbackQuery, action string, state bson.M) {
	keyboard, channelID, groupID := pickerReplyKeyboard()
	chatID := call.Message.Chat.ID
	prompt, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:      chatID,
		Text:        "<i>Select a option below.👇</i>",
		ReplyMarkup: keyboard,
	})
	a.clearOwnerPrompt(ctx, call.From.ID)
	if err != nil {
		log.Printf("Could not open chat picker: %v", err)
		if sent, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: chatID,
			Text:   "<i>Could not open the chat picker. Go back and try again.</i>",
		}); sendErr == nil {
			a.trackOwnerPrompt(ctx, call.From.ID, chatID, sent.MessageID)
		}
		return
	}
	state["prompt_message_id"] = prompt.MessageID
	state["channel_request_id"] = channelID
	state["group_request_id"] = groupID
	state["extra_prompt_message_ids"] = []int64{}
	a.Store.UpsertUIState(ctx, fmt.Sprintf("picker:%d", call.From.ID), state)
	a.Store.UpsertUIState(ctx, fmt.Sprintf("home:%d", chatID), bson.M{"message_id": call.Message.MessageID, "action": action})
}

func (a *App) closeReplyKeyboard(ctx context.Context, chatID int64) {
	msg, err := a.Bot.SendMessage(ctx, SendMessageParams{
		ChatID:      chatID,
		Text:        "\u2063",
		ReplyMarkup: &ReplyKeyboardRemove{RemoveKeyboard: true},
	})
	if isBadRequest(err) {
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

func (a *App) closePickerSession(ctx context.Context, ownerID int64) *UIStateDoc {
	unlock := a.lockPicker(ownerID)
	defer unlock()

	key := fmt.Sprintf("picker:%d", ownerID)
	state := a.Store.FindUIState(ctx, key)
	if state == nil {
		return nil
	}
	a.Store.DeleteUIState(ctx, key)
	if state.PromptMessageID != 0 && state.PanelChatID != 0 {
		_ = a.Bot.DeleteMessage(ctx, state.PanelChatID, state.PromptMessageID)
	}
	for _, messageID := range state.ExtraPromptMessageIDs {
		if messageID != 0 && state.PanelChatID != 0 {
			_ = a.Bot.DeleteMessage(ctx, state.PanelChatID, messageID)
		}
	}
	if state.PanelChatID != 0 {
		a.closeReplyKeyboard(ctx, state.PanelChatID)
	}
	return state
}

func (a *App) restorePickerPanel(ctx context.Context, ownerID int64, state *UIStateDoc, keyboardAlreadyClosed bool, notice string, copyLink string) {
	if state == nil {
		return
	}
	if state.PromptMessageID != 0 {
		_ = a.Bot.DeleteMessage(ctx, state.PanelChatID, state.PromptMessageID)
	}
	for _, messageID := range state.ExtraPromptMessageIDs {
		if messageID != 0 {
			_ = a.Bot.DeleteMessage(ctx, state.PanelChatID, messageID)
		}
	}
	if !keyboardAlreadyClosed {
		a.closeReplyKeyboard(ctx, state.PanelChatID)
	}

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
	case state.Action == "add_from_chatsroot":
		restoreBody = chatsRootBody()
		restoreMarkup = chatsRootKeyboard()
	default:
		restoreBody = homeText()
		restoreMarkup = a.Store.chatKeyboard(
			state.HomePage,
			state.BackCallback,
			shouldShowAddChatButton(state.BackCallback),
		)
	}
	if copyLink != "" && restoreMarkup != nil {
		restoreBody += "\n\n<i>Share this link with visitors:</i>\n<i>" + html.EscapeString(copyLink) + "</i>"
		copyRow := []InlineKeyboardButton{{Text: smallCapsLabel("Copy"), CopyText: &CopyTextButton{Text: copyLink}}}
		restoreMarkup.InlineKeyboard = append([][]InlineKeyboardButton{copyRow}, restoreMarkup.InlineKeyboard...)
	}
	if err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
		ChatID:             state.PanelChatID,
		MessageID:          state.PanelMessageID,
		Text:               restoreBody,
		ReplyMarkup:        restoreMarkup,
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	}); err != nil && !isMessageNotModified(err) {
		log.Printf("Could not restore parent panel after chat selection: %v", err)
	} else {
		action := restoredHomeAction(state.Action, state.BackCallback)
		a.Store.UpsertUIState(ctx, fmt.Sprintf("home:%d", state.PanelChatID), bson.M{
			"message_id": state.PanelMessageID,
			"action":     action,
		})
	}

	if copyLink != "" {
		successText := "<i>✨ Chat added. Use Copy to share the link.</i>"
		if state.Action == "replace" {
			successText = "<i>✨ Destination updated successfully. The existing deeplink remains unchanged.</i>"
		}
		if prompt, err := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: state.PanelChatID,
			Text:   successText,
		}); err == nil && prompt != nil {
			a.Store.UpsertUIState(ctx, fmt.Sprintf("prompt:%d", ownerID), bson.M{
				"action":            "picker_result",
				"panel_chat_id":     state.PanelChatID,
				"panel_message_id":  state.PanelMessageID,
				"prompt_message_id": prompt.MessageID,
			})
		}
	} else if notice != "" {
		if prompt, err := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: state.PanelChatID,
			Text:   "<i>" + notice + "</i>",
		}); err == nil && prompt != nil {
			a.Store.UpsertUIState(ctx, fmt.Sprintf("prompt:%d", ownerID), bson.M{
				"action":            "picker_result",
				"panel_chat_id":     state.PanelChatID,
				"panel_message_id":  state.PanelMessageID,
				"prompt_message_id": prompt.MessageID,
			})
		}
	}
}

func (a *App) handlePickerBack(ctx context.Context, msg *Message) {
	if msg.From == nil || !a.isOwner(msg.From.ID) {
		return
	}
	unlock := a.lockPicker(msg.From.ID)
	defer unlock()
	key := fmt.Sprintf("picker:%d", msg.From.ID)
	state := a.Store.FindUIState(ctx, key)
	if state == nil || msg.Chat == nil || msg.Chat.ID != state.PanelChatID {
		return
	}
	_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
	a.Store.DeleteUIState(ctx, key)
	a.restorePickerPanel(ctx, msg.From.ID, state, false, "✨ Chat selection cancelled.", "")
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
	if state == nil || msg.Chat == nil || msg.Chat.ID != state.PanelChatID {
		return false
	}
	chatID, username, err := chatPickerTarget(msg)
	if err != nil {
		_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
		prompt, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: state.PanelChatID,
			Text:   "<i>Please send a forwarded chat, public Telegram chat link, @username, or chat ID.</i>",
		})
		if sendErr == nil && prompt != nil {
			a.Store.AddUIStatePrompt(ctx, fmt.Sprintf("picker:%d", msg.From.ID), prompt.MessageID)
		}
		return true
	}
	a.processChatSelection(ctx, msg, chatID, "", "", username)
	return true
}

func (a *App) processChatSelection(ctx context.Context, msg *Message, chatID int64, sharedTitle, sharedUsername, lookupUsername string) {
	if msg == nil || msg.From == nil || !a.isOwner(msg.From.ID) || msg.Chat == nil {
		return
	}
	unlock := a.lockPicker(msg.From.ID)
	defer unlock()
	key := fmt.Sprintf("picker:%d", msg.From.ID)
	state := a.Store.FindUIState(ctx, key)
	if state == nil || msg.Chat.ID != state.PanelChatID {
		return
	}
	if msg.ChatShared != nil && !isCurrentPickerRequest(state, msg.ChatShared.RequestID) {
		_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
		return
	}
	_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
	var chat *Chat
	var botMember, ownerMember *ChatMember
	var chatErr, botMemberErr, ownerMemberErr error
	if lookupUsername != "" {
		chat, chatErr = a.Bot.GetChat(ctx, lookupUsername)
		if chatErr == nil {
			chatID = chat.ID
		}
	}
	if chatErr == nil {
		var wg sync.WaitGroup
		count := 2
		if lookupUsername == "" {
			count++
		}
		wg.Add(count)
		if lookupUsername == "" {
			go func() {
				defer wg.Done()
				chat, chatErr = a.Bot.GetChat(ctx, chatID)
			}()
		}
		go func() {
			defer wg.Done()
			botMember, botMemberErr = a.Bot.GetChatMember(ctx, chatID, a.Bot.Me.ID)
		}()
		go func() {
			defer wg.Done()
			ownerMember, ownerMemberErr = a.Bot.GetChatMember(ctx, chatID, msg.From.ID)
		}()
		wg.Wait()
	}

	reject := func(reason string) {
		if sent, err := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: msg.Chat.ID,
			Text:   "<i>" + reason + "</i>",
		}); err == nil {
			a.Store.AddUIStatePrompt(ctx, key, sent.MessageID)
		}
	}
	if chatErr != nil || botMemberErr != nil || ownerMemberErr != nil {
		err := chatErr
		if err == nil {
			err = botMemberErr
		}
		if err == nil {
			err = ownerMemberErr
		}
		reject(fmt.Sprintf("Could not add the chat: %s", html.EscapeString(truncateRunes(err.Error(), 300))))
		return
	}
	if chat.Type != "channel" && chat.Type != "group" && chat.Type != "supergroup" {
		reject("Only channels, groups, and supergroups can be selected.")
		return
	}
	if ownerMember.Status != "creator" &&
		(ownerMember.Status != "administrator" || !ownerMember.CanManageChat) {
		reject("You must be an administrator with Manage Chat permission in the selected destination.")
		return
	}
	if botMember.Status != "administrator" && botMember.Status != "creator" {
		reject("Please make the bot an administrator in the selected chat and grant it permission to invite users.")
		return
	}
	if !botMember.CanInviteUsers && botMember.Status != "creator" {
		reject("Please grant the bot permission to invite users, then select the chat again.")
		return
	}

	a.closeReplyKeyboard(ctx, msg.Chat.ID)
	a.deletePromptMessages(ctx, state)
	state.PromptMessageID = 0
	state.ExtraPromptMessageIDs = nil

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
			a.restorePickerPanel(ctx, msg.From.ID, state, true, "Could not add the chat: The chat selected for replacement could not be found.", "")
			return
		}
		// Selecting the current destination is a no-op. Check this before
		// touching its active invite links so a harmless re-selection never
		// revokes links that are still valid.
		if target.ChatID == chatID {
			a.Store.DeleteUIState(ctx, key)
			a.restorePickerPanel(ctx, msg.From.ID, state, true, "This is already the current destination. No changes were made.", "")
			return
		}

		var existing ChatDoc
		existingErr := a.Store.Chats.FindOne(ctx, bson.M{"chat_id": chatID, "active": true}).Decode(&existing)
		if existingErr == nil && existing.ID != target.ID {
			a.Store.DeleteUIState(ctx, key)
			exTitle := existing.Title
			if exTitle == "" {
				exTitle = strconv.FormatInt(chatID, 10)
			}
			a.restorePickerPanel(ctx, msg.From.ID, state, true, fmt.Sprintf("This chat has already been added: %s", html.EscapeString(exTitle)), "")
			return
		}
		if existingErr != nil && !errors.Is(existingErr, mongo.ErrNoDocuments) {
			a.Store.DeleteUIState(ctx, key)
			a.restorePickerPanel(ctx, msg.From.ID, state, true, fmt.Sprintf("Could not add the chat: Could not verify whether the destination already exists. %s", html.EscapeString(truncateRunes(existingErr.Error(), 250))), "")
			return
		}

		// Every active invite for the old destination must be revoked before its chat ID is replaced.
		cur, err := a.Store.Issued.Find(ctx, bson.M{"chat_id": target.ChatID, "revoked": false})
		if err != nil {
			a.Store.DeleteUIState(ctx, key)
			a.restorePickerPanel(ctx, msg.From.ID, state, true, fmt.Sprintf("Could not add the chat: Could not load active invites for the old destination. %s", html.EscapeString(truncateRunes(err.Error(), 250))), "")
			return
		}

		var failedDetails []string
		for cur.Next(ctx) {
			var rec IssuedLink
			if err := cur.Decode(&rec); err != nil {
				failedDetails = append(failedDetails, "could not decode an active invite record: "+err.Error())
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
		if cursorErr := cur.Err(); cursorErr != nil {
			failedDetails = append(failedDetails, "could not read every active invite record: "+cursorErr.Error())
		}
		_ = cur.Close(ctx)
		if len(failedDetails) > 0 {
			a.Store.DeleteUIState(ctx, key)
			detail := truncateRunes(strings.Join(failedDetails, "; "), 500)
			a.restorePickerPanel(ctx, msg.From.ID, state, true, "Could not add the chat: "+html.EscapeString("Could not revoke every active invite for the old chat. No replacement was made. "+detail), "")
			return
		}

		now := time.Now().UTC()
		updateResult, updateErr := a.Store.Chats.UpdateOne(ctx, bson.M{"_id": target.ID, "active": true}, bson.M{
			"$set": bson.M{
				"chat_id":     chatID,
				"title":       title,
				"username":    usernamePtr,
				"is_private":  isPrivate,
				"active":      true,
				"replaced_at": now,
			},
		})
		if updateErr != nil || updateResult.MatchedCount != 1 {
			if updateErr == nil {
				updateErr = fmt.Errorf("the saved destination was changed by another operation")
			}
			a.Store.DeleteUIState(ctx, key)
			a.restorePickerPanel(ctx, msg.From.ID, state, true, fmt.Sprintf("Could not add the chat: %s", html.EscapeString(truncateRunes(updateErr.Error(), 300))), "")
			return
		}
		target.ChatID = chatID
		target.Title = title
		target.Username = usernamePtr
		target.IsPrivate = isPrivate
		target.Active = true
		target.ReplacedAt = &now
		a.Store.UpsertCachedChat(target)
		linkCode = target.Code
	} else {
		var existing ChatDoc
		existingErr := a.Store.Chats.FindOne(ctx, bson.M{"chat_id": chatID, "active": true}).Decode(&existing)
		if existingErr == nil {
			a.Store.DeleteUIState(ctx, key)
			exTitle := existing.Title
			if exTitle == "" {
				exTitle = strconv.FormatInt(chatID, 10)
			}
			a.restorePickerPanel(ctx, msg.From.ID, state, true, fmt.Sprintf("This chat has already been added: %s", html.EscapeString(exTitle)), "")
			return
		}
		if !errors.Is(existingErr, mongo.ErrNoDocuments) {
			a.Store.DeleteUIState(ctx, key)
			a.restorePickerPanel(ctx, msg.From.ID, state, true, fmt.Sprintf("Could not add the chat: Could not verify whether the destination already exists. %s", html.EscapeString(truncateRunes(existingErr.Error(), 250))), "")
			return
		}
		code, err := randomDeepCode(25)
		if err != nil {
			a.Store.DeleteUIState(ctx, key)
			a.restorePickerPanel(ctx, msg.From.ID, state, true, "Could not add the chat: Secure link generation failed. Please try again.", "")
			return
		}
		newChat := ChatDoc{
			ChatID:    chatID,
			Title:     title,
			Code:      code,
			Username:  usernamePtr,
			IsPrivate: isPrivate,
			Active:    true,
			CreatedAt: time.Now().UTC(),
		}
		insertResult, insertErr := a.Store.Chats.InsertOne(ctx, newChat)
		if insertErr != nil {
			a.Store.DeleteUIState(ctx, key)
			a.restorePickerPanel(ctx, msg.From.ID, state, true, fmt.Sprintf("Could not add the chat: %s", html.EscapeString(truncateRunes(insertErr.Error(), 300))), "")
			return
		}
		if id, ok := insertResult.InsertedID.(primitive.ObjectID); ok {
			newChat.ID = id
		}
		a.Store.UpsertCachedChat(newChat)
		linkCode = code
	}

	a.Store.DeleteUIState(ctx, key)
	deepLink := fmt.Sprintf("https://t.me/%s?start=%s", a.Bot.Me.Username, linkCode)
	a.restorePickerPanel(ctx, msg.From.ID, state, true, "", deepLink)
}

func (a *App) handleChatDetail(ctx context.Context, call *CallbackQuery, code string) {
	item, ok := a.Store.GetChatByCodeCached(code)
	if !ok {
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Chat not found", true)
		return
	}
	deepLink := fmt.Sprintf("https://t.me/%s?start=%s", a.Bot.Me.Username, code)
	homeKey := fmt.Sprintf("home:%d", call.Message.Chat.ID)
	backCallback := "home"
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	if a.editPanel(ctx, call.Message, chatDetailBody(item, deepLink), detailKeyboard(code, backCallback)) {
		a.Store.UpsertUIState(ctx, homeKey, bson.M{"message_id": call.Message.MessageID, "action": "detail"})
		a.clearOwnerPrompt(ctx, call.From.ID)
	}
}

func settingsBackCallback(state *UIStateDoc) string {
	if state != nil && state.SettingsRoot {
		return "allsettings:home"
	}
	return ""
}

func (a *App) handleSettingsCallback(ctx context.Context, call *CallbackQuery) {
	chatID := call.Message.Chat.ID
	state := a.Store.FindUIState(ctx, fmt.Sprintf("settings:%d", chatID))
	homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", chatID))
	backCallback := settingsBackCallback(state)
	if backCallback == "" && homeState != nil {
		backCallback = "home"
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	if a.showSettings(ctx, call.Message, backCallback) {
		a.clearOwnerPrompt(ctx, call.From.ID)
	}
}

func (a *App) handleCfgDefault(ctx context.Context, call *CallbackQuery) {
	if _, deleteErr := a.Store.Settings.DeleteOne(ctx, bson.M{"_id": "post"}); deleteErr != nil {
		log.Printf("Could not reset Links Post settings: %v", deleteErr)
		_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "Could not restore Links Post defaults. Please try again.", true)
		return
	}
	a.Store.InvalidatePostConfig()
	chatID := call.Message.Chat.ID
	state := a.Store.FindUIState(ctx, fmt.Sprintf("settings:%d", chatID))
	homeState := a.Store.FindUIState(ctx, fmt.Sprintf("home:%d", chatID))
	backCallback := settingsBackCallback(state)
	if backCallback == "" && homeState != nil {
		backCallback = "home"
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "✨ ✅ Successfully reset all to defaults", false)
	if a.showSettings(ctx, call.Message, backCallback) {
		a.clearOwnerPrompt(ctx, call.From.ID)
	}
}

func inputPanel(action, instructions string) (string, *InlineKeyboardMarkup) {
	title, back := "Iɴᴠɪᴛᴇ ᴘᴏꜱᴛ", "settings"
	switch {
	case action == "start_caption":
		title, back = "Sᴛᴀʀᴛ ᴄᴀᴘᴛɪᴏɴ", "startcfg:caption"
	case action == "start_media":
		title, back = "Sᴛᴀʀᴛ ᴍᴇᴅɪᴀ", "startcfg:media"
	case strings.HasPrefix(action, "start_button_url_"):
		title, back = "Bᴜᴛᴛᴏɴ ʟɪɴᴋ", fmt.Sprintf("startcfg:label:%s", strings.TrimPrefix(action, "start_button_url_"))
	case strings.HasPrefix(action, "start_button_"):
		title, back = "Sᴛᴀʀᴛ ʙᴜᴛᴛᴏɴ", "startcfg:buttons"
	}
	body := "<b><u>" + title + "</u></b>\n\n<i>" + instructions + "</i>"
	return body, pickerPanelKeyboard(back)
}

func (a *App) openInput(ctx context.Context, call *CallbackQuery, action, instructions string) {
	body, keyboard := inputPanel(action, instructions)
	if !a.editPanel(ctx, call.Message, body, keyboard) {
		return
	}
	a.clearOwnerPrompt(ctx, call.From.ID)
	a.Store.UpsertUIState(ctx, fmt.Sprintf("prompt:%d", call.From.ID), bson.M{
		"action":           action,
		"panel_chat_id":    call.Message.Chat.ID,
		"panel_message_id": call.Message.MessageID,
		"updated_at":       time.Now().UTC(),
	})
}

func (a *App) handleCfgPrompt(ctx context.Context, call *CallbackQuery, action string) {
	prompts := map[string]string{
		"media":   "Send a photo or GIF to include with each new invitation.",
		"caption": "Send the caption to display with each new invitation.",
		"button":  "Send a label of 1 to 64 characters for the invitation button.",
	}
	_ = a.Bot.AnswerCallbackQuery(ctx, call.ID, "", false)
	a.openInput(ctx, call, action, prompts[action])
}

// --- Owner Interactive Input Handler ---

func (a *App) handleOwnerInput(ctx context.Context, msg *Message) {
	if msg.From == nil || !a.isOwner(msg.From.ID) {
		return
	}
	bKey := fmt.Sprintf("broadcast:%d", msg.From.ID)
	if bState := a.Store.FindUIState(ctx, bKey); bState != nil && msg.Chat != nil && msg.Chat.ID == bState.ChatID {
		if !a.acceptsBroadcastInput(msg.From.ID, bState.PromptMessageID) {
			a.clearBroadcastPrompt(ctx, msg.From.ID, bState.ChatID)
			return
		}
		msgCopy := *msg
		if !a.cancelBroadcast(ctx, msg.From.ID, bState.ChatID) {
			return
		}
		if err := a.startBroadcastTask(ctx, &msgCopy, bState.ChatID, msg.From.ID, bState.Pin); err != nil {
			if sent, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
				ChatID: bState.ChatID,
				Text:   "<i>Could not start the broadcast task. Please try again.</i>",
			}); sendErr == nil && sent != nil {
				a.trackOwnerPrompt(ctx, msg.From.ID, bState.ChatID, sent.MessageID)
			}
			return
		}
		if sent, sendErr := a.Bot.SendMessage(ctx, SendMessageParams{
			ChatID: bState.ChatID,
			Text:   "<i>✨ Broadcast started successfully.</i>",
		}); sendErr == nil && sent != nil {
			a.trackOwnerPrompt(ctx, msg.From.ID, bState.ChatID, sent.MessageID)
		}
		// Keep the source message intact: CopyMessage requires the original
		// Telegram message ID to remain available while the task is running.
		return
	}

	pKey := fmt.Sprintf("prompt:%d", msg.From.ID)
	pending := a.Store.FindUIState(ctx, pKey)
	if pending == nil || msg.Chat == nil || msg.Chat.ID != pending.PanelChatID || pending.Action == "picker_result" {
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
			prompt += "\n\nSend a photo or GIF for the Start page."
		case action == "caption":
			prompt += "\n\nSend the new Link Post caption."
		case action == "button":
			prompt += "\n\nSend button text (1–64 characters)."
		case action == "media":
			prompt += "\n\nSend a photo or GIF for the invitation post."
		}
		body, keyboard := inputPanel(action, html.EscapeString(prompt))
		a.editPanel(ctx, &Message{Chat: msg.Chat, MessageID: pending.PanelMessageID}, body, keyboard)
	}

	if strings.HasPrefix(action, "start_button_text_") {
		textVal := strings.TrimSpace(msg.Text)
		if textVal == "" || len([]rune(textVal)) > 64 {
			rejectInput("Invalid button text.")
			return
		}
		idx := strings.TrimPrefix(action, "start_button_text_")
		next := "start_button_url_" + idx
		body, keyboard := inputPanel(next, fmt.Sprintf("Send the complete http:// or https:// URL for Start button %s.", idx))
		if a.editPanel(ctx, &Message{Chat: msg.Chat, MessageID: pending.PanelMessageID}, body, keyboard) {
			a.deletePromptMessages(ctx, pending)
			a.Store.UpsertUIState(ctx, pKey, bson.M{
				"button_text":       textVal,
				"action":            next,
				"prompt_message_id": 0,
			})
			_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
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
			rejectInput("The button label is missing. Go back and enter it again.")
			return
		}
		if _, updateErr := a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$set": bson.M{
			fmt.Sprintf("button%s_text", idx): pending.ButtonText,
			fmt.Sprintf("button%s_url", idx):  rawURL,
		}}, options.Update().SetUpsert(true)); updateErr != nil {
			log.Printf("Could not save Start button %s: %v", idx, updateErr)
			rejectInput("Could not save the button. Please try again.")
			return
		}
		a.Store.InvalidateStartConfig()

	case action == "start_caption":
		val, entities := msg.Text, msg.Entities
		if val == "" {
			val, entities = msg.Caption, msg.CaptionEntities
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
		length := telegramHTMLLength(val)
		if len(entities) != 0 {
			length = telegramTextLength(val)
		}
		if length > limit {
			rejectInput(fmt.Sprintf("Caption is too long. Telegram allows %d characters here.", limit))
			return
		}
		if _, updateErr := a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$set": bson.M{"text": val, "entities": rawEntitiesToBSON(entities)}}, options.Update().SetUpsert(true)); updateErr != nil {
			log.Printf("Could not save Start caption: %v", updateErr)
			rejectInput("Could not save the Start caption. Please try again.")
			return
		}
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
		if _, updateErr := a.Store.Settings.UpdateOne(ctx, bson.M{"_id": StartConfigID}, bson.M{"$set": bson.M{
			"media_type":    mediaType,
			"media_file_id": fileID,
		}}, options.Update().SetUpsert(true)); updateErr != nil {
			log.Printf("Could not save Start media: %v", updateErr)
			rejectInput("Could not save the Start media. Please try again.")
			return
		}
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
		if _, updateErr := a.Store.Settings.UpdateOne(ctx, bson.M{"_id": "post"}, bson.M{"$set": bson.M{
			"caption":          val,
			"caption_entities": rawEntitiesToBSON(entities),
		}}, options.Update().SetUpsert(true)); updateErr != nil {
			log.Printf("Could not save Links Post caption: %v", updateErr)
			rejectInput("Could not save the Links Post caption. Please try again.")
			return
		}
		a.Store.InvalidatePostConfig()

	case action == "button":
		if msg.Text == "" || len([]rune(msg.Text)) > 64 {
			rejectInput("Please send button text between 1 and 64 characters.")
			return
		}
		if _, updateErr := a.Store.Settings.UpdateOne(ctx, bson.M{"_id": "post"}, bson.M{"$set": bson.M{
			"button": msg.Text,
		}}, options.Update().SetUpsert(true)); updateErr != nil {
			log.Printf("Could not save Links Post button text: %v", updateErr)
			rejectInput("Could not save the Links Post button. Please try again.")
			return
		}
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
		if _, updateErr := a.Store.Settings.UpdateOne(ctx, bson.M{"_id": "post"}, bson.M{"$set": bson.M{
			"media_type":    mediaType,
			"media_file_id": fileID,
		}}, options.Update().SetUpsert(true)); updateErr != nil {
			log.Printf("Could not save Links Post media: %v", updateErr)
			rejectInput("Could not save the Links Post media. Please try again.")
			return
		}
		a.Store.InvalidatePostConfig()

	default:
		a.Store.DeleteUIState(ctx, pKey)
		return
	}

	panelUpdated := false
	if strings.HasPrefix(action, "start_") {
		cfg, _ := a.Store.GetStartConfig(ctx)
		var body string
		var markup *InlineKeyboardMarkup
		switch {
		case action == "start_caption":
			body = "<b><u>Cᴀᴘᴛɪᴏɴ</u></b>\n\n<i>✨ The new caption will appear on the Start page for visitors.</i>"
			markup = startSubmenuKeyboard("caption", cfg)
		case action == "start_media":
			body = "<b><u>Mᴇᴅɪᴀ</u></b>\n\n<i>✨ The new media will appear with the Start message.</i>"
			markup = startSubmenuKeyboard("media", cfg)
		case strings.HasPrefix(action, "start_button_url_"):
			idx := strings.TrimPrefix(action, "start_button_url_")
			body = fmt.Sprintf("<b><u>Sᴛᴀʀᴛ ʙᴜᴛᴛᴏɴꜱ</u></b>\n\n<i>✨ Button %s is now available below the Start message.</i>", idx)
			markup = startButtonsKeyboard(cfg)
		default:
			body = startSettingsBody(cfg)
			markup = startSettingsKeyboard("", cfg)
		}
		err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:             pending.PanelChatID,
			MessageID:          pending.PanelMessageID,
			Text:               body,
			ReplyMarkup:        markup,
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
		})
		panelUpdated = err == nil || isMessageNotModified(err)
		if !panelUpdated {
			log.Printf("Could not restore start settings panel: %v", err)
		}
	} else {
		body := "<b><u>Lɪɴᴋꜱ ᴘᴏꜱᴛ</u></b>\n\n<i>✨ Your changes will apply to newly generated invite posts.</i>"
		backCallback := settingsBackCallback(a.Store.FindUIState(ctx, fmt.Sprintf("settings:%d", pending.PanelChatID)))
		err := a.Bot.EditMessageText(ctx, EditMessageTextParams{
			ChatID:             pending.PanelChatID,
			MessageID:          pending.PanelMessageID,
			Text:               body,
			ReplyMarkup:        settingsKeyboard(backCallback),
			LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
		})
		panelUpdated = err == nil || isMessageNotModified(err)
		if !panelUpdated {
			log.Printf("Could not restore settings panel: %v", err)
		}
	}
	if panelUpdated {
		a.clearOwnerPrompt(ctx, msg.From.ID)
		_ = a.Bot.DeleteMessage(ctx, msg.Chat.ID, msg.MessageID)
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
