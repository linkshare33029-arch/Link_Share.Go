package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// TelegramAPIError represents an error returned by the Telegram Bot API.
type TelegramAPIError struct {
	ErrorCode   int    `json:"error_code"`
	Description string `json:"description"`
	RetryAfter  int    `json:"-"`
}

func (e *TelegramAPIError) Error() string {
	return fmt.Sprintf("TelegramAPIError %d: %s", e.ErrorCode, e.Description)
}

func isBadRequest(err error) bool {
	var apiErr *TelegramAPIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode == 400
}

func isForbidden(err error) bool {
	var apiErr *TelegramAPIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode == 403
}

func isMessageNotModified(err error) bool {
	return isBadRequest(err) && strings.Contains(strings.ToLower(err.Error()), "message is not modified")
}

// Bot is a high-performance HTTP/2 Telegram Bot API client.
type Bot struct {
	Token   string
	BaseURL string
	Client  *http.Client
	Me      *User
}

func newTelegramDialer() *net.Dialer {
	return &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: -1, // Disable periodic TCP keepalive probes while idle.
	}
}

func NewBot(token string) *Bot {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           measureDial(newTelegramDialer(), &telegramBytes).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          200,
		MaxIdleConnsPerHost:   100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		// Reuse session tickets on reconnect without sending idle probes.
		TLSClientConfig: &tls.Config{
			ClientSessionCache: tls.NewLRUClientSessionCache(8),
		},
	}
	return &Bot{
		Token:   token,
		BaseURL: "https://api.telegram.org/bot" + token + "/",
		Client: &http.Client{
			Transport: transport,
			Timeout:   30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

type ResponseParameters struct {
	RetryAfter int `json:"retry_after"`
}

type floodWaitHandlerKey struct{}
type beforeRetryKey struct{}

// MongoDB dates have millisecond precision. Never round a retry down.
func retryDeadline(received time.Time, seconds int) time.Time {
	deadline := received.UTC().Add(time.Duration(seconds) * time.Second)
	return deadline.Add(time.Millisecond - 1).Truncate(time.Millisecond)
}

func withFloodWaitHandler(ctx context.Context, handler func(method string, retryAfter int, receivedAt time.Time) error) context.Context {
	if handler == nil {
		return ctx
	}
	return context.WithValue(ctx, floodWaitHandlerKey{}, handler)
}

type apiResponse struct {
	OK          bool                `json:"ok"`
	Result      json.RawMessage     `json:"result"`
	ErrorCode   int                 `json:"error_code"`
	Description string              `json:"description"`
	Parameters  *ResponseParameters `json:"parameters,omitempty"`
}

func (b *Bot) call(ctx context.Context, method string, payload any, out any) error {
	return b.callWithClient(ctx, b.Client, method, payload, out)
}

// net/http includes the complete request URL in transport errors. The path
// contains the bot token and must never enter logs, prompts or checkpoints.
func telegramTransportError(method string, err error) error {
	var requestErr *url.Error
	if errors.As(err, &requestErr) {
		err = requestErr.Err
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	var networkErr net.Error
	if errors.As(err, &networkErr) && networkErr.Timeout() {
		return fmt.Errorf("telegram %s timed out", method)
	}
	return fmt.Errorf("telegram %s request failed", method)
}

func (b *Bot) callWithClient(ctx context.Context, client *http.Client, method string, payload any, out any) error {
	var raw []byte
	var err error
	if encoded, ok := payload.(encodedLinkPost); ok {
		raw = encoded
	} else if payload != nil {
		raw, err = json.Marshal(payload)
		if err != nil {
			return err
		}
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var body io.Reader
		if payload != nil {
			body = bytes.NewReader(raw)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.BaseURL+method, body)
		if err != nil {
			return telegramTransportError(method, err)
		}
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
		}

		resp, err := client.Do(req)
		if err != nil {
			return telegramTransportError(method, err)
		}
		respBytes, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return readErr
		}

		var parsed apiResponse
		decodeErr := json.Unmarshal(respBytes, &parsed)
		if resp.StatusCode == http.StatusTooManyRequests && (parsed.Parameters == nil || parsed.Parameters.RetryAfter <= 0) {
			if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds > 0 {
				parsed = apiResponse{ErrorCode: 429, Parameters: &ResponseParameters{RetryAfter: seconds}}
				decodeErr = nil
			}
		}
		if err := decodeErr; err != nil {
			return fmt.Errorf("telegram %s decode error (status %d): %w", method, resp.StatusCode, err)
		}
		if !parsed.OK {
			apiErr := &TelegramAPIError{
				ErrorCode:   parsed.ErrorCode,
				Description: parsed.Description,
			}
			if parsed.Parameters != nil {
				apiErr.RetryAfter = parsed.Parameters.RetryAfter
			}
			// Telegram explicitly supplies retry_after for flood control. Retry only
			// this confirmed-not-processed response; never blindly repeat an
			// operation after an ambiguous network error.
			if apiErr.ErrorCode == 429 && apiErr.RetryAfter > 0 {
				receivedAt := time.Now()
				if handler, ok := ctx.Value(floodWaitHandlerKey{}).(func(string, int, time.Time) error); ok {
					if checkpointErr := handler(method, apiErr.RetryAfter, receivedAt); checkpointErr != nil {
						return fmt.Errorf("telegram %s FloodWait checkpoint failed: %w", method, checkpointErr)
					}
				}
				// Measure retry_after from the instant Telegram's response arrived.
				// Checkpoint persistence time counts toward the same deadline.
				deadline := receivedAt.Add(time.Duration(apiErr.RetryAfter) * time.Second)
				delay := time.Until(deadline)
				if delay > 0 {
					timer := time.NewTimer(delay)
					select {
					case <-ctx.Done():
						if !timer.Stop() {
							select {
							case <-timer.C:
							default:
							}
						}
						return ctx.Err()
					case <-timer.C:
					}
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				if prepare, ok := ctx.Value(beforeRetryKey{}).(func() error); ok {
					if err := prepare(); err != nil {
						return fmt.Errorf("cannot checkpoint %s retry: %w", method, err)
					}
				}
				continue
			}
			return apiErr
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 || len(parsed.Result) == 0 || bytes.Equal(parsed.Result, []byte("null")) || bytes.Equal(parsed.Result, []byte("false")) {
			return fmt.Errorf("telegram %s returned an unconfirmed result", method)
		}
		if out != nil {
			if err := json.Unmarshal(parsed.Result, out); err != nil {
				return fmt.Errorf("telegram %s result decode error: %w", method, err)
			}
		}
		return nil
	}
}

// --- Core Telegram Types ---

type Update struct {
	UpdateID      int64          `json:"update_id"`
	Message       *Message       `json:"message,omitempty"`
	ChannelPost   *Message       `json:"channel_post,omitempty"`
	CallbackQuery *CallbackQuery `json:"callback_query,omitempty"`
}

type User struct {
	ID        int64  `json:"id"`
	IsBot     bool   `json:"is_bot"`
	FirstName string `json:"first_name"`
	LastName  string `json:"last_name,omitempty"`
	Username  string `json:"username,omitempty"`
}

func (u *User) FullName() string {
	if u == nil {
		return ""
	}
	if u.LastName != "" {
		return u.FirstName + " " + u.LastName
	}
	return u.FirstName
}

type Chat struct {
	ID       int64  `json:"id"`
	Type     string `json:"type"`
	Title    string `json:"title,omitempty"`
	Username string `json:"username,omitempty"`
}

type PhotoSize struct {
	FileID string `json:"file_id"`
	Width  int    `json:"width"`
	Height int    `json:"height"`
}

type Animation struct {
	FileID string `json:"file_id"`
}

type Document struct {
	FileID string `json:"file_id"`
}

type ChatShared struct {
	RequestID int64  `json:"request_id"`
	ChatID    int64  `json:"chat_id"`
	Title     string `json:"title,omitempty"`
	Username  string `json:"username,omitempty"`
}

type MessageOrigin struct {
	Type       string `json:"type"`
	Chat       *Chat  `json:"chat,omitempty"`
	SenderChat *Chat  `json:"sender_chat,omitempty"`
	MessageID  int64  `json:"message_id,omitempty"`
}

type Message struct {
	MessageID       int64                 `json:"message_id"`
	From            *User                 `json:"from,omitempty"`
	Chat            *Chat                 `json:"chat,omitempty"`
	Text            string                `json:"text,omitempty"`
	Caption         string                `json:"caption,omitempty"`
	Entities        []json.RawMessage     `json:"entities,omitempty"`
	CaptionEntities []json.RawMessage     `json:"caption_entities,omitempty"`
	Photo           []PhotoSize           `json:"photo,omitempty"`
	Animation       *Animation            `json:"animation,omitempty"`
	Document        *Document             `json:"document,omitempty"`
	ReplyToMessage  *Message              `json:"reply_to_message,omitempty"`
	ReplyMarkup     *InlineKeyboardMarkup `json:"reply_markup,omitempty"`
	NewChatTitle    string                `json:"new_chat_title,omitempty"`
	ChatShared      *ChatShared           `json:"chat_shared,omitempty"`
	ForwardFromChat *Chat                 `json:"forward_from_chat,omitempty"`
	ForwardOrigin   *MessageOrigin        `json:"forward_origin,omitempty"`
}

type MessageIDResp struct {
	MessageID int64 `json:"message_id"`
}

type CallbackQuery struct {
	ID      string   `json:"id"`
	From    *User    `json:"from"`
	Message *Message `json:"message,omitempty"`
	Data    string   `json:"data,omitempty"`
}

type ChatInviteLink struct {
	InviteLink         string `json:"invite_link"`
	CreatesJoinRequest bool   `json:"creates_join_request,omitempty"`
	IsRevoked          bool   `json:"is_revoked,omitempty"`
	Name               string `json:"name,omitempty"`
	ExpireDate         int64  `json:"expire_date,omitempty"`
	MemberLimit        int    `json:"member_limit,omitempty"`
}

type ChatMember struct {
	Status         string `json:"status"`
	User           *User  `json:"user"`
	CanManageChat  bool   `json:"can_manage_chat,omitempty"`
	CanInviteUsers bool   `json:"can_invite_users,omitempty"`
}

type CopyTextButton struct {
	Text string `json:"text"`
}

type InlineKeyboardButton struct {
	Text         string          `json:"text"`
	URL          string          `json:"url,omitempty"`
	CallbackData string          `json:"callback_data,omitempty"`
	CopyText     *CopyTextButton `json:"copy_text,omitempty"`
}

type InlineKeyboardMarkup struct {
	Original       []byte                   `json:"-" bson:"original,omitempty"`
	InlineKeyboard [][]InlineKeyboardButton `json:"inline_keyboard"`
}

// Preserve Telegram fields outside the subset used by the bot's own buttons.
// BSON persists Original with the broadcast for exact replay after a restart.
func (m *InlineKeyboardMarkup) UnmarshalJSON(data []byte) error {
	type wire InlineKeyboardMarkup
	var parsed wire
	if err := json.Unmarshal(data, &parsed); err != nil {
		return err
	}
	*m = InlineKeyboardMarkup(parsed)
	m.Original = append([]byte(nil), data...)
	return nil
}

func (m InlineKeyboardMarkup) MarshalJSON() ([]byte, error) {
	if len(m.Original) != 0 {
		return m.Original, nil
	}
	type wire InlineKeyboardMarkup
	return json.Marshal(wire(m))
}

type KeyboardButtonRequestChat struct {
	RequestID               int64                    `json:"request_id"`
	ChatIsChannel           bool                     `json:"chat_is_channel"`
	UserAdministratorRights *ChatAdministratorRights `json:"user_administrator_rights,omitempty"`
	BotAdministratorRights  *ChatAdministratorRights `json:"bot_administrator_rights,omitempty"`
	BotIsMember             *bool                    `json:"bot_is_member,omitempty"`
	RequestTitle            bool                     `json:"request_title,omitempty"`
	RequestUsername         bool                     `json:"request_username,omitempty"`
}

type KeyboardButton struct {
	Text        string                     `json:"text"`
	RequestChat *KeyboardButtonRequestChat `json:"request_chat,omitempty"`
}

type ReplyKeyboardMarkup struct {
	Keyboard        [][]KeyboardButton `json:"keyboard"`
	ResizeKeyboard  bool               `json:"resize_keyboard,omitempty"`
	OneTimeKeyboard bool               `json:"one_time_keyboard,omitempty"`
}

type ReplyKeyboardRemove struct {
	RemoveKeyboard bool `json:"remove_keyboard"`
}

type LinkPreviewOptions struct {
	IsDisabled bool `json:"is_disabled"`
}

type BotCommand struct {
	Command     string `json:"command"`
	Description string `json:"description"`
}

type BotCommandScopeChat struct {
	Type   string `json:"type"`
	ChatID int64  `json:"chat_id"`
}

type ChatAdministratorRights struct {
	IsAnonymous            bool `json:"is_anonymous"`
	CanManageChat          bool `json:"can_manage_chat"`
	CanDeleteMessages      bool `json:"can_delete_messages"`
	CanManageVideoChats    bool `json:"can_manage_video_chats"`
	CanRestrictMembers     bool `json:"can_restrict_members"`
	CanPromoteMembers      bool `json:"can_promote_members"`
	CanChangeInfo          bool `json:"can_change_info"`
	CanInviteUsers         bool `json:"can_invite_users"`
	CanPostStories         bool `json:"can_post_stories"`
	CanEditStories         bool `json:"can_edit_stories"`
	CanDeleteStories       bool `json:"can_delete_stories"`
	CanSendWelcomeMessages bool `json:"can_send_welcome_messages"`
}

// --- Bot API Methods ---

func (b *Bot) GetMe(ctx context.Context) (*User, error) {
	var u User
	if err := b.call(ctx, "getMe", nil, &u); err != nil {
		return nil, err
	}
	return &u, nil
}

func (b *Bot) SetMyDefaultAdministratorRights(ctx context.Context, rights ChatAdministratorRights, forChannels bool) error {
	return b.call(ctx, "setMyDefaultAdministratorRights", map[string]any{
		"rights":       rights,
		"for_channels": forChannels,
	}, nil)
}

func (b *Bot) SetMyCommands(ctx context.Context, commands []BotCommand, scope any) error {
	payload := map[string]any{"commands": commands}
	if scope != nil {
		payload["scope"] = scope
	}
	return b.call(ctx, "setMyCommands", payload, nil)
}

func (b *Bot) SetWebhook(ctx context.Context, url, secretToken string, allowedUpdates []string, dropPending bool) error {
	return b.call(ctx, "setWebhook", map[string]any{
		"url":                  url,
		"secret_token":         secretToken,
		"allowed_updates":      allowedUpdates,
		"drop_pending_updates": dropPending,
	}, nil)
}

type SendMessageParams struct {
	ChatID             int64               `json:"chat_id"`
	Text               string              `json:"text"`
	ParseMode          string              `json:"parse_mode,omitempty"`
	Entities           []json.RawMessage   `json:"entities,omitempty"`
	LinkPreviewOptions *LinkPreviewOptions `json:"link_preview_options,omitempty"`
	ProtectContent     bool                `json:"protect_content,omitempty"`
	ReplyMarkup        any                 `json:"reply_markup,omitempty"`
}

func (b *Bot) SendMessage(ctx context.Context, p SendMessageParams) (*Message, error) {
	if p.ParseMode == "" && len(p.Entities) == 0 {
		p.ParseMode = "HTML"
	}
	return b.sentMessage(ctx, "sendMessage", p, p.ChatID, p.ReplyMarkup, false)
}

// Link delivery only needs the ID for cleanup, even for a large media response.
func (b *Bot) sentMessage(ctx context.Context, method string, params any, chatID int64, markup any, idOnly bool) (*Message, error) {
	var msg Message
	if idOnly {
		var result MessageIDResp
		if err := b.call(ctx, method, params, &result); err != nil {
			return nil, err
		}
		msg.MessageID = result.MessageID
	} else if err := b.call(ctx, method, params, &msg); err != nil {
		return nil, err
	}
	if msg.MessageID <= 0 {
		return nil, fmt.Errorf("telegram did not confirm the sent message ID")
	}
	rememberPanel(ctx, chatID, msg.MessageID, markup)
	return &msg, nil
}

type SendMediaParams struct {
	ChatID          int64             `json:"chat_id"`
	Photo           string            `json:"photo,omitempty"`
	Animation       string            `json:"animation,omitempty"`
	Caption         string            `json:"caption,omitempty"`
	ParseMode       string            `json:"parse_mode,omitempty"`
	CaptionEntities []json.RawMessage `json:"caption_entities,omitempty"`
	ProtectContent  bool              `json:"protect_content,omitempty"`
	ReplyMarkup     any               `json:"reply_markup,omitempty"`
}

func (b *Bot) SendPhoto(ctx context.Context, p SendMediaParams) (*Message, error) {
	if p.ParseMode == "" && len(p.CaptionEntities) == 0 && p.Caption != "" {
		p.ParseMode = "HTML"
	}
	return b.sentMessage(ctx, "sendPhoto", p, p.ChatID, p.ReplyMarkup, false)
}

func (b *Bot) SendAnimation(ctx context.Context, p SendMediaParams) (*Message, error) {
	if p.ParseMode == "" && len(p.CaptionEntities) == 0 && p.Caption != "" {
		p.ParseMode = "HTML"
	}
	return b.sentMessage(ctx, "sendAnimation", p, p.ChatID, p.ReplyMarkup, false)
}

type EditMessageTextParams struct {
	Entities           []json.RawMessage     `json:"entities,omitempty"`
	ChatID             int64                 `json:"chat_id"`
	MessageID          int64                 `json:"message_id"`
	Text               string                `json:"text"`
	ParseMode          string                `json:"parse_mode,omitempty"`
	LinkPreviewOptions *LinkPreviewOptions   `json:"link_preview_options,omitempty"`
	ReplyMarkup        *InlineKeyboardMarkup `json:"reply_markup,omitempty"`
}

func (b *Bot) EditMessageText(ctx context.Context, p EditMessageTextParams) error {
	if p.ParseMode == "" && len(p.Entities) == 0 {
		p.ParseMode = "HTML"
	}
	err := b.call(ctx, "editMessageText", p, nil)
	if err == nil || isMessageNotModified(err) {
		rememberPanel(ctx, p.ChatID, p.MessageID, p.ReplyMarkup)
	}
	return err
}

type EditMessageCaptionParams struct {
	Entities    []json.RawMessage     `json:"caption_entities,omitempty"`
	ChatID      int64                 `json:"chat_id"`
	MessageID   int64                 `json:"message_id"`
	Caption     string                `json:"caption"`
	ParseMode   string                `json:"parse_mode,omitempty"`
	ReplyMarkup *InlineKeyboardMarkup `json:"reply_markup,omitempty"`
}

func (b *Bot) EditMessageCaption(ctx context.Context, p EditMessageCaptionParams) error {
	if p.ParseMode == "" && len(p.Entities) == 0 {
		p.ParseMode = "HTML"
	}
	return b.call(ctx, "editMessageCaption", p, nil)
}

func (b *Bot) DeleteMessage(ctx context.Context, chatID, messageID int64) error {
	return b.call(ctx, "deleteMessage", map[string]any{
		"chat_id":    chatID,
		"message_id": messageID,
	}, nil)
}

func (b *Bot) AnswerCallbackQuery(ctx context.Context, callbackID, text string, showAlert bool) error {
	payload := map[string]any{
		"callback_query_id": callbackID,
	}
	if text != "" {
		payload["text"] = text
	}
	if showAlert {
		payload["show_alert"] = true
	}
	return b.call(ctx, "answerCallbackQuery", payload, nil)
}

func (b *Bot) GetChat(ctx context.Context, chatID any) (*Chat, error) {
	var c Chat
	if err := b.call(ctx, "getChat", map[string]any{"chat_id": chatID}, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

func (b *Bot) GetChatMember(ctx context.Context, chatID, userID int64) (*ChatMember, error) {
	var m ChatMember
	if err := b.call(ctx, "getChatMember", map[string]any{
		"chat_id": chatID,
		"user_id": userID,
	}, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

type CreateInviteLinkParams struct {
	ChatID             int64  `json:"chat_id"`
	Name               string `json:"name,omitempty"`
	ExpireDate         int64  `json:"expire_date,omitempty"`
	MemberLimit        int    `json:"member_limit,omitempty"`
	CreatesJoinRequest bool   `json:"creates_join_request,omitempty"`
}

func (b *Bot) CreateChatInviteLink(ctx context.Context, p CreateInviteLinkParams) (*ChatInviteLink, error) {
	var link ChatInviteLink
	if err := b.call(ctx, "createChatInviteLink", p, &link); err != nil {
		return nil, err
	}
	if link.InviteLink == "" {
		return nil, fmt.Errorf("telegram did not return an invite link")
	}
	return &link, nil
}

func (b *Bot) RevokeChatInviteLink(ctx context.Context, chatID int64, inviteLink string) error {
	return b.call(ctx, "revokeChatInviteLink", map[string]any{
		"chat_id":     chatID,
		"invite_link": inviteLink,
	}, nil)
}

func (b *Bot) CopyMessage(ctx context.Context, chatID, fromChatID, messageID int64, replyMarkup *InlineKeyboardMarkup, protectContent bool) (*MessageIDResp, error) {
	payload := map[string]any{
		"chat_id":         chatID,
		"from_chat_id":    fromChatID,
		"message_id":      messageID,
		"protect_content": protectContent,
	}
	if replyMarkup != nil {
		payload["reply_markup"] = replyMarkup
	}
	var resp MessageIDResp
	if err := b.call(ctx, "copyMessage", payload, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (b *Bot) PinChatMessage(ctx context.Context, chatID, messageID int64, disableNotification bool) error {
	return b.call(ctx, "pinChatMessage", map[string]any{
		"chat_id":              chatID,
		"message_id":           messageID,
		"disable_notification": disableNotification,
	}, nil)
}
