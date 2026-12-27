package main

import (
	"context"
	"encoding/json"
)

// Shared only until the next settings change. The destination, invite URL
// and content protection are always chosen separately for each request.
type linkPost struct {
	button    string
	caption   string
	entities  []json.RawMessage
	mediaType string
	fileID    string
	split     bool
}

func prepareLinkPost(cfg PostConfig) *linkPost {
	post := &linkPost{
		button:   truncateRunes(cfg.Button, 64),
		caption:  cfg.Caption,
		entities: cfg.RawEntities(),
	}
	if post.button == "" {
		post.button = DefaultButton
	}
	if post.caption == "" {
		post.caption = DefaultCaption
	}
	if cfg.MediaFileID != nil && cfg.MediaType != nil && *cfg.MediaFileID != "" &&
		(*cfg.MediaType == "photo" || *cfg.MediaType == "animation") {
		post.mediaType, post.fileID = *cfg.MediaType, *cfg.MediaFileID
		if len(post.entities) == 0 {
			post.split = telegramHTMLLength(post.caption) > 1024
		} else {
			post.split = telegramTextLength(post.caption) > 1024
		}
	}
	return post
}

func (s *Store) cachedLinkPost() *linkPost {
	s.cacheMu.RLock()
	defer s.cacheMu.RUnlock()
	if s.postConfig != nil {
		return s.postConfig.prepared
	}
	return nil
}

// The common path is one send with the cached file ID and a new invite.
// An oversized caption needs a separate text message after its media.
func (post *linkPost) send(ctx context.Context, bot *Bot, chatID int64, invite string, protect bool) ([]*Message, error) {
	markup := &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{
		{{Text: post.button, URL: invite}},
	}}
	var delivered []*Message
	if post.fileID != "" {
		params := SendMediaParams{ChatID: chatID, ProtectContent: protect}
		if !post.split {
			params.Caption = post.caption
			params.CaptionEntities = post.entities
			params.ReplyMarkup = markup
		}
		if params.Caption != "" && len(params.CaptionEntities) == 0 {
			params.ParseMode = "HTML"
		}
		method := "sendPhoto"
		if post.mediaType == "photo" {
			params.Photo = post.fileID
		} else {
			params.Animation = post.fileID
			method = "sendAnimation"
		}
		media, err := bot.sentMessage(ctx, method, params, chatID, params.ReplyMarkup, true)
		if err != nil {
			return nil, err
		}
		delivered = append(delivered, media)
		if !post.split {
			return delivered, nil
		}
	}
	params := SendMessageParams{
		ChatID:             chatID,
		Text:               post.caption,
		Entities:           post.entities,
		ReplyMarkup:        markup,
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
		ProtectContent:     protect,
	}
	if len(params.Entities) == 0 {
		params.ParseMode = "HTML"
	}
	msg, err := bot.sentMessage(ctx, "sendMessage", params, chatID, markup, true)
	if err != nil {
		return delivered, err
	}
	return append(delivered, msg), nil
}
