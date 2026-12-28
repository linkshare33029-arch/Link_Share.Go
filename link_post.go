package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
)

// Immutable for the lifetime of a settings snapshot. Only long captions
// need a separate media request before the button-bearing post.
type linkPost struct {
	button string
	media  *linkPayload
	final  linkPayload
	err    error
}

type linkPayload struct {
	method string
	fields string
	markup string
}

// Only build this type from a validated template and JSON-encoded values.
// The Telegram transport can reuse these exact bytes on a confirmed 429.
type encodedLinkPost []byte

func prepareLinkPost(cfg PostConfig) *linkPost {
	post := &linkPost{button: truncateRunes(cfg.Button, 64)}
	if post.button == "" {
		post.button = DefaultButton
	}
	if cfg.Caption == "" {
		cfg.Caption = DefaultCaption
	}
	entities := cfg.RawEntities()
	mode := ""
	if len(entities) == 0 {
		mode = "HTML"
	}
	if cfg.MediaFileID != nil && cfg.MediaType != nil && *cfg.MediaFileID != "" &&
		(*cfg.MediaType == "photo" || *cfg.MediaType == "animation") {
		params := SendMediaParams{}
		method := "sendPhoto"
		if *cfg.MediaType == "photo" {
			params.Photo = *cfg.MediaFileID
		} else {
			method = "sendAnimation"
			params.Animation = *cfg.MediaFileID
		}
		length := telegramTextLength
		if mode == "HTML" {
			length = telegramHTMLLength
		}
		if length(cfg.Caption) <= 1024 {
			params.Caption, params.CaptionEntities, params.ParseMode = cfg.Caption, entities, mode
			post.final, post.err = preparePayload(method, params, post.button)
			return post
		}
		media, err := preparePayload(method, params, "")
		if err != nil {
			post.err = err
			return post
		}
		post.media = &media
	}
	post.final, post.err = preparePayload("sendMessage", SendMessageParams{
		Text:               cfg.Caption,
		Entities:           entities,
		ParseMode:          mode,
		LinkPreviewOptions: &LinkPreviewOptions{IsDisabled: true},
	}, post.button)
	return post
}

// Marshal the normal Telegram structs once. Only cut known boundaries,
// never search or substitute inside owner-provided text or entities.
func preparePayload(method string, params any, button string) (linkPayload, error) {
	raw, err := json.Marshal(params)
	if err != nil {
		return linkPayload{}, err
	}
	fields, ok := bytes.CutPrefix(raw, []byte(`{"chat_id":0,`))
	if !ok || len(fields) == 0 || fields[len(fields)-1] != '}' {
		return linkPayload{}, errors.New("unexpected link post JSON structure")
	}
	p := linkPayload{method: method, fields: string(fields[:len(fields)-1])}
	if button != "" {
		label, err := json.Marshal(button)
		if err != nil {
			return linkPayload{}, err
		}
		p.markup = `,"reply_markup":{"inline_keyboard":[[{"text":` + string(label) + `,"url":`
	}
	return p, nil
}

func (p *linkPayload) encode(chatID int64, invite string, protect bool) (encodedLinkPost, error) {
	var url []byte
	if p.markup != "" {
		var err error
		url, err = json.Marshal(invite)
		if err != nil {
			return nil, err
		}
	}
	// Each concurrent request owns its buffer, including during FloodWait.
	buf := make([]byte, 0, len(p.fields)+len(p.markup)+len(url)+64)
	buf = append(buf, `{"chat_id":`...)
	buf = strconv.AppendInt(buf, chatID, 10)
	buf = append(buf, ',')
	buf = append(buf, p.fields...)
	if protect {
		buf = append(buf, `,"protect_content":true`...)
	}
	if p.markup != "" {
		buf = append(buf, p.markup...)
		buf = append(buf, url...)
		buf = append(buf, `}]]}`...)
	}
	return append(buf, '}'), nil
}

func (s *Store) cachedLinkPost() *linkPost {
	s.cacheMu.RLock()
	defer s.cacheMu.RUnlock()
	if s.postConfig != nil {
		return s.postConfig.prepared
	}
	return nil
}

func (post *linkPost) send(ctx context.Context, bot *Bot, chatID int64, invite string, protect bool) ([]*Message, error) {
	if post.err != nil {
		return nil, post.err
	}
	var delivered []*Message
	if post.media != nil {
		raw, err := post.media.encode(chatID, "", protect)
		if err != nil {
			return nil, err
		}
		media, err := bot.sentMessage(ctx, post.media.method, raw, chatID, nil, true)
		if err != nil {
			return nil, err
		}
		delivered = append(delivered, media)
	}
	raw, err := post.final.encode(chatID, invite, protect)
	if err != nil {
		return delivered, err
	}
	// Only owner panel tracking needs the in-memory keyboard object.
	var markup *InlineKeyboardMarkup
	if tracker, _ := ctx.Value(panelTrackerKey{}).(*panelTracker); tracker != nil {
		markup = &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{
			{{Text: post.button, URL: invite}},
		}}
	}
	msg, err := bot.sentMessage(ctx, post.final.method, raw, chatID, markup, true)
	if err != nil {
		return delivered, err
	}
	return append(delivered, msg), nil
}
