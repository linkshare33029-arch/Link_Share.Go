package main

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
)

var startToken = regexp.MustCompile(`\{(bot_name|bot_mention|user_name|mention|anime)\}`)

// Telegram measures entity spans in UTF-16 units. Expand template variables
// without mutating the shared config or interpreting native captions as HTML.
func startContent(cfg StartConfig, bot, user *User) (string, []json.RawMessage, int) {
	if len(cfg.Entities) == 0 {
		text := renderStartText(cfg, bot, user)
		return text, nil, telegramHTMLLength(text)
	}
	text := cfg.Text
	matches := startToken.FindAllStringIndex(text, -1)
	if len(matches) == 0 {
		return text, PostConfig{CaptionEntities: cfg.Entities}.RawEntities(), telegramTextLength(text)
	}
	type replacement struct {
		start, end, length int
	}
	var edits []replacement
	var out strings.Builder
	var entities []bson.M
	last, offset, written := 0, 0, 0
	for _, m := range matches {
		prefix := text[last:m[0]]
		out.WriteString(prefix)
		n := telegramTextLength(prefix)
		offset += n
		written += n
		token := text[m[0]:m[1]]
		value, link := token, ""
		switch token {
		case "{bot_name}", "{bot_mention}":
			if bot != nil {
				value = bot.FullName()
				if token == "{bot_mention}" && bot.Username != "" {
					link = "https://t.me/" + bot.Username
				}
			}
		case "{user_name}", "{mention}":
			if user != nil {
				value = user.FullName()
				if token == "{mention}" {
					link = fmt.Sprintf("tg://user?id=%d", user.ID)
				}
			}
		case "{anime}":
			value, link = "Lexi Anime", "http://t.me/lexianime"
		}
		size := telegramTextLength(value)
		if link != "" && size > 0 {
			entities = append(entities, bson.M{"type": "text_link", "offset": written, "length": size, "url": link})
		}
		edits = append(edits, replacement{offset, offset + len(token), size})
		out.WriteString(value)
		offset += len(token)
		written += size
		last = m[1]
	}
	out.WriteString(text[last:])
	translate := func(pos int, end bool) int {
		delta := 0
		for _, edit := range edits {
			if pos <= edit.start {
				break
			}
			if pos < edit.end {
				if end {
					return edit.start + delta + edit.length
				}
				return edit.start + delta
			}
			delta += edit.length - (edit.end - edit.start)
		}
		return pos + delta
	}
	for _, original := range cfg.Entities {
		entity := bson.M{}
		for key, value := range original {
			entity[key] = value
		}
		start, _ := original["offset"].(int64)
		length, _ := original["length"].(int64)
		left, right := translate(int(start), false), translate(int(start+length), true)
		if right > left {
			entity["offset"], entity["length"] = left, right-left
			entities = append(entities, entity)
		}
	}
	return out.String(), PostConfig{CaptionEntities: entities}.RawEntities(), written + telegramTextLength(text[last:])
}
