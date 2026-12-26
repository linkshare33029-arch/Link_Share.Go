package main

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"unicode"
)

// normalizeChatID accepts Telegram's common positive channel/supergroup forms
// and returns the canonical negative chat ID used by the Bot API.
func normalizeChatID(raw string) (int64, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return 0, fmt.Errorf("chat ID is empty")
	}
	if !allChatIDDigits(value) {
		return 0, fmt.Errorf("chat ID must contain digits")
	}
	if strings.TrimPrefix(value, "-") == "0" {
		return 0, fmt.Errorf("chat ID cannot be zero")
	}

	normalized := value
	switch {
	case strings.HasPrefix(value, "-100"):
		normalized = value
	case strings.HasPrefix(value, "-"):
		normalized = value
	case strings.HasPrefix(value, "100") && len(value) > 3:
		normalized = "-" + value
	default:
		normalized = "-100" + value
	}

	id, err := strconv.ParseInt(normalized, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("chat ID is out of range: %w", err)
	}
	if id >= 0 {
		return 0, fmt.Errorf("chat ID must identify a group or channel")
	}
	return id, nil
}

func allChatIDDigits(value string) bool {
	if strings.HasPrefix(value, "-") {
		value = strings.TrimPrefix(value, "-")
	}
	if value == "" {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// chatPickerTarget extracts a source chat from a forwarded message, a public
// t.me link, an @username, or a Telegram chat ID. A numeric target is returned
// as chatID; public usernames are returned as username.
func chatPickerTarget(msg *Message) (chatID int64, username string, err error) {
	if msg == nil {
		return 0, "", fmt.Errorf("message is missing")
	}

	forwarded := msg.ForwardFromChat
	if msg.ForwardOrigin != nil {
		if msg.ForwardOrigin.Chat != nil {
			forwarded = msg.ForwardOrigin.Chat
		} else if msg.ForwardOrigin.SenderChat != nil {
			forwarded = msg.ForwardOrigin.SenderChat
		}
	}
	if forwarded != nil {
		if forwarded.Username != "" {
			return 0, "@" + forwarded.Username, nil
		}
		id, parseErr := normalizeForwardedChatID(forwarded.ID)
		return id, "", parseErr
	}

	value := strings.TrimSpace(msg.Text)
	if value == "" {
		value = strings.TrimSpace(msg.Caption)
	}
	if value == "" {
		return 0, "", fmt.Errorf("send a forwarded chat message, public chat link, @username, or chat ID")
	}
	if strings.HasPrefix(value, "@") {
		name := strings.TrimPrefix(value, "@")
		if name == "" || strings.ContainsAny(name, " \t\r\n/") {
			return 0, "", fmt.Errorf("invalid Telegram username")
		}
		return 0, "@" + name, nil
	}

	if strings.Contains(value, "://") || strings.HasPrefix(value, "t.me/") || strings.HasPrefix(value, "telegram.me/") {
		rawURL := value
		if !strings.Contains(rawURL, "://") {
			rawURL = "https://" + rawURL
		}
		parsed, parseErr := url.Parse(rawURL)
		if parseErr != nil {
			return 0, "", fmt.Errorf("invalid Telegram link")
		}
		host := strings.ToLower(parsed.Hostname())
		if host != "t.me" && host != "www.t.me" && host != "telegram.me" && host != "www.telegram.me" {
			return 0, "", fmt.Errorf("only t.me or telegram.me links are supported")
		}
		parts := strings.Split(strings.Trim(parsed.Path, "/"), "/")
		if len(parts) == 0 || parts[0] == "" {
			return 0, "", fmt.Errorf("Telegram link does not identify a chat")
		}
		if parsed.User != nil {
			return 0, "", fmt.Errorf("Telegram links must not contain credentials")
		}
		if parts[0] == "c" {
			if len(parts) < 2 {
				return 0, "", fmt.Errorf("private channel link is missing its chat ID")
			}
			id, parseErr := normalizeChatID(parts[1])
			return id, "", parseErr
		}
		if parts[0] == "joinchat" || strings.HasPrefix(parts[0], "+") {
			return 0, "", fmt.Errorf("private invite links cannot be resolved by chat ID; add the bot to the chat and use its chat ID")
		}
		// Telegram's public preview URLs use /s/<username>/<message_id>.
		// Resolve the channel username rather than treating "s" as the chat.
		if parts[0] == "s" {
			if len(parts) < 2 || parts[1] == "" {
				return 0, "", fmt.Errorf("public preview link is missing its chat username")
			}
			parts = parts[1:]
		}
		return 0, "@" + parts[0], nil
	}

	if allChatIDDigits(value) {
		id, parseErr := normalizeChatID(value)
		return id, "", parseErr
	}
	if strings.ContainsAny(value, " \t\r\n") {
		return 0, "", fmt.Errorf("send one chat link, username, or chat ID")
	}
	if strings.HasPrefix(value, "-") {
		id, parseErr := normalizeChatID(value)
		return id, "", parseErr
	}
	for _, r := range value {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			continue
		}
		return 0, "", fmt.Errorf("unrecognized chat reference")
	}
	return 0, "@" + strings.TrimPrefix(value, "@"), nil
}

func normalizeForwardedChatID(id int64) (int64, error) {
	if id < 0 {
		return id, nil
	}
	return normalizeChatID(strconv.FormatInt(id, 10))
}
