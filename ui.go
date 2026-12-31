package main

import (
	"fmt"
	"html"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	HomePageSize     = 20
	CommandsPageSize = 6
	DefaultStartText = "<b><u>Wᴇʟᴄᴏᴍᴇ</u></b>\n\n<i>✨ Welcome to <b>{bot_mention}</b>!\n\nChoose an option below to explore the available communities and get a fresh invite link.</i>"
)

var htmlTagRe = regexp.MustCompile(`<[^>]*>`)
var whitespaceRe = regexp.MustCompile(`\s+`)

var smallCapsMap = map[rune]rune{
	'a': 'ᴀ', 'b': 'ʙ', 'c': 'ᴄ', 'd': 'ᴅ', 'e': 'ᴇ', 'f': 'ꜰ', 'g': 'ɢ',
	'h': 'ʜ', 'i': 'ɪ', 'j': 'ᴊ', 'k': 'ᴋ', 'l': 'ʟ', 'm': 'ᴍ', 'n': 'ɴ',
	'o': 'ᴏ', 'p': 'ᴘ', 'q': 'ǫ', 'r': 'ʀ', 's': 'ꜱ', 't': 'ᴛ', 'u': 'ᴜ',
	'v': 'ᴠ', 'w': 'ᴡ', 'x': 'x', 'y': 'ʏ', 'z': 'ᴢ',
	'A': 'ᴀ', 'B': 'ʙ', 'C': 'ᴄ', 'D': 'ᴅ', 'E': 'ᴇ', 'F': 'ꜰ', 'G': 'ɢ',
	'H': 'ʜ', 'I': 'ɪ', 'J': 'ᴊ', 'K': 'ᴋ', 'L': 'ʟ', 'M': 'ᴍ', 'N': 'ɴ',
	'O': 'ᴏ', 'P': 'ᴘ', 'Q': 'ǫ', 'R': 'ʀ', 'S': 'ꜱ', 'T': 'ᴛ', 'U': 'ᴜ',
	'V': 'ᴠ', 'W': 'ᴡ', 'X': 'x', 'Y': 'ʏ', 'Z': 'ᴢ',
}

func smallCapsLabel(value string) string {
	var b strings.Builder
	b.Grow(len(value) * 2)
	for _, r := range value {
		if mapped, ok := smallCapsMap[r]; ok {
			b.WriteRune(mapped)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func truncateRunes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if len(s) <= max {
		return s
	}
	for i := range s {
		if max == 0 {
			return s[:i]
		}
		max--
	}
	return s
}

func telegramTextLength(value string) int {
	length := utf8.RuneCountInString(value)
	if length != len(value) {
		for _, r := range value {
			if r > 0xffff {
				length++
			}
		}
	}
	return length
}

func telegramHTMLLength(value string) int {
	plain := html.UnescapeString(htmlTagRe.ReplaceAllString(value, ""))
	return telegramTextLength(plain)
}

func isValidHTTPURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return false
	}
	if u.User != nil {
		return false
	}
	return true
}

func renderStartText(cfg StartConfig, botInfo *User, user *User) string {
	value := strings.TrimSpace(cfg.Text)
	if value == "" {
		if botInfo == nil {
			value = "<i>✨ Welcome! Choose an option below to continue.</i>"
		} else {
			name := html.EscapeString(botInfo.FullName())
			mention := name
			if botInfo.Username != "" {
				mention = fmt.Sprintf(`<a href="https://t.me/%s">%s</a>`, html.EscapeString(botInfo.Username), name)
			}
			value = strings.ReplaceAll(DefaultStartText, "{bot_mention}", mention)
		}
	}
	if botInfo == nil {
		return value
	}
	botName := html.EscapeString(botInfo.FullName())
	botMention := botName
	if botInfo.Username != "" {
		botMention = fmt.Sprintf(`<a href="https://t.me/%s">%s</a>`, html.EscapeString(botInfo.Username), botName)
	}
	anime := `<a href="http://t.me/lexianime">Lexi Anime</a>`
	userName := ""
	mention := ""
	if user != nil {
		userName = html.EscapeString(user.FullName())
		mention = fmt.Sprintf(`<a href="tg://user?id=%d">%s</a>`, user.ID, userName)
	}
	return strings.NewReplacer(
		"{bot_name}", botName,
		"{bot_mention}", botMention,
		"{user_name}", userName,
		"{mention}", mention,
		"{anime}", anime,
	).Replace(value)
}

func startConfigKeyboard(cfg StartConfig) *InlineKeyboardMarkup {
	rows := make([][]InlineKeyboardButton, 0)
	pairs := [][2]int{{1, 2}, {3, 4}}
	for _, pair := range pairs {
		var row []InlineKeyboardButton
		for _, idx := range pair {
			label, rawURL := cfg.Button(idx)
			label = strings.TrimSpace(label)
			rawURL = strings.TrimSpace(rawURL)
			if label != "" && isValidHTTPURL(rawURL) {
				row = append(row, InlineKeyboardButton{
					Text: truncateRunes(label, 64),
					URL:  rawURL,
				})
			}
		}
		if len(row) > 0 {
			rows = append(rows, row)
		}
	}
	if cfg.IsAboutEnabled() {
		rows = append(rows, []InlineKeyboardButton{
			{Text: smallCapsLabel("About"), CallbackData: "start:about"},
		})
	}
	return &InlineKeyboardMarkup{InlineKeyboard: rows}
}

func startSettingsKeyboard(backCallback string, cfg StartConfig) *InlineKeyboardMarkup {
	aboutAction := "startcfg:about_enable"
	if cfg.IsAboutEnabled() {
		aboutAction = "startcfg:about_disable"
	}
	rows := [][]InlineKeyboardButton{
		{
			{Text: smallCapsLabel("Caption"), CallbackData: "startcfg:caption"},
			{Text: smallCapsLabel("Media"), CallbackData: "startcfg:media"},
		},
		{
			{Text: smallCapsLabel("Buttons"), CallbackData: "startcfg:buttons"},
			{Text: smallCapsLabel("About"), CallbackData: aboutAction},
		},
	}
	if backCallback != "" {
		rows = append(rows, []InlineKeyboardButton{
			{Text: "❮❮ " + smallCapsLabel("Back"), CallbackData: backCallback},
		})
	}
	return &InlineKeyboardMarkup{InlineKeyboard: rows}
}

func startSettingsBody(cfg StartConfig) string {
	captionStatus := "Default ✨"
	if strings.TrimSpace(cfg.Text) != "" {
		captionStatus = "Added ✅"
	}
	mediaStatus := "None ❌"
	if cfg.MediaFileID != nil && *cfg.MediaFileID != "" {
		mediaStatus = "Added ✅"
	}
	aboutStatus := "Disabled ❌"
	if cfg.IsAboutEnabled() {
		aboutStatus = "Enabled ✅"
	}
	return fmt.Sprintf(
		"<b><u>Sᴛᴀʀᴛ ᴍᴇꜱꜱᴀɢᴇ</u></b>\n\n"+
			"<i>Choose the caption, media and buttons for the Start page.</i>\n\n"+
			"<i>Caption: %s</i>\n"+
			"<i>Media: %s</i>\n"+
			"<i>About: %s</i>",
		captionStatus, mediaStatus, aboutStatus,
	)
}

func startSubmenuKeyboard(kind string, cfg StartConfig) *InlineKeyboardMarkup {
	rows := make([][]InlineKeyboardButton, 0)
	if kind == "caption" {
		hasVal := strings.TrimSpace(cfg.Text) != ""
		firstText := "✚ " + smallCapsLabel("Add")
		if hasVal {
			firstText = smallCapsLabel("Edit")
		}
		rows = [][]InlineKeyboardButton{
			{
				{Text: firstText, CallbackData: "startcfg:caption_edit"},
				{Text: smallCapsLabel("See"), CallbackData: "startcfg:caption_show"},
			},
			{
				{Text: smallCapsLabel("Default"), CallbackData: "startcfg:caption_default"},
			},
		}
	} else {
		hasVal := cfg.MediaFileID != nil && *cfg.MediaFileID != ""
		row := []InlineKeyboardButton{
			{Text: "✚ " + smallCapsLabel("Add"), CallbackData: "startcfg:media_edit"},
		}
		if hasVal {
			row = append(row, InlineKeyboardButton{
				Text: smallCapsLabel("Remove"), CallbackData: "startcfg:media_remove",
			})
		}
		rows = [][]InlineKeyboardButton{row}
	}
	rows = append(rows, []InlineKeyboardButton{
		{Text: "❮❮ " + smallCapsLabel("Back"), CallbackData: "startcfg:home"},
	})
	return &InlineKeyboardMarkup{InlineKeyboard: rows}
}

func startButtonsBody(cfg StartConfig) string {
	lines := []string{
		"<b><u>Sᴛᴀʀᴛ ʙᴜᴛᴛᴏɴꜱ</u></b>",
		"",
		"<i>Choose which buttons appear below the Start message.</i>",
		"",
	}
	for i := 1; i <= 4; i++ {
		lbl, u := cfg.Button(i)
		status := "OFF ❌"
		if strings.TrimSpace(lbl) != "" && strings.TrimSpace(u) != "" {
			status = "ON ✅"
		}
		lines = append(lines, fmt.Sprintf("<i>Button %d: %s</i>", i, status))
	}
	return strings.Join(lines, "\n")
}

func startButtonsKeyboard(cfg StartConfig) *InlineKeyboardMarkup {
	rows := make([][]InlineKeyboardButton, 0)
	for _, pair := range [][2]int{{1, 2}, {3, 4}} {
		var row []InlineKeyboardButton
		for _, idx := range pair {
			lbl, u := cfg.Button(idx)
			status := "OFF ❌"
			if strings.TrimSpace(lbl) != "" && strings.TrimSpace(u) != "" {
				status = "ON ✅"
			}
			row = append(row, InlineKeyboardButton{
				Text:         smallCapsLabel(fmt.Sprintf("%d %s", idx, status)),
				CallbackData: fmt.Sprintf("startcfg:button%d", idx),
			})
		}
		rows = append(rows, row)
	}
	rows = append(rows, []InlineKeyboardButton{
		{Text: "❮❮ " + smallCapsLabel("Back"), CallbackData: "startcfg:home"},
	})
	return &InlineKeyboardMarkup{InlineKeyboard: rows}
}

func shouldShowAddChatButton(backCallback string) bool {
	return backCallback != "allsettings:chats"
}

func homeActionForBackCallback(backCallback string) string {
	if backCallback == "allsettings:chats" {
		return "addedchats"
	}
	return ""
}

func shouldRefreshHomePanel(action string) bool {
	return action == "" || action == "addedchats"
}

func restoredHomeAction(pickerAction, backCallback string) string {
	switch pickerAction {
	case "replace":
		return "detail"
	case "add_from_chatsroot":
		return "chatsroot"
	default:
		return homeActionForBackCallback(backCallback)
	}
}

func isPickerBackCallback(state *UIStateDoc, callback string) bool {
	if state == nil {
		return false
	}
	switch state.Action {
	case "replace":
		return callback == "chat:"+state.TargetCode
	case "add_from_chatsroot":
		return callback == "allsettings:chatsroot"
	case "add_from_home":
		return callback == "home"
	default:
		return false
	}
}

// Render only the visible page under a read lock. No full catalogue copy
// or network operation occurs while holding the lock.
func (s *Store) chatKeyboard(page int, back string, add bool) *InlineKeyboardMarkup {
	s.cacheMu.RLock()
	defer s.cacheMu.RUnlock()
	return mainKeyboard(s.chatsOrdered, page, back, add)
}

func (s *Store) chatPages() int {
	s.cacheMu.RLock()
	defer s.cacheMu.RUnlock()
	return (len(s.chatsOrdered) + HomePageSize - 1) / HomePageSize
}

func mainKeyboard(items []ChatDoc, page int, backCallback string, showAdd bool) *InlineKeyboardMarkup {
	totalPages := (len(items) + HomePageSize - 1) / HomePageSize
	if totalPages < 1 {
		totalPages = 1
	}
	if page < 0 {
		page = 0
	}
	if page >= totalPages {
		page = totalPages - 1
	}
	start := page * HomePageSize
	end := start + HomePageSize
	if end > len(items) {
		end = len(items)
	}
	visible := items[start:end]

	rows := make([][]InlineKeyboardButton, 0, (len(visible)+1)/2+3)
	buttons := make([]InlineKeyboardButton, len(visible))
	for i, item := range visible {
		buttons[i] = InlineKeyboardButton{
			Text:         truncateRunes(item.Title, 64),
			CallbackData: "chat:" + item.Code,
		}
	}
	for i := 0; i < len(buttons); i += 2 {
		end := min(i+2, len(buttons))
		rows = append(rows, buttons[i:end:end])
	}
	if totalPages > 1 {
		var nav []InlineKeyboardButton
		if page > 0 {
			nav = append(nav, InlineKeyboardButton{
				Text: smallCapsLabel("Previous"), CallbackData: fmt.Sprintf("home:page:%d", page-1),
			})
		}
		if page < totalPages-1 {
			nav = append(nav, InlineKeyboardButton{
				Text: smallCapsLabel("Next"), CallbackData: fmt.Sprintf("home:page:%d", page+1),
			})
		}
		if len(nav) > 0 {
			rows = append(rows, nav)
		}
	}
	if showAdd {
		rows = append(rows, []InlineKeyboardButton{
			{Text: "✚ " + smallCapsLabel("Add"), CallbackData: "add"},
		})
	}
	if backCallback != "" {
		rows = append(rows, []InlineKeyboardButton{
			{Text: "❮❮ " + smallCapsLabel("Back"), CallbackData: backCallback},
		})
	}
	return &InlineKeyboardMarkup{InlineKeyboard: rows}
}

func settingsKeyboard(backCallback string) *InlineKeyboardMarkup {
	rows := [][]InlineKeyboardButton{
		{
			{Text: smallCapsLabel("Default"), CallbackData: "cfg:default"},
			{Text: smallCapsLabel("Media"), CallbackData: "cfg:media"},
		},
		{
			{Text: smallCapsLabel("Caption"), CallbackData: "cfg:caption"},
			{Text: smallCapsLabel("Button"), CallbackData: "cfg:button"},
		},
	}
	if backCallback != "" {
		rows = append(rows, []InlineKeyboardButton{
			{Text: "❮❮ " + smallCapsLabel("Back"), CallbackData: backCallback},
		})
	}
	return &InlineKeyboardMarkup{InlineKeyboard: rows}
}

func chatDetailBody(item ChatDoc, deepLink string) string {
	return fmt.Sprintf(
		"<b><u>Cʜᴀᴛ ᴅᴇᴛᴀɪʟꜱ</u></b>\n\n<i>Chat: %s\n\nShare this link to send invitations to this chat.\n%s</i>",
		html.EscapeString(item.Title),
		html.EscapeString(deepLink),
	)
}

func pickerPanelKeyboard(backCallback string) *InlineKeyboardMarkup {
	if backCallback == "" {
		backCallback = "home"
	}
	return &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{
		{{Text: "❮❮ " + smallCapsLabel("Back"), CallbackData: backCallback}},
	}}
}

func detailKeyboard(code, backCallback string) *InlineKeyboardMarkup {
	if strings.TrimSpace(backCallback) == "" {
		backCallback = "home"
	}
	return &InlineKeyboardMarkup{
		InlineKeyboard: [][]InlineKeyboardButton{
			{{Text: smallCapsLabel("Replace Chat"), CallbackData: "replace:" + code}},
			{{Text: "❮❮ " + smallCapsLabel("Back"), CallbackData: backCallback}},
		},
	}
}

func homeText() string {
	return "<b><u>Aᴅᴅᴇᴅ ᴄʜᴀᴛꜱ</u></b>\n\n<i>Select a chat to view its link or replace the destination.</i>"
}

func chatsRootBody() string {
	return "<b><u>Cʜᴀᴛꜱ</u></b>\n\n<i>Manage your saved channels and groups used for invite-link delivery.</i>"
}

func chatsRootKeyboard() *InlineKeyboardMarkup {
	return &InlineKeyboardMarkup{
		InlineKeyboard: [][]InlineKeyboardButton{
			{
				{Text: "✚ " + smallCapsLabel("Add"), CallbackData: "add"},
				{Text: smallCapsLabel("Added Chats"), CallbackData: "allsettings:addedchats"},
			},
			{{Text: "❮❮ " + smallCapsLabel("Back"), CallbackData: "allsettings:home"}},
		},
	}
}

func allSettingsKeyboard(includeBack bool) *InlineKeyboardMarkup {
	rows := [][]InlineKeyboardButton{
		{
			{Text: smallCapsLabel("Start"), CallbackData: "allsettings:start"},
			{Text: smallCapsLabel("Chats"), CallbackData: "allsettings:chats"},
		},
		{{Text: smallCapsLabel("Links Post"), CallbackData: "allsettings:links"}},
	}
	if includeBack {
		rows = append(rows, []InlineKeyboardButton{
			{Text: "❮❮ " + smallCapsLabel("Back"), CallbackData: "allsettings:back"},
		})
	}
	return &InlineKeyboardMarkup{InlineKeyboard: rows}
}

func allSettingsBody(botInfo *User) string {
	botName := html.EscapeString(botInfo.FullName())
	botMention := botName
	if botInfo.Username != "" {
		botMention = fmt.Sprintf(`<a href="https://t.me/%s">%s</a>`, html.EscapeString(botInfo.Username), botName)
	}
	return fmt.Sprintf(
		"<b><u>Sᴇᴛᴛɪɴɢꜱ</u></b>\n\n<i>✰ Name: %s</i>\n\n<i>Manage the Start page, saved chats and invite posts.</i>",
		botMention,
	)
}

type ownerCmdEntry struct {
	Cmd  string
	Desc string
}

var ownerCommandsList = []ownerCmdEntry{
	{"/start", "Open the public Start page."},
	{"/owner", "Open the owner panel."},
	{"/admin", "Open the owner panel."},
	{"/settings", "Open all bot settings."},
	{"/set", "Configure the Links Post caption, media and button."},
	{"/setstart", "Configure the Start page caption, media and buttons."},
	{"/broadcast", "Broadcast a message to all saved users."},
	{"/pbroadcast", "Broadcast and pin a message for all users."},
	{"/all_info", "List saved chats, IDs and full deep links."},
	{"/commands", "Browse this owner command guide."},
	{"/cancel", "Cancel the active broadcast task."},
}

func commandsPage(page int) (string, *InlineKeyboardMarkup, int) {
	total := (len(ownerCommandsList) + CommandsPageSize - 1) / CommandsPageSize
	if total < 1 {
		total = 1
	}
	if page < 0 {
		page = 0
	}
	if page >= total {
		page = total - 1
	}
	start := page * CommandsPageSize
	end := start + CommandsPageSize
	if end > len(ownerCommandsList) {
		end = len(ownerCommandsList)
	}
	selected := ownerCommandsList[start:end]

	var lines []string
	for _, entry := range selected {
		lines = append(lines, fmt.Sprintf("<b>%s</b> — %s", html.EscapeString(entry.Cmd), html.EscapeString(entry.Desc)))
	}
	body := fmt.Sprintf("<b><u>Oᴡɴᴇʀ ᴄᴏᴍᴍᴀɴᴅꜱ</u></b>\n\n<i>%s</i>\n\n<i>Page %d of %d</i>", strings.Join(lines, "\n"), page+1, total)

	rows := make([][]InlineKeyboardButton, 0)
	var nav []InlineKeyboardButton
	if page > 0 {
		nav = append(nav, InlineKeyboardButton{
			Text: smallCapsLabel("Previous"), CallbackData: fmt.Sprintf("commands:page:%d", page-1),
		})
	}
	if page < total-1 {
		nav = append(nav, InlineKeyboardButton{
			Text: smallCapsLabel("Next"), CallbackData: fmt.Sprintf("commands:page:%d", page+1),
		})
	}
	if len(nav) > 0 {
		rows = append(rows, nav)
	}
	rows = append(rows, []InlineKeyboardButton{{
		Text:         "❮❮ " + smallCapsLabel("Back"),
		CallbackData: "allsettings:home",
	}})
	return body, &InlineKeyboardMarkup{InlineKeyboard: rows}, page
}
