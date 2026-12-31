package main

import (
	"fmt"
	"strings"
	"testing"
)

func TestOwnerPanelButtonLayout(t *testing.T) {
	keyboard := allSettingsKeyboard(false)
	if len(keyboard.InlineKeyboard) != 2 {
		t.Fatalf("root panel should have two button rows, got %d", len(keyboard.InlineKeyboard))
	}
	if len(keyboard.InlineKeyboard[0]) != 2 ||
		keyboard.InlineKeyboard[0][0].CallbackData != "allsettings:start" ||
		keyboard.InlineKeyboard[0][1].CallbackData != "allsettings:chats" {
		t.Fatalf("first row should contain Start and Chats: %#v", keyboard.InlineKeyboard[0])
	}
	if len(keyboard.InlineKeyboard[1]) != 1 ||
		keyboard.InlineKeyboard[1][0].CallbackData != "allsettings:links" {
		t.Fatalf("bottom row should contain only Links Post: %#v", keyboard.InlineKeyboard[1])
	}
	if keyboard.InlineKeyboard[1][0].Text != smallCapsLabel("Links Post") {
		t.Fatalf("internal UI labels must use small-caps mapping")
	}
}

func TestCommandSubpageHasFixedParentBack(t *testing.T) {
	_, keyboard, _ := commandsPage(0)
	if len(keyboard.InlineKeyboard) == 0 {
		t.Fatal("command panel must include a Back button")
	}
	last := keyboard.InlineKeyboard[len(keyboard.InlineKeyboard)-1]
	if len(last) != 1 || last[0].CallbackData != "allsettings:home" {
		t.Fatalf("command Back button must map to All Settings root: %#v", last)
	}
	if !strings.HasPrefix(last[0].Text, "❮❮ ") {
		t.Fatalf("Back button prefix missing: %q", last[0].Text)
	}
}

func TestDetailBackUsesExactParent(t *testing.T) {
	keyboard := detailKeyboard("code123", "home")
	if len(keyboard.InlineKeyboard) != 2 {
		t.Fatalf("chat details should have Replace and Back rows, got %#v", keyboard.InlineKeyboard)
	}
	last := keyboard.InlineKeyboard[1][0]
	if last.CallbackData != "home" {
		t.Fatalf("Back callback = %q, want immediate parent home", last.CallbackData)
	}
	if !strings.HasPrefix(last.Text, "❮❮ ") {
		t.Fatalf("Back button prefix missing: %q", last.Text)
	}
}

func TestPanelBodyHeadingAndItalicBody(t *testing.T) {
	bot := &User{ID: 7, FirstName: "Nino", Username: "nino"}
	bodies := []string{
		allSettingsBody(bot),
		homeText(),
		chatsRootBody(),
		chatDetailBody(ChatDoc{Title: "Example"}, "https://t.me/nino?start=code"),
	}
	for i, body := range bodies {
		if !strings.Contains(body, "<b><u>") || !strings.Contains(body, "</u></b>\n\n<i>") {
			t.Errorf("panel %d must use an uppercase bold-underlined heading and italic body: %s", i, body)
		}
	}
}

func TestPanelBodiesMeetMinimumMeaningfulLength(t *testing.T) {
	bot := &User{ID: 7, FirstName: "Nino", Username: "nino"}
	cfg := StartConfig{}
	commandBody, _, _ := commandsPage(0)
	bodies := []string{
		allSettingsBody(bot),
		homeText(),
		chatsRootBody(),
		chatDetailBody(ChatDoc{Title: "Example"}, "https://t.me/nino?start=code"),
		startSettingsBody(cfg),
		startButtonsBody(cfg),
		commandBody,
	}
	for i, body := range bodies {
		if got := telegramHTMLLength(body); got < 48 {
			t.Errorf("panel %d renders to %d characters; want at least 48 meaningful characters: %s", i, got, body)
		}
	}
}

func TestChatDetailBackReturnsToImmediateChatListParent(t *testing.T) {
	keyboard := detailKeyboard("code123", "home")
	last := keyboard.InlineKeyboard[len(keyboard.InlineKeyboard)-1][0]
	if last.CallbackData != "home" {
		t.Fatalf("detail Back callback = %q, want immediate parent home", last.CallbackData)
	}
}

func TestMainKeyboardPreservesDestinationNames(t *testing.T) {
	keyboard := mainKeyboard([]ChatDoc{{Title: "Example Channel"}}, 0, "", false)
	if len(keyboard.InlineKeyboard) != 1 || len(keyboard.InlineKeyboard[0]) != 1 {
		t.Fatalf("unexpected chat keyboard shape: %#v", keyboard.InlineKeyboard)
	}
	if got := keyboard.InlineKeyboard[0][0].Text; got != "Example Channel" {
		t.Fatalf("chat title was reformatted: got %q", got)
	}
}

func TestStartButtonControlsUseInternalSmallCaps(t *testing.T) {
	keyboard := startButtonsKeyboard(StartConfig{})
	if len(keyboard.InlineKeyboard) < 2 {
		t.Fatalf("expected button rows and Back row: %#v", keyboard.InlineKeyboard)
	}
	for _, row := range keyboard.InlineKeyboard[:2] {
		for _, button := range row {
			if button.Text != smallCapsLabel(button.Text) {
				t.Errorf("internal button label is not small-caps: %q", button.Text)
			}
		}
	}
}

func TestStartConfigKeyboardKeepsOnlyValidExternalButtons(t *testing.T) {
	disabled := false
	cfg := StartConfig{
		AboutEnabled: &disabled,
		Button1Text:  "Visit Website",
		Button1URL:   "https://example.com",
		Button2Text:  "Invalid URL",
		Button2URL:   "javascript:alert(1)",
		Button3Text:  "Open Docs",
		Button3URL:   "https://docs.example.com",
	}
	keyboard := startConfigKeyboard(cfg)
	if len(keyboard.InlineKeyboard) != 2 || len(keyboard.InlineKeyboard[0]) != 1 || len(keyboard.InlineKeyboard[1]) != 1 {
		t.Fatalf("expected two rows containing the valid external buttons, got %#v", keyboard.InlineKeyboard)
	}
	if keyboard.InlineKeyboard[0][0].Text != "Visit Website" || keyboard.InlineKeyboard[0][0].URL != "https://example.com" {
		t.Errorf("first external button was changed: %#v", keyboard.InlineKeyboard[0][0])
	}
	if keyboard.InlineKeyboard[1][0].Text != "Open Docs" || keyboard.InlineKeyboard[1][0].URL != "https://docs.example.com" {
		t.Errorf("third external button was changed: %#v", keyboard.InlineKeyboard[1][0])
	}
}

func TestPickerPanelKeyboardAlwaysHasFixedBackTarget(t *testing.T) {
	keyboard := pickerPanelKeyboard("")
	if len(keyboard.InlineKeyboard) != 1 || len(keyboard.InlineKeyboard[0]) != 1 {
		t.Fatalf("picker panel should contain exactly one Back button: %#v", keyboard)
	}
	back := keyboard.InlineKeyboard[0][0]
	if back.CallbackData != "home" {
		t.Fatalf("empty parent should use the fixed home fallback, got %q", back.CallbackData)
	}
	if !strings.HasPrefix(back.Text, "❮❮ ") {
		t.Fatalf("Back prefix missing from %q", back.Text)
	}
}

func TestStartSettingsKeyboardBackUsesProvidedParent(t *testing.T) {
	keyboard := startSettingsKeyboard("allsettings:home", StartConfig{})
	last := keyboard.InlineKeyboard[len(keyboard.InlineKeyboard)-1]
	if len(last) != 1 || last[0].CallbackData != "allsettings:home" {
		t.Fatalf("Back must target the exact provided parent: %#v", last)
	}
	if !strings.HasPrefix(last[0].Text, "❮❮ ") {
		t.Fatalf("Back prefix missing from %q", last[0].Text)
	}
}

func TestMainKeyboardPaginationAndClamping(t *testing.T) {
	items := make([]ChatDoc, 25)
	for i := range items {
		items[i] = ChatDoc{Title: fmt.Sprintf("Chat %02d", i+1), Code: fmt.Sprintf("code-%02d", i+1)}
	}
	first := mainKeyboard(items, 0, "", false)
	if len(first.InlineKeyboard) != 11 {
		t.Fatalf("first page should contain 10 chat rows and one navigation row, got %d rows", len(first.InlineKeyboard))
	}
	if first.InlineKeyboard[0][0].Text != "Chat 01" || first.InlineKeyboard[9][1].Text != "Chat 20" {
		t.Fatalf("first page contains unexpected chats: %#v", first.InlineKeyboard)
	}
	last := mainKeyboard(items, 99, "", false)
	if len(last.InlineKeyboard) != 4 {
		t.Fatalf("clamped last page should contain 3 chat rows and one navigation row, got %d rows", len(last.InlineKeyboard))
	}
	if last.InlineKeyboard[0][0].Text != "Chat 21" || last.InlineKeyboard[2][0].Text != "Chat 25" {
		t.Fatalf("last page contains unexpected chats: %#v", last.InlineKeyboard)
	}
}

func TestCommandsPageClampsAndKeepsRootBack(t *testing.T) {
	firstBody, firstKeyboard, firstPage := commandsPage(-5)
	if firstPage != 0 || !strings.Contains(firstBody, "Page 1 of") {
		t.Fatalf("negative page was not clamped to first page: page=%d body=%q", firstPage, firstBody)
	}
	lastBody, lastKeyboard, lastPage := commandsPage(100)
	if lastPage != 1 || !strings.Contains(lastBody, "Page 2 of 2") {
		t.Fatalf("out-of-range page was not clamped to last page: page=%d body=%q", lastPage, lastBody)
	}
	for _, keyboard := range []*InlineKeyboardMarkup{firstKeyboard, lastKeyboard} {
		lastRow := keyboard.InlineKeyboard[len(keyboard.InlineKeyboard)-1]
		if len(lastRow) != 1 || lastRow[0].CallbackData != "allsettings:home" {
			t.Fatalf("command pages must keep the fixed root Back target: %#v", lastRow)
		}
	}
}

func TestSmallCapsLabelPreservesUnsupportedCharacters(t *testing.T) {
	if got, want := smallCapsLabel("Add X-2!"), "ᴀᴅᴅ x-2!"; got != want {
		t.Fatalf("smallCapsLabel() = %q, want %q", got, want)
	}
}

func TestDefaultStartAndAboutPanelsUseRequiredFormatting(t *testing.T) {
	bot := &User{ID: 7, FirstName: "<Bot>", Username: "example_bot"}
	start := renderStartText(StartConfig{}, bot, nil)
	if !strings.Contains(start, "<i>✨ Welcome to <b>") || !strings.Contains(start, "</b>!\n\nChoose an option") {
		t.Fatalf("default Start text is missing the required heading/body formatting: %s", start)
	}
	if strings.Contains(start, "<Bot>") {
		t.Fatalf("default Start text did not escape the bot name: %s", start)
	}

	about := renderAbout(bot)
	if !strings.Contains(about, "<b><u>Aʙᴏᴜᴛ ᴍᴇ</u></b>\n\n<i>") ||
		!strings.Contains(about, "<i><b>Information</b>\n<b>") {
		t.Fatalf("About text is missing the required heading/body formatting: %s", about)
	}
	if strings.Contains(about, "<Bot>") {
		t.Fatalf("About text did not escape the bot name: %s", about)
	}
}

func TestStartSubmenuKeyboardOptionsAndBack(t *testing.T) {
	caption := startSubmenuKeyboard("caption", StartConfig{})
	if len(caption.InlineKeyboard) != 3 {
		t.Fatalf("caption submenu should contain Add/See, Default and Back rows: %#v", caption)
	}
	if caption.InlineKeyboard[0][0].CallbackData != "startcfg:caption_edit" ||
		caption.InlineKeyboard[0][1].CallbackData != "startcfg:caption_show" {
		t.Fatalf("caption submenu actions are incorrect: %#v", caption.InlineKeyboard[0])
	}
	if !strings.HasPrefix(caption.InlineKeyboard[0][0].Text, "✚ ") {
		t.Fatalf("Add prefix missing: %q", caption.InlineKeyboard[0][0].Text)
	}
	if caption.InlineKeyboard[2][0].CallbackData != "startcfg:home" {
		t.Fatalf("caption submenu Back target is incorrect: %#v", caption.InlineKeyboard[2])
	}

	mediaType := "photo"
	media := startSubmenuKeyboard("media", StartConfig{MediaFileID: stringPtrForTest("file"), MediaType: &mediaType})
	if len(media.InlineKeyboard) != 2 || len(media.InlineKeyboard[0]) != 2 {
		t.Fatalf("media submenu should show Add and Remove when media exists: %#v", media)
	}
	if media.InlineKeyboard[0][1].CallbackData != "startcfg:media_remove" {
		t.Fatalf("media Remove action missing: %#v", media.InlineKeyboard[0])
	}
}

func stringPtrForTest(value string) *string {
	return &value
}

func TestSettingsAndChatsRootKeyboardsHaveExpectedNavigation(t *testing.T) {
	settings := settingsKeyboard("allsettings:home")
	if len(settings.InlineKeyboard) != 3 {
		t.Fatalf("settings panel should contain two setting rows and Back: %#v", settings)
	}
	if settings.InlineKeyboard[2][0].CallbackData != "allsettings:home" ||
		!strings.HasPrefix(settings.InlineKeyboard[2][0].Text, "❮❮ ") {
		t.Fatalf("settings Back button is incorrect: %#v", settings.InlineKeyboard[2])
	}

	chats := chatsRootKeyboard()
	if len(chats.InlineKeyboard) != 2 || len(chats.InlineKeyboard[0]) != 2 {
		t.Fatalf("Chats root should contain Add/Added Chats and Back: %#v", chats)
	}
	if chats.InlineKeyboard[0][0].Text != "✚ "+smallCapsLabel("Add") ||
		chats.InlineKeyboard[0][0].CallbackData != "add" ||
		chats.InlineKeyboard[0][1].Text != smallCapsLabel("Added Chats") ||
		chats.InlineKeyboard[0][1].CallbackData != "allsettings:addedchats" ||
		chats.InlineKeyboard[1][0].CallbackData != "allsettings:home" {
		t.Fatalf("Chats root buttons are incorrect: %#v", chats.InlineKeyboard)
	}

	root := allSettingsKeyboard(false)
	if len(root.InlineKeyboard) != 2 ||
		root.InlineKeyboard[1][0].CallbackData != "allsettings:links" ||
		root.InlineKeyboard[1][0].Text != smallCapsLabel("Links Post") {
		t.Fatalf("Links Post must be the bottom button on the root panel: %#v", root.InlineKeyboard)
	}
	withBack := allSettingsKeyboard(true)
	if len(withBack.InlineKeyboard) != 3 ||
		withBack.InlineKeyboard[1][0].CallbackData != "allsettings:links" ||
		withBack.InlineKeyboard[2][0].CallbackData != "allsettings:back" {
		t.Fatalf("All Settings button order or Back row is incorrect: %#v", withBack.InlineKeyboard)
	}
}

func TestTruncateRunesBoundaries(t *testing.T) {
	tests := []struct {
		input string
		max   int
		want  string
	}{
		{input: "abc", max: 5, want: "abc"},
		{input: "abc", max: 3, want: "abc"},
		{input: "abcdef", max: 3, want: "abc"},
		{input: "abc", max: 0, want: ""},
	}
	for _, tt := range tests {
		if got := truncateRunes(tt.input, tt.max); got != tt.want {
			t.Errorf("truncateRunes(%q, %d) = %q, want %q", tt.input, tt.max, got, tt.want)
		}
	}
}

func TestDetailKeyboardDefaultsBlankParent(t *testing.T) {
	for _, parent := range []string{"", "   "} {
		keyboard := detailKeyboard("code", parent)
		if len(keyboard.InlineKeyboard) != 2 || keyboard.InlineKeyboard[1][0].CallbackData != "home" {
			t.Errorf("detailKeyboard(%q) did not use the root Back target: %#v", parent, keyboard)
		}
	}
}

func TestSettingsBackCallbackUsesFixedOwnerParent(t *testing.T) {
	if got := settingsBackCallback(nil); got != "" {
		t.Fatalf("nil settings state Back callback = %q, want empty", got)
	}
	if got := settingsBackCallback(&UIStateDoc{}); got != "" {
		t.Fatalf("standalone settings Back callback = %q, want empty", got)
	}
	if got := settingsBackCallback(&UIStateDoc{SettingsRoot: true}); got != "allsettings:home" {
		t.Fatalf("owner settings Back callback = %q, want allsettings:home", got)
	}
}

func TestAddedChatsParentHidesAddButton(t *testing.T) {
	if shouldShowAddChatButton("allsettings:chats") {
		t.Fatal("Added Chats list must not show a duplicate Add button")
	}
	for _, parent := range []string{"", "home", "allsettings:home"} {
		if !shouldShowAddChatButton(parent) {
			t.Errorf("Back target %q should retain the Add button", parent)
		}
	}
}

func TestHomePanelRefreshAndRestoreStateRules(t *testing.T) {
	for _, action := range []string{"", "addedchats"} {
		if !shouldRefreshHomePanel(action) {
			t.Errorf("shouldRefreshHomePanel(%q) = false, want true", action)
		}
	}
	for _, action := range []string{"chatsroot", "detail", "add_picker", "replace_picker"} {
		if shouldRefreshHomePanel(action) {
			t.Errorf("shouldRefreshHomePanel(%q) = true, want false", action)
		}
	}
	if got := homeActionForBackCallback("allsettings:chats"); got != "addedchats" {
		t.Fatalf("homeActionForBackCallback() = %q, want addedchats", got)
	}
	if got := homeActionForBackCallback("home"); got != "" {
		t.Fatalf("root home action = %q, want empty", got)
	}
	for _, tt := range []struct{ picker, back, want string }{
		{picker: "replace", back: "home", want: "detail"},
		{picker: "add_from_chatsroot", back: "allsettings:home", want: "chatsroot"},
		{picker: "add_from_home", back: "allsettings:chats", want: "addedchats"},
		{picker: "add_from_home", back: "", want: ""},
	} {
		if got := restoredHomeAction(tt.picker, tt.back); got != tt.want {
			t.Errorf("restoredHomeAction(%q, %q) = %q, want %q", tt.picker, tt.back, got, tt.want)
		}
	}
}

func TestPickerReplyKeyboardUsesRequiredChatRightsAndRequestIDs(t *testing.T) {
	keyboard, channelRequestID, groupRequestID := pickerReplyKeyboard()
	if keyboard == nil || len(keyboard.Keyboard) != 1 || len(keyboard.Keyboard[0]) != 2 {
		t.Fatalf("picker keyboard must contain only Channel and Group: %#v", keyboard)
	}
	if !keyboard.ResizeKeyboard || keyboard.OneTimeKeyboard {
		t.Fatal("picker keyboard must resize and remain visible until selection or Back")
	}
	channel := keyboard.Keyboard[0][0]
	group := keyboard.Keyboard[0][1]
	if channel.Text != "Cʜᴀɴɴᴇʟ" || group.Text != "Gʀᴏᴜᴘ" {
		t.Fatalf("picker labels = %q, %q", channel.Text, group.Text)
	}
	if channel.RequestChat == nil || group.RequestChat == nil {
		t.Fatal("both picker buttons must request a chat")
	}
	if channel.RequestChat.RequestID != channelRequestID || group.RequestChat.RequestID != groupRequestID ||
		channelRequestID <= 0 || groupRequestID <= 0 || channelRequestID == groupRequestID {
		t.Fatalf("invalid picker request IDs: channel=%d group=%d", channelRequestID, groupRequestID)
	}
	if !channel.RequestChat.ChatIsChannel || group.RequestChat.ChatIsChannel {
		t.Fatal("Channel and Group buttons must request their respective chat types")
	}
	for _, button := range []KeyboardButton{channel, group} {
		request := button.RequestChat
		if request.UserAdministratorRights == nil || !request.UserAdministratorRights.CanManageChat || request.UserAdministratorRights.CanInviteUsers {
			t.Errorf("%s must require the owner to have Manage Chat", button.Text)
		}
		if request.BotAdministratorRights == nil || !request.BotAdministratorRights.CanManageChat || request.BotAdministratorRights.CanInviteUsers {
			t.Errorf("%s must require Manage Chat without Invite Users for the bot", button.Text)
		}
		if !request.RequestTitle || !request.RequestUsername {
			t.Errorf("%s must request the chat title and username", button.Text)
		}
	}
}

func TestIsCurrentPickerRequestRejectsStaleAndUnknownIDs(t *testing.T) {
	state := &UIStateDoc{ChannelRequestID: 101, GroupRequestID: 202}
	for _, id := range []int64{101, 202} {
		if !isCurrentPickerRequest(state, id) {
			t.Errorf("request %d should match the active picker", id)
		}
	}
	for _, id := range []int64{0, 303} {
		if isCurrentPickerRequest(state, id) {
			t.Errorf("request %d must not match the active picker", id)
		}
	}
	if isCurrentPickerRequest(nil, 101) {
		t.Fatal("nil picker state must reject all request IDs")
	}
}

func TestPickerBackCallbackMustMatchItsFixedParent(t *testing.T) {
	if isPickerBackCallback(nil, "home") {
		t.Fatal("nil picker state cannot authorize a Back callback")
	}
	cases := []struct {
		name     string
		state    UIStateDoc
		callback string
		want     bool
	}{
		{name: "add from home", state: UIStateDoc{Action: "add_from_home"}, callback: "home", want: true},
		{name: "add from chats root", state: UIStateDoc{Action: "add_from_chatsroot"}, callback: "allsettings:chatsroot", want: true},
		{name: "replace", state: UIStateDoc{Action: "replace", TargetCode: "abc123"}, callback: "chat:abc123", want: true},
		{name: "wrong parent", state: UIStateDoc{Action: "replace", TargetCode: "abc123"}, callback: "home", want: false},
		{name: "wrong target", state: UIStateDoc{Action: "replace", TargetCode: "abc123"}, callback: "chat:other", want: false},
		{name: "unknown picker action", state: UIStateDoc{Action: "unknown"}, callback: "home", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isPickerBackCallback(&tc.state, tc.callback); got != tc.want {
				t.Fatalf("isPickerBackCallback() = %v, want %v", got, tc.want)
			}
		})
	}
}
