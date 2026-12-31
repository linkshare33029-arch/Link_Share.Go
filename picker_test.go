package main

import "testing"

func TestNormalizeChatID(t *testing.T) {
	tests := []struct {
		input string
		want  int64
	}{
		{"1234567890", -1001234567890},
		{"-1001234567890", -1001234567890},
		{"1001234567890", -1001234567890},
		{"-1234567890", -1234567890},
		{" 1234567890 ", -1001234567890},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got, err := normalizeChatID(tt.input)
			if err != nil {
				t.Fatalf("normalizeChatID(%q): %v", tt.input, err)
			}
			if got != tt.want {
				t.Fatalf("normalizeChatID(%q) = %d, want %d", tt.input, got, tt.want)
			}
		})
	}
}

func TestNormalizeChatIDRejectsInvalidValues(t *testing.T) {
	for _, input := range []string{"", "-", "0", "-0", "abc", "12 34", "9223372036854775808"} {
		if _, err := normalizeChatID(input); err == nil {
			t.Errorf("normalizeChatID(%q) unexpectedly succeeded", input)
		}
	}
}

func TestChatPickerTarget(t *testing.T) {
	tests := []struct {
		name         string
		message      *Message
		wantID       int64
		wantUsername string
		wantErr      bool
	}{
		{
			name:         "public link",
			message:      &Message{Text: "https://t.me/example_group/123"},
			wantUsername: "@example_group",
		},
		{
			name:         "at username",
			message:      &Message{Text: "@example_group"},
			wantUsername: "@example_group",
		},
		{
			name:    "negative channel ID",
			message: &Message{Text: "-1001234567890"},
			wantID:  -1001234567890,
		},
		{
			name:    "plain channel ID",
			message: &Message{Text: "1234567890"},
			wantID:  -1001234567890,
		},
		{
			name:    "positive 100 prefix",
			message: &Message{Text: "1001234567890"},
			wantID:  -1001234567890,
		},
		{
			name:    "private t me c link",
			message: &Message{Text: "https://t.me/c/1234567890/44"},
			wantID:  -1001234567890,
		},
		{
			name:    "forwarded chat ID",
			message: &Message{ForwardFromChat: &Chat{ID: -1001234567890, Type: "channel"}},
			wantID:  -1001234567890,
		},
		{
			name:         "forward origin username",
			message:      &Message{ForwardOrigin: &MessageOrigin{Type: "channel", Chat: &Chat{ID: -1001234567890, Username: "example_group"}}},
			wantUsername: "@example_group",
		},
		{
			name:    "private invite cannot be resolved",
			message: &Message{Text: "https://t.me/+AbCdEfGh"},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotID, gotUsername, err := chatPickerTarget(tt.message)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("chatPickerTarget: %v", err)
			}
			if gotID != tt.wantID {
				t.Errorf("chat ID = %d, want %d", gotID, tt.wantID)
			}
			if gotUsername != tt.wantUsername {
				t.Errorf("username = %q, want %q", gotUsername, tt.wantUsername)
			}
		})
	}
}

func TestPickerReplyKeyboardFilters(t *testing.T) {
	keyboard, _, _ := pickerReplyKeyboard()
	if len(keyboard.Keyboard) != 1 || len(keyboard.Keyboard[0]) != 2 {
		t.Fatalf("expected one chat-options row, got %#v", keyboard.Keyboard)
	}
	wantLabels := []string{"Cʜᴀɴɴᴇʟ", "Gʀᴏᴜᴘ"}
	wantChannels := []bool{true, false}
	for i, button := range keyboard.Keyboard[0] {
		if button.Text != wantLabels[i] {
			t.Errorf("button %d text = %q, want %q", i, button.Text, wantLabels[i])
		}
		req := button.RequestChat
		if req == nil {
			t.Fatalf("button %d has no request_chat payload", i)
		}
		if req.ChatIsChannel != wantChannels[i] {
			t.Errorf("button %d chat_is_channel = %v, want %v", i, req.ChatIsChannel, wantChannels[i])
		}
		if req.UserAdministratorRights == nil || !req.UserAdministratorRights.CanManageChat || req.UserAdministratorRights.CanInviteUsers {
			t.Errorf("button %d must require user can_manage_chat", i)
		}
		if req.BotAdministratorRights == nil || !req.BotAdministratorRights.CanManageChat || req.BotAdministratorRights.CanInviteUsers {
			t.Errorf("button %d must require bot manage rights without invite rights", i)
		}
	}
}

func TestChatPickerTargetRejectsMalformedInputsAndSupportsOrigins(t *testing.T) {
	tests := []struct {
		name         string
		message      *Message
		wantID       int64
		wantUsername string
		wantErr      bool
	}{
		{name: "nil message", message: nil, wantErr: true},
		{name: "empty input", message: &Message{}, wantErr: true},
		{name: "caption input", message: &Message{Caption: "@caption_chat"}, wantUsername: "@caption_chat"},
		{name: "forward origin sender chat", message: &Message{ForwardOrigin: &MessageOrigin{SenderChat: &Chat{ID: 1001234567890}}}, wantID: -1001234567890},
		{name: "invalid username", message: &Message{Text: "@bad name"}, wantErr: true},
		{name: "unsupported host", message: &Message{Text: "https://example.com/channel"}, wantErr: true},
		{name: "missing telegram chat path", message: &Message{Text: "https://t.me/"}, wantErr: true},
		{name: "private c link missing id", message: &Message{Text: "https://t.me/c/"}, wantErr: true},
		{name: "preview link", message: &Message{Text: "https://t.me/s/example_channel/12"}, wantUsername: "@example_channel"},
		{name: "joinchat link", message: &Message{Text: "https://t.me/joinchat/abcdef"}, wantErr: true},
		{name: "telegram credentials", message: &Message{Text: "https://user:pass@t.me/channel"}, wantErr: true},
		{name: "multiple references", message: &Message{Text: "@one @two"}, wantErr: true},
		{name: "invalid punctuation", message: &Message{Text: "channel!"}, wantErr: true},
		{name: "plain username", message: &Message{Text: "channel_name"}, wantUsername: "@channel_name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotID, gotUsername, err := chatPickerTarget(tt.message)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("chatPickerTarget() error = %v", err)
			}
			if gotID != tt.wantID || gotUsername != tt.wantUsername {
				t.Fatalf("chatPickerTarget() = (%d, %q), want (%d, %q)", gotID, gotUsername, tt.wantID, tt.wantUsername)
			}
		})
	}
}

func TestNormalizeForwardedChatID(t *testing.T) {
	tests := []struct {
		input int64
		want  int64
	}{
		{input: -1001234567890, want: -1001234567890},
		{input: 1001234567890, want: -1001234567890},
	}
	for _, tt := range tests {
		got, err := normalizeForwardedChatID(tt.input)
		if err != nil || got != tt.want {
			t.Fatalf("normalizeForwardedChatID(%d) = (%d, %v), want (%d, nil)", tt.input, got, err, tt.want)
		}
	}
	if _, err := normalizeForwardedChatID(0); err == nil {
		t.Fatal("normalizeForwardedChatID(0) unexpectedly succeeded")
	}
}

func TestAddPickerSharesChatWithoutRequestingAdminRights(t *testing.T) {
	k, channel, group := addPickerKeyboard()
	if !k.OneTimeKeyboard || len(k.Keyboard) != 2 || len(k.Keyboard[0]) != 2 ||
		len(k.Keyboard[1]) != 1 || k.Keyboard[1][0].Text != pickerBackText || channel == group {
		t.Fatal("invalid Add keyboard or request IDs")
	}
	for i, id := range []int64{channel, group} {
		r := k.Keyboard[0][i].RequestChat
		if r == nil || r.RequestID != id || r.ChatIsChannel != (i == 0) ||
			!r.RequestTitle || !r.RequestUsername || r.BotIsMember != nil ||
			r.UserAdministratorRights != nil || r.BotAdministratorRights != nil {
			t.Fatalf("unexpected Add request for button %d", i)
		}
	}
}
