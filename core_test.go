package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func clearOwnerEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"OWNER_ID", "OWNER_IDS",
		"OWNER_ID_1", "OWNER_ID_2", "OWNER_ID_3",
	} {
		t.Setenv(name, "")
	}
}

func TestLoadOwnerIDsCombinesAndDeduplicatesValues(t *testing.T) {
	clearOwnerEnv(t)
	t.Setenv("OWNER_ID", "101, 202")
	t.Setenv("OWNER_IDS", "202, 303")
	t.Setenv("OWNER_ID_2", "404")

	got, err := loadOwnerIDs()
	if err != nil {
		t.Fatalf("loadOwnerIDs() error = %v", err)
	}
	for _, id := range []int64{101, 202, 303, 404} {
		if !got[id] {
			t.Errorf("owner ID %d missing from result: %#v", id, got)
		}
	}
	if len(got) != 4 {
		t.Fatalf("got %d owners, want 4: %#v", len(got), got)
	}
}

func TestLoadOwnerIDsRejectsMissingAndInvalidValues(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{name: "missing", value: ""},
		{name: "not numeric", value: "owner"},
		{name: "zero", value: "0"},
		{name: "negative", value: "-12"},
		{name: "overflow", value: "9223372036854775808"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearOwnerEnv(t)
			if tt.name != "missing" {
				t.Setenv("OWNER_IDS", tt.value)
			}
			if _, err := loadOwnerIDs(); err == nil {
				t.Fatalf("loadOwnerIDs() unexpectedly accepted %q", tt.value)
			}
		})
	}
}

func TestRandomDeepCodeUsesExactLengthAndAlphabet(t *testing.T) {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	for i := 0; i < 100; i++ {
		code, err := randomDeepCode(25)
		if err != nil {
			t.Fatalf("randomDeepCode(25) error = %v", err)
		}
		if len(code) != 25 {
			t.Fatalf("randomDeepCode(25) length = %d, want 25", len(code))
		}
		hasLower, hasUpper, hasDigit := false, false, false
		for _, char := range code {
			if !strings.ContainsRune(alphabet, char) {
				t.Fatalf("randomDeepCode returned unsupported character %q in %q", char, code)
			}
			switch {
			case char >= 'a' && char <= 'z':
				hasLower = true
			case char >= 'A' && char <= 'Z':
				hasUpper = true
			case char >= '0' && char <= '9':
				hasDigit = true
			}
		}
		if !hasLower || !hasUpper || !hasDigit {
			t.Fatalf("randomDeepCode must contain lowercase, uppercase, and digits: %q", code)
		}
	}
}

func TestParseCommand(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		command string
		arg     string
		ok      bool
	}{
		{name: "plain command", input: "/owner", command: "/owner", ok: true},
		{name: "bot addressed command", input: "/ADMIN@ExampleBot", command: "/admin", ok: true},
		{name: "command with argument", input: "  /start code123  ", command: "/start", arg: "code123", ok: true},
		{name: "not a command", input: "hello", ok: false},
		{name: "empty", input: "", ok: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			command, arg, ok := parseCommand(tt.input)
			if command != tt.command || arg != tt.arg || ok != tt.ok {
				t.Fatalf("parseCommand(%q) = (%q, %q, %v), want (%q, %q, %v)",
					tt.input, command, arg, ok, tt.command, tt.arg, tt.ok)
			}
		})
	}
}

func TestStartTextEscapesAndReplacesTemplateValues(t *testing.T) {
	cfg := StartConfig{Text: "Hello {user_name}, welcome to {bot_mention}."}
	bot := &User{ID: 1, FirstName: "Bot", Username: "example_bot"}
	user := &User{ID: 42, FirstName: "<User>"}

	got := renderStartText(cfg, bot, user)
	for _, want := range []string{
		"Hello &lt;User&gt;",
		"<a href=\"https://t.me/example_bot\">Bot</a>",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("renderStartText() = %q, missing %q", got, want)
		}
	}
	if strings.Contains(got, "<User>") {
		t.Fatalf("renderStartText() did not escape user-provided HTML: %q", got)
	}
}

func TestHTTPURLValidation(t *testing.T) {
	tests := []struct {
		input string
		want  bool
	}{
		{input: "https://example.com/path", want: true},
		{input: "http://example.com", want: true},
		{input: " https://example.com ", want: true},
		{input: "javascript:alert(1)", want: false},
		{input: "ftp://example.com", want: false},
		{input: "https:///missing-host", want: false},
		{input: "https://user:pass@example.com", want: false},
		{input: "not a URL", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			if got := isValidHTTPURL(tt.input); got != tt.want {
				t.Fatalf("isValidHTTPURL(%q) = %v, want %v", tt.input, got, tt.want)
			}
		})
	}
}

func TestTelegramTextLengthCountsUTF16Units(t *testing.T) {
	if got := telegramTextLength("A😀"); got != 3 {
		t.Fatalf("telegramTextLength() = %d, want 3 UTF-16 units", got)
	}
	if got := telegramHTMLLength("<b>A😀</b>"); got != 3 {
		t.Fatalf("telegramHTMLLength() = %d, want 3 UTF-16 units", got)
	}
}

func TestInviteExpiryAndRetryPolicy(t *testing.T) {
	if inviteLinkTTL != 2*time.Minute {
		t.Fatalf("invite link lifetime = %s, want 2m", inviteLinkTTL)
	}
	if inviteRevokeRetryInterval != 30*time.Second {
		t.Fatalf("invite revoke retry interval = %s, want 30s", inviteRevokeRetryInterval)
	}
	if inviteRevokeMaxRetries != 3 {
		t.Fatalf("invite revoke retries = %d, want 3 retries after the initial attempt", inviteRevokeMaxRetries)
	}
}

func TestRandomDeepCodeRejectsInvalidLength(t *testing.T) {
	for _, length := range []int{0, -1, 1, 2} {
		if code, err := randomDeepCode(length); err == nil || code != "" {
			t.Errorf("randomDeepCode(%d) = (%q, %v), want empty code and error", length, code, err)
		}
	}
}

func TestInviteAlreadyInactiveOnlyAcceptsKnownExpiredOrRevokedErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "already revoked", err: &TelegramAPIError{ErrorCode: 400, Description: "Bad Request: Invite link is already revoked"}, want: true},
		{name: "already expired", err: &TelegramAPIError{ErrorCode: 400, Description: "Bad Request: Invite link has expired"}, want: true},
		{name: "already revoked alternate wording", err: &TelegramAPIError{ErrorCode: 400, Description: "Invite link has already been revoked"}, want: true},
		{name: "generic bad request", err: &TelegramAPIError{ErrorCode: 400, Description: "Bad Request: CHAT_ADMIN_REQUIRED"}},
		{name: "invalid invite", err: &TelegramAPIError{ErrorCode: 400, Description: "Bad Request: invite link is invalid"}},
		{name: "forbidden", err: &TelegramAPIError{ErrorCode: 403, Description: "Forbidden"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := inviteAlreadyInactive(tt.err); got != tt.want {
				t.Fatalf("inviteAlreadyInactive() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSameOwnerUIStateUsesStableMessageIdentity(t *testing.T) {
	tests := []struct {
		name    string
		before  *UIStateDoc
		current *UIStateDoc
		want    bool
	}{
		{name: "same panel", before: &UIStateDoc{MessageID: 10}, current: &UIStateDoc{MessageID: 10}, want: true},
		{name: "same prompt", before: &UIStateDoc{PromptMessageID: 20}, current: &UIStateDoc{PromptMessageID: 20}, want: true},
		{name: "panel replaced", before: &UIStateDoc{MessageID: 10}, current: &UIStateDoc{MessageID: 11}},
		{name: "prompt replaced", before: &UIStateDoc{PromptMessageID: 20}, current: &UIStateDoc{PromptMessageID: 21}},
		{name: "missing previous state", current: &UIStateDoc{MessageID: 10}},
		{name: "missing current state", before: &UIStateDoc{MessageID: 10}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := sameOwnerUIState(tt.before, tt.current); got != tt.want {
				t.Fatalf("sameOwnerUIState() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRandomSecretTokenAndRequestIDRanges(t *testing.T) {
	token, err := randomSecretToken()
	if err != nil {
		t.Fatalf("randomSecretToken() error = %v", err)
	}
	if len(token) != 43 {
		t.Fatalf("randomSecretToken() length = %d, want 43", len(token))
	}
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	for _, char := range token {
		if !strings.ContainsRune(alphabet, char) {
			t.Fatalf("randomSecretToken() returned unsupported character %q", char)
		}
	}
	for i := 0; i < 100; i++ {
		id := randomRequestID()
		if id <= 0 || id > 2_000_000_000 {
			t.Fatalf("randomRequestID() = %d, want 1..2000000000", id)
		}
	}
}

func TestNewAppOwnerLookup(t *testing.T) {
	owners := map[int64]bool{101: true, 202: true}
	app := NewApp(context.Background(), &Bot{}, &Store{}, owners)
	if !app.isOwner(101) || !app.isOwner(202) {
		t.Fatal("configured owners were not recognized")
	}
	if app.isOwner(303) {
		t.Fatal("unconfigured user was incorrectly recognized as an owner")
	}
}

func TestRenderStartTextWithoutBotInfo(t *testing.T) {
	if got := renderStartText(StartConfig{}, nil, nil); !strings.Contains(got, "✨ Welcome!") {
		t.Fatalf("default text without bot information is unexpected: %q", got)
	}
	if got := renderStartText(StartConfig{Text: "Custom text"}, nil, nil); got != "Custom text" {
		t.Fatalf("custom text without bot information = %q, want unchanged text", got)
	}
}

func TestIssuedLinkRetryCheckpointBSONRoundTrip(t *testing.T) {
	nextRetry := time.Date(2026, 12, 27, 1, 2, 3, 0, time.UTC)
	original := IssuedLink{
		InviteLink:       "https://t.me/+example",
		RevokeAttempts:   2,
		NextRevokeAt:     &nextRetry,
		LastRevokeError:  "temporary Telegram error",
		NotifiedOwnerIDs: []int64{111, 222},
	}
	encoded, err := bson.Marshal(original)
	if err != nil {
		t.Fatalf("bson.Marshal() error = %v", err)
	}
	var restored IssuedLink
	if err := bson.Unmarshal(encoded, &restored); err != nil {
		t.Fatalf("bson.Unmarshal() error = %v", err)
	}
	if restored.RevokeAttempts != original.RevokeAttempts {
		t.Errorf("RevokeAttempts = %d, want %d", restored.RevokeAttempts, original.RevokeAttempts)
	}
	if restored.NextRevokeAt == nil || !restored.NextRevokeAt.Equal(nextRetry) {
		t.Errorf("NextRevokeAt = %v, want %v", restored.NextRevokeAt, nextRetry)
	}
	if restored.LastRevokeError != original.LastRevokeError {
		t.Errorf("LastRevokeError = %q, want %q", restored.LastRevokeError, original.LastRevokeError)
	}
	if len(restored.NotifiedOwnerIDs) != len(original.NotifiedOwnerIDs) ||
		restored.NotifiedOwnerIDs[0] != original.NotifiedOwnerIDs[0] ||
		restored.NotifiedOwnerIDs[1] != original.NotifiedOwnerIDs[1] {
		t.Errorf("NotifiedOwnerIDs = %v, want %v", restored.NotifiedOwnerIDs, original.NotifiedOwnerIDs)
	}
}

func TestInviteExpiryUsesTelegramTimestampWhenAvailable(t *testing.T) {
	requested := time.Date(2026, 12, 27, 1, 2, 3, 0, time.FixedZone("offset", 5*60*60+30*60))
	actual := time.Date(2026, 12, 27, 1, 5, 0, 0, time.UTC)
	if got := inviteExpiryFromTelegram(requested, &ChatInviteLink{ExpireDate: actual.Unix()}); !got.Equal(actual) {
		t.Fatalf("inviteExpiryFromTelegram() = %v, want Telegram expiry %v", got, actual)
	}
	if got := inviteExpiryFromTelegram(requested, nil); !got.Equal(requested.UTC()) {
		t.Fatalf("nil response expiry = %v, want requested UTC expiry %v", got, requested.UTC())
	}
	if got := inviteExpiryFromTelegram(requested, &ChatInviteLink{}); !got.Equal(requested.UTC()) {
		t.Fatalf("missing response expiry = %v, want requested UTC expiry %v", got, requested.UTC())
	}
}

func TestPickerRequestIDsPersistAcrossUIStateBSONRoundTrip(t *testing.T) {
	original := UIStateDoc{
		ID:               "picker:123",
		ChannelRequestID: 987654321,
		GroupRequestID:   123456789,
	}
	encoded, err := bson.Marshal(original)
	if err != nil {
		t.Fatalf("bson.Marshal() error = %v", err)
	}
	var restored UIStateDoc
	if err := bson.Unmarshal(encoded, &restored); err != nil {
		t.Fatalf("bson.Unmarshal() error = %v", err)
	}
	if restored.ChannelRequestID != original.ChannelRequestID ||
		restored.GroupRequestID != original.GroupRequestID {
		t.Fatalf("picker request IDs did not persist: got channel=%d group=%d",
			restored.ChannelRequestID, restored.GroupRequestID)
	}
	if !isCurrentPickerRequest(&restored, original.ChannelRequestID) ||
		!isCurrentPickerRequest(&restored, original.GroupRequestID) {
		t.Fatal("restored picker request IDs must validate the active session")
	}
}

func TestTelegramExpiryRoundsUpWithoutShorteningLifetime(t *testing.T) {
	now := time.Date(2026, 12, 27, 1, 2, 3, 250_000_000, time.UTC)
	got := telegramExpiryAfter(now, 2*time.Minute)
	if got.Sub(now) < 2*time.Minute || got.Sub(now) >= 2*time.Minute+time.Second {
		t.Fatalf("rounded expiry delta = %s, want [2m, 2m+1s)", got.Sub(now))
	}
	exact := time.Date(2026, 12, 27, 1, 2, 3, 0, time.UTC)
	if got := telegramExpiryAfter(exact, 2*time.Minute); !got.Equal(exact.Add(2 * time.Minute)) {
		t.Fatalf("exact-second expiry = %v, want %v", got, exact.Add(2*time.Minute))
	}
}
