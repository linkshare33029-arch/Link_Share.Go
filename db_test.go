package main

import (
	"encoding/json"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestDefaultPostConfig(t *testing.T) {
	cfg := defaultPostConfig()
	if cfg.ID != "post" {
		t.Fatalf("default post config ID = %q, want post", cfg.ID)
	}
	if cfg.Caption != DefaultCaption {
		t.Fatalf("default caption = %q, want configured default", cfg.Caption)
	}
	if cfg.Button != DefaultButton {
		t.Fatalf("default button = %q, want configured default", cfg.Button)
	}
	if cfg.MediaType != nil || cfg.MediaFileID != nil {
		t.Fatalf("default post config should not contain media: %#v", cfg)
	}
}

func TestStartConfigDefaultsAndButtonLookup(t *testing.T) {
	cfg := StartConfig{}
	if !cfg.IsEnabled() || !cfg.IsAboutEnabled() {
		t.Fatal("unset Start config flags should default to enabled")
	}
	cfg.Button1Text, cfg.Button1URL = "One", "https://one.example"
	cfg.Button2Text, cfg.Button2URL = "Two", "https://two.example"
	cfg.Button3Text, cfg.Button3URL = "Three", "https://three.example"
	cfg.Button4Text, cfg.Button4URL = "Four", "https://four.example"

	for index, want := range [][2]string{
		{"", ""},
		{"One", "https://one.example"},
		{"Two", "https://two.example"},
		{"Three", "https://three.example"},
		{"Four", "https://four.example"},
	} {
		text, url := cfg.Button(index)
		if text != want[0] || url != want[1] {
			t.Errorf("Button(%d) = (%q, %q), want (%q, %q)", index, text, url, want[0], want[1])
		}
	}
	if text, url := cfg.Button(5); text != "" || url != "" {
		t.Fatalf("Button(5) = (%q, %q), want empty values", text, url)
	}
}

func TestRawCaptionEntitiesRoundTrip(t *testing.T) {
	original := PostConfig{CaptionEntities: []bson.M{
		{"type": "bold", "offset": int64(0), "length": int64(4)},
		{"type": "text_link", "offset": int64(5), "length": int64(3), "url": "https://example.com"},
	}}
	raw := original.RawEntities()
	if len(raw) != 2 {
		t.Fatalf("RawEntities() returned %d entries, want 2", len(raw))
	}
	roundTrip := rawEntitiesToBSON(raw)
	if len(roundTrip) != 2 {
		t.Fatalf("rawEntitiesToBSON() returned %d entries, want 2", len(roundTrip))
	}
	if roundTrip[0]["type"] != "bold" || roundTrip[0]["offset"] != int64(0) || roundTrip[0]["length"] != int64(4) {
		t.Errorf("first entity was not preserved: %#v", roundTrip[0])
	}
	if roundTrip[1]["type"] != "text_link" || roundTrip[1]["url"] != "https://example.com" {
		t.Errorf("second entity was not preserved: %#v", roundTrip[1])
	}
}

func TestRawEntitiesRejectsInvalidJSONAndNormalizesNumbers(t *testing.T) {
	raw := []json.RawMessage{
		json.RawMessage(`{"type":"bold","offset":2,"length":5}`),
		json.RawMessage(`{"type":`),
	}
	got := rawEntitiesToBSON(raw)
	if len(got) != 1 {
		t.Fatalf("rawEntitiesToBSON() returned %d valid entities, want 1", len(got))
	}
	if got[0]["offset"] != int64(2) || got[0]["length"] != int64(5) {
		t.Fatalf("numeric entity offsets were not normalized: %#v", got[0])
	}
}

func TestBSONToPlainHandlesNestedBSONTypes(t *testing.T) {
	input := primitive.D{
		{Key: "nested", Value: bson.M{"items": primitive.A{"a", int32(2)}}},
	}
	got, ok := bsonToPlain(input).(map[string]any)
	if !ok {
		t.Fatalf("bsonToPlain() returned %T, want map[string]any", bsonToPlain(input))
	}
	nested, ok := got["nested"].(map[string]any)
	if !ok {
		t.Fatalf("nested value has type %T, want map[string]any", got["nested"])
	}
	items, ok := nested["items"].([]any)
	if !ok || len(items) != 2 || items[0] != "a" || items[1] != int32(2) {
		t.Fatalf("nested BSON array was not preserved: %#v", nested["items"])
	}
}

func TestShouldRefreshChatMetaRateLimit(t *testing.T) {
	store := &Store{}
	const chatID int64 = -1001234567890
	if !store.ShouldRefreshChatMeta(chatID, time.Minute) {
		t.Fatal("first metadata refresh should be allowed")
	}
	if store.ShouldRefreshChatMeta(chatID, time.Minute) {
		t.Fatal("second metadata refresh inside the cooldown should be blocked")
	}
	store.chatSyncTimes.Store(chatID, time.Now().Add(-2*time.Minute).Unix())
	if !store.ShouldRefreshChatMeta(chatID, time.Minute) {
		t.Fatal("metadata refresh should be allowed after the cooldown")
	}
}

func TestStoreChatCachesStayConsistentAndReturnCopies(t *testing.T) {
	username := "public_channel"
	store := &Store{
		chatsByCode: map[string]ChatDoc{
			"code": {ChatID: -100123, Code: "code", Title: "Old title"},
		},
		chatsByChatID: map[int64]ChatDoc{
			-100123: {ChatID: -100123, Code: "code", Title: "Old title"},
		},
		chatsOrdered: []ChatDoc{{ChatID: -100123, Code: "code", Title: "Old title"}},
	}

	store.UpdateCachedChatMeta("code", "New title", &username, false)
	byCode, ok := store.GetChatByCodeCached("code")
	if !ok || byCode.Title != "New title" || byCode.Username == nil || *byCode.Username != username || byCode.IsPrivate {
		t.Fatalf("code cache was not updated consistently: %#v, found=%v", byCode, ok)
	}
	byID, ok := store.GetChatByChatIDCached(-100123)
	if !ok || byID.Title != "New title" {
		t.Fatalf("chat ID cache was not updated consistently: %#v, found=%v", byID, ok)
	}

	list := store.GetActiveChatsCached()
	if len(list) != 1 || list[0].Title != "New title" {
		t.Fatalf("ordered cache was not updated: %#v", list)
	}
	list[0].Title = "caller mutation"
	if got := store.GetActiveChatsCached()[0].Title; got != "New title" {
		t.Fatalf("GetActiveChatsCached exposed its internal slice: %q", got)
	}
	store.UpdateCachedChatMeta("missing", "ignored", nil, true)
	if got := store.GetActiveChatsCached()[0].Title; got != "New title" {
		t.Fatalf("updating an unknown code changed the cache: %q", got)
	}
}

func TestStoreCacheGettersHandleMissingEntries(t *testing.T) {
	store := &Store{
		chatsByCode:   map[string]ChatDoc{},
		chatsByChatID: map[int64]ChatDoc{},
	}
	if _, ok := store.GetChatByCodeCached("missing"); ok {
		t.Fatal("missing code unexpectedly found")
	}
	if _, ok := store.GetChatByChatIDCached(-1001); ok {
		t.Fatal("missing chat ID unexpectedly found")
	}
	if got := store.GetActiveChatsCached(); len(got) != 0 {
		t.Fatalf("empty active chat cache returned %d entries", len(got))
	}
}

func TestInvalidateConfigCaches(t *testing.T) {
	post := defaultPostConfig()
	start := StartConfig{ID: StartConfigID}
	store := &Store{postConfig: &post, startConfig: &start}
	store.InvalidatePostConfig()
	store.InvalidateStartConfig()
	if store.postConfig != nil || store.startConfig != nil {
		t.Fatal("config invalidation did not clear both cache entries")
	}
}

func TestNormalizeNumbersHandlesNestedValues(t *testing.T) {
	value := bson.M{
		"integer": json.Number("42"),
		"float":   json.Number("3.5"),
		"nested":  map[string]any{"integer": json.Number("7")},
		"bson":    bson.M{"float": json.Number("2.25")},
	}
	normalizeNumbers(value)
	if value["integer"] != int64(42) || value["float"] != float64(3.5) {
		t.Fatalf("top-level numbers were not normalized: %#v", value)
	}
	if value["nested"].(bson.M)["integer"] != int64(7) {
		t.Fatalf("nested map number was not normalized: %#v", value["nested"])
	}
	if value["bson"].(bson.M)["float"] != float64(2.25) {
		t.Fatalf("nested BSON number was not normalized: %#v", value["bson"])
	}
}

func TestStartConfigExplicitDisabledFlags(t *testing.T) {
	disabled := false
	cfg := StartConfig{Enabled: &disabled, AboutEnabled: &disabled}
	if cfg.IsEnabled() || cfg.IsAboutEnabled() {
		t.Fatal("explicitly disabled Start config flags should remain disabled")
	}
}
