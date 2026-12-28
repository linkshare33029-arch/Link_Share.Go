package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	StartConfigID  = "start_message"
	DefaultCaption = "<b><u>Iɴᴠɪᴛᴇ ʟɪɴᴋ</u></b>\n\n<i>Open your invitation below before it expires in two minutes.</i>"
	DefaultButton  = "• ᴄʟɪᴄᴋ ʜᴇʀᴇ •"
	OldDefaultCap  = "<blockquote><b><i>» Hᴇʀᴇ ɪs ʏᴏᴜʀ ʟɪɴᴋ!</i></b></blockquote><b>» ᴄʟɪᴄᴋ ᴛʜᴇ ʙᴜᴛᴛᴏɴ ʙᴇʟᴏᴡ ᴛᴏ ᴘʀᴏᴄᴇᴇᴅ:</b>"
)

type ChatDoc struct {
	ID         primitive.ObjectID `bson:"_id,omitempty"`
	ChatID     int64              `bson:"chat_id"`
	Title      string             `bson:"title"`
	Code       string             `bson:"code"`
	Username   *string            `bson:"username,omitempty"`
	IsPrivate  bool               `bson:"is_private"`
	Active     bool               `bson:"active"`
	CreatedAt  time.Time          `bson:"created_at"`
	ReplacedAt *time.Time         `bson:"replaced_at,omitempty"`
}

type PostConfig struct {
	prepared *linkPost

	ID              string   `bson:"_id"`
	Caption         string   `bson:"caption"`
	CaptionEntities []bson.M `bson:"caption_entities"`
	Button          string   `bson:"button"`
	MediaType       *string  `bson:"media_type"`
	MediaFileID     *string  `bson:"media_file_id"`
}

func defaultPostConfig() PostConfig {
	return PostConfig{
		ID:      "post",
		Caption: DefaultCaption,
		Button:  DefaultButton,
	}
}

func bsonToPlain(v any) any {
	switch val := v.(type) {
	case primitive.D:
		m := make(map[string]any, len(val))
		for _, elem := range val {
			m[elem.Key] = bsonToPlain(elem.Value)
		}
		return m
	case bson.M:
		m := make(map[string]any, len(val))
		for k, elem := range val {
			m[k] = bsonToPlain(elem)
		}
		return m
	case map[string]any:
		m := make(map[string]any, len(val))
		for k, elem := range val {
			m[k] = bsonToPlain(elem)
		}
		return m
	case primitive.A:
		slice := make([]any, len(val))
		for i, elem := range val {
			slice[i] = bsonToPlain(elem)
		}
		return slice
	case []any:
		slice := make([]any, len(val))
		for i, elem := range val {
			slice[i] = bsonToPlain(elem)
		}
		return slice
	default:
		return v
	}
}

func (p PostConfig) RawEntities() []json.RawMessage {
	if len(p.CaptionEntities) == 0 {
		return nil
	}
	out := make([]json.RawMessage, 0, len(p.CaptionEntities))
	for _, ent := range p.CaptionEntities {
		raw, err := json.Marshal(bsonToPlain(ent))
		if err == nil {
			out = append(out, json.RawMessage(raw))
		}
	}
	return out
}

func rawEntitiesToBSON(raws []json.RawMessage) []bson.M {
	if len(raws) == 0 {
		return []bson.M{}
	}
	out := make([]bson.M, 0, len(raws))
	for _, raw := range raws {
		var m bson.M
		dec := json.NewDecoder(strings.NewReader(string(raw)))
		dec.UseNumber()
		if err := dec.Decode(&m); err == nil {
			normalizeNumbers(m)
			out = append(out, m)
		}
	}
	return out
}

func normalizeNumbers(m bson.M) {
	for k, v := range m {
		switch val := v.(type) {
		case json.Number:
			if i, err := val.Int64(); err == nil {
				m[k] = i
			} else if f, err := val.Float64(); err == nil {
				m[k] = f
			}
		case map[string]any:
			bm := bson.M(val)
			normalizeNumbers(bm)
			m[k] = bm
		case bson.M:
			normalizeNumbers(val)
		}
	}
}

type StartConfig struct {
	Entities     []bson.M `bson:"entities,omitempty"`
	ID           string   `bson:"_id"`
	Enabled      *bool    `bson:"enabled,omitempty"`
	Text         string   `bson:"text,omitempty"`
	AboutEnabled *bool    `bson:"about_enabled,omitempty"`
	MediaType    *string  `bson:"media_type,omitempty"`
	MediaFileID  *string  `bson:"media_file_id,omitempty"`
	Button1Text  string   `bson:"button1_text,omitempty"`
	Button1URL   string   `bson:"button1_url,omitempty"`
	Button2Text  string   `bson:"button2_text,omitempty"`
	Button2URL   string   `bson:"button2_url,omitempty"`
	Button3Text  string   `bson:"button3_text,omitempty"`
	Button3URL   string   `bson:"button3_url,omitempty"`
	Button4Text  string   `bson:"button4_text,omitempty"`
	Button4URL   string   `bson:"button4_url,omitempty"`
}

func (s StartConfig) IsEnabled() bool {
	if s.Enabled == nil {
		return true
	}
	return *s.Enabled
}

func (s StartConfig) IsAboutEnabled() bool {
	if s.AboutEnabled == nil {
		return true
	}
	return *s.AboutEnabled
}

func (s StartConfig) Button(index int) (string, string) {
	switch index {
	case 1:
		return s.Button1Text, s.Button1URL
	case 2:
		return s.Button2Text, s.Button2URL
	case 3:
		return s.Button3Text, s.Button3URL
	case 4:
		return s.Button4Text, s.Button4URL
	default:
		return "", ""
	}
}

type IssuedLink struct {
	ID               primitive.ObjectID `bson:"_id,omitempty"`
	InviteLink       string             `bson:"invite_link"`
	ChatID           int64              `bson:"chat_id"`
	Code             string             `bson:"code"`
	ChatTitle        string             `bson:"chat_title"`
	UserID           int64              `bson:"user_id"`
	BotID            int64              `bson:"bot_id"`
	CreatedAt        time.Time          `bson:"created_at"`
	ExpiresAt        time.Time          `bson:"expires_at"`
	Revoked          bool               `bson:"revoked"`
	RevokedAt        *time.Time         `bson:"revoked_at,omitempty"`
	RevokeAttempts   int                `bson:"revoke_attempts,omitempty"`
	NextRevokeAt     *time.Time         `bson:"next_revoke_at,omitempty"`
	LastRevokeError  string             `bson:"last_revoke_error,omitempty"`
	NotifiedOwnerIDs []int64            `bson:"notified_owner_ids,omitempty"`
}

type UIStateDoc struct {
	ID                    string     `bson:"_id"`
	MessageID             int64      `bson:"message_id,omitempty"`
	Page                  int        `bson:"page,omitempty"`
	BackCallback          string     `bson:"back_callback,omitempty"`
	SettingsRoot          bool       `bson:"settings_root,omitempty"`
	Action                string     `bson:"action,omitempty"`
	TargetCode            string     `bson:"target_code,omitempty"`
	PanelChatID           int64      `bson:"panel_chat_id,omitempty"`
	PanelMessageID        int64      `bson:"panel_message_id,omitempty"`
	PromptMessageID       int64      `bson:"prompt_message_id,omitempty"`
	ExtraPromptMessageIDs []int64    `bson:"extra_prompt_message_ids,omitempty"`
	HomePage              int        `bson:"home_page,omitempty"`
	ChannelRequestID      int64      `bson:"channel_request_id,omitempty"`
	GroupRequestID        int64      `bson:"group_request_id,omitempty"`
	ButtonText            string     `bson:"button_text,omitempty"`
	ChatID                int64      `bson:"chat_id,omitempty"`
	Pin                   bool       `bson:"pin,omitempty"`
	UpdatedAt             *time.Time `bson:"updated_at,omitempty"`
}

type BroadcastTaskDoc struct {
	Revision         int64                 `bson:"revision"`
	ID               string                `bson:"_id"`
	OwnerID          int64                 `bson:"owner_id"`
	ChatID           int64                 `bson:"chat_id"`
	SourceChatID     int64                 `bson:"source_chat_id"`
	SourceMessageID  int64                 `bson:"source_message_id"`
	ReplyMarkup      *InlineKeyboardMarkup `bson:"reply_markup,omitempty"`
	RecipientIDs     []int64               `bson:"recipient_ids"`
	NextIndex        int                   `bson:"next_index"`
	Pin              bool                  `bson:"pin"`
	Delivered        int                   `bson:"delivered"`
	Failed           int                   `bson:"failed"`
	Pinned           int                   `bson:"pinned"`
	PinFailed        int                   `bson:"pin_failed"`
	Status           string                `bson:"status"`
	Operation        string                `bson:"operation,omitempty"`
	CurrentUserID    int64                 `bson:"current_user_id,omitempty"`
	CurrentMessageID int64                 `bson:"current_message_id,omitempty"`
	RetryAt          *time.Time            `bson:"retry_at,omitempty"`
	LastError        string                `bson:"last_error,omitempty"`
	CreatedAt        time.Time             `bson:"created_at"`
	UpdatedAt        time.Time             `bson:"updated_at"`
}

type Store struct {
	postLoad  sync.Mutex
	startLoad sync.Mutex

	Client         *mongo.Client
	DB             *mongo.Database
	Chats          *mongo.Collection
	Settings       *mongo.Collection
	Issued         *mongo.Collection
	UIState        *mongo.Collection
	Users          *mongo.Collection
	BroadcastTasks *mongo.Collection

	// High-performance in-memory caches
	cacheMu       sync.RWMutex
	chatsByCode   map[string]ChatDoc
	chatsByChatID map[int64]ChatDoc
	chatsOrdered  []ChatDoc
	postConfig    *PostConfig
	startConfig   *StartConfig
	seenUsers     sync.Map // int64 -> struct{}
	userWriteMu   sync.Mutex
	chatSyncTimes sync.Map // int64 (chat_id) -> int64 (unix seconds)
}

func NewStore(ctx context.Context, uri, dbName string) (*Store, error) {
	opts := options.Client().
		ApplyURI(uri).
		SetServerSelectionTimeout(20 * time.Second).
		SetConnectTimeout(20 * time.Second).
		SetDialer(measureDial(&net.Dialer{Timeout: 20 * time.Second}, &mongoBytes)).
		SetMaxPoolSize(20)

	client, err := mongo.Connect(ctx, opts)
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(ctx)
		return nil, err
	}
	db := client.Database(dbName)
	s := &Store{
		Client:         client,
		DB:             db,
		Chats:          db.Collection("chats"),
		Settings:       db.Collection("settings"),
		Issued:         db.Collection("issued_links"),
		UIState:        db.Collection("owner_ui"),
		Users:          db.Collection("users"),
		BroadcastTasks: db.Collection("broadcast_tasks"),
		chatsByCode:    make(map[string]ChatDoc),
		chatsByChatID:  make(map[int64]ChatDoc),
	}
	if err := s.init(ctx); err != nil {
		_ = client.Disconnect(ctx)
		return nil, err
	}
	return s, nil
}

func (s *Store) init(ctx context.Context) error {
	// Only manage the shared recipient document. Other data is never purged on startup.
	_, err := s.Users.UpdateOne(
		ctx,
		bson.M{"_id": "all"},
		bson.M{"$setOnInsert": bson.M{"id": ""}},
		options.Update().SetUpsert(true),
	)
	if err != nil {
		return err
	}

	// Ensure indexes identical to Python bot.
	if _, err := s.Chats.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "code", Value: 1}},
			Options: options.Index().SetUnique(true).SetSparse(true).SetName("uniq_chat_deepcode"),
		},
		{
			Keys:    bson.D{{Key: "chat_id", Value: 1}},
			Options: options.Index().SetUnique(true).SetName("uniq_chat_id"),
		},
	}); err != nil {
		return fmt.Errorf("create chat indexes: %w", err)
	}
	if _, err := s.Issued.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "expires_at", Value: 1}, {Key: "revoked", Value: 1}},
			Options: options.Index().SetName("invite_expiry"),
		},
		{
			Keys:    bson.D{{Key: "chat_id", Value: 1}, {Key: "user_id", Value: 1}, {Key: "created_at", Value: -1}},
			Options: options.Index().SetName("invite_user_lookup"),
		},
	}); err != nil {
		return fmt.Errorf("create issued-link indexes: %w", err)
	}

	if _, err := s.BroadcastTasks.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "status", Value: 1}, {Key: "updated_at", Value: 1}},
			Options: options.Index().SetName("broadcast_recovery"),
		},
		{
			Keys:    bson.D{{Key: "owner_id", Value: 1}},
			Options: options.Index().SetName("broadcast_owner"),
		},
	}); err != nil {
		return fmt.Errorf("create broadcast-task indexes: %w", err)
	}

	// Warm up RAM caches for 0ms hot-path lookups.
	if err := s.ReloadChatsCache(ctx); err != nil {
		return err
	}
	var warm sync.WaitGroup
	warm.Add(2)
	go func() {
		defer warm.Done()
		_, _ = s.GetPostConfig(ctx)
	}()
	go func() {
		defer warm.Done()
		_, _ = s.GetStartConfig(ctx)
	}()
	s.warmUsersCache(ctx)
	warm.Wait()
	return nil
}

func (s *Store) warmUsersCache(ctx context.Context) {
	var doc struct {
		ID string `bson:"id"`
	}
	if err := s.Users.FindOne(ctx, bson.M{"_id": "all"}).Decode(&doc); err != nil {
		return
	}
	for _, raw := range strings.Split(doc.ID, ",") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if uid, err := strconv.ParseInt(raw, 10, 64); err == nil && uid > 0 {
			s.seenUsers.Store(uid, struct{}{})
		}
	}
}

// TrackUserAsync records a user ID with 0ms hot-path latency.
// Known users return immediately; new users persist in a background goroutine.
func (s *Store) TrackUserAsync(userID int64) {
	if userID <= 0 {
		return
	}
	if _, loaded := s.seenUsers.LoadOrStore(userID, struct{}{}); loaded {
		return
	}
	go func(uid int64) {
		s.userWriteMu.Lock()
		defer s.userWriteMu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		value := strconv.FormatInt(uid, 10)
		// Preserve the existing CSV document and atomic cross-instance dedup.
		// Match a whole numeric ID without allocating an array of every user.
		current := bson.M{"$ifNull": bson.A{"$id", ""}}
		exists := bson.M{"$regexMatch": bson.M{
			"input": current,
			"regex": `(^|,)\s*` + value + `\s*(,|$)`,
		}}
		appendID := bson.M{"$cond": bson.A{
			bson.M{"$eq": bson.A{current, ""}}, value,
			bson.M{"$concat": bson.A{current, ", ", value}},
		}}
		pipeline := mongo.Pipeline{
			{{Key: "$set", Value: bson.M{"id": bson.M{"$cond": bson.A{exists, current, appendID}}}}},
		}
		if _, err := s.Users.UpdateOne(ctx, bson.M{"_id": "all"}, pipeline, options.Update().SetUpsert(true)); err != nil {
			log.Printf("Could not add Telegram user %d to users collection: %v", uid, err)
			s.seenUsers.Delete(uid)
		}
	}(userID)
}

func (s *Store) ReloadChatsCache(ctx context.Context) error {
	cur, err := s.Chats.Find(ctx, bson.M{"active": true}, options.Find().SetSort(bson.D{{Key: "created_at", Value: 1}}))
	if err != nil {
		return err
	}
	defer cur.Close(ctx)
	var list []ChatDoc
	if err := cur.All(ctx, &list); err != nil {
		return err
	}
	byCode := make(map[string]ChatDoc, len(list))
	byChatID := make(map[int64]ChatDoc, len(list))
	for _, item := range list {
		byCode[item.Code] = item
		byChatID[item.ChatID] = item
	}
	s.cacheMu.Lock()
	s.chatsOrdered = list
	s.chatsByCode = byCode
	s.chatsByChatID = byChatID
	s.cacheMu.Unlock()
	return nil
}

func (s *Store) UpsertCachedChat(item ChatDoc) {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	if s.chatsByCode == nil {
		s.chatsByCode = make(map[string]ChatDoc)
	}
	if s.chatsByChatID == nil {
		s.chatsByChatID = make(map[int64]ChatDoc)
	}

	if existing, ok := s.chatsByCode[item.Code]; ok {
		delete(s.chatsByChatID, existing.ChatID)
	}
	if existing, ok := s.chatsByChatID[item.ChatID]; ok {
		delete(s.chatsByCode, existing.Code)
	}

	updated := false
	for i := range s.chatsOrdered {
		if s.chatsOrdered[i].Code == item.Code || s.chatsOrdered[i].ChatID == item.ChatID {
			s.chatsOrdered[i] = item
			updated = true
			break
		}
	}
	if !updated {
		s.chatsOrdered = append(s.chatsOrdered, item)
	}
	s.chatsByCode[item.Code] = item
	s.chatsByChatID[item.ChatID] = item
}

func (s *Store) GetChatByCodeCached(code string) (ChatDoc, bool) {
	s.cacheMu.RLock()
	doc, ok := s.chatsByCode[code]
	s.cacheMu.RUnlock()
	return doc, ok
}

func (s *Store) GetChatByChatIDCached(chatID int64) (ChatDoc, bool) {
	s.cacheMu.RLock()
	doc, ok := s.chatsByChatID[chatID]
	s.cacheMu.RUnlock()
	return doc, ok
}

func (s *Store) GetActiveChatsCached() []ChatDoc {
	s.cacheMu.RLock()
	out := make([]ChatDoc, len(s.chatsOrdered))
	copy(out, s.chatsOrdered)
	s.cacheMu.RUnlock()
	return out
}

func (s *Store) UpdateCachedChatMeta(code string, title string, username *string, isPrivate bool) {
	s.updateDestinationMeta(code, 0, title, username, isPrivate)
}

// Ignore a stale getChat response if the owner replaced this destination.
func (s *Store) updateDestinationMeta(code string, chatID int64, title string, username *string, isPrivate bool) bool {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	if doc, ok := s.chatsByCode[code]; ok && (chatID == 0 || doc.ChatID == chatID) {
		doc.Title = title
		doc.Username = username
		doc.IsPrivate = isPrivate
		s.chatsByCode[code] = doc
		s.chatsByChatID[doc.ChatID] = doc
		for i := range s.chatsOrdered {
			if s.chatsOrdered[i].Code == code {
				s.chatsOrdered[i] = doc
				break
			}
		}
		return true
	}
	return false
}

func (s *Store) GetPostConfig(ctx context.Context) (PostConfig, error) {
	s.cacheMu.RLock()
	if s.postConfig != nil {
		cfg := *s.postConfig
		s.cacheMu.RUnlock()
		return cfg, nil
	}
	s.cacheMu.RUnlock()

	s.postLoad.Lock()
	defer s.postLoad.Unlock()
	s.cacheMu.RLock()
	if s.postConfig != nil {
		cfg := *s.postConfig
		s.cacheMu.RUnlock()
		return cfg, nil
	}
	s.cacheMu.RUnlock()

	cfg := defaultPostConfig()
	var doc PostConfig
	err := s.Settings.FindOne(ctx, bson.M{"_id": "post"}).Decode(&doc)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return cfg, err
	}
	if err == nil {
		if doc.Caption == "" {
			doc.Caption = DefaultCaption
		}
		if doc.Button == "" {
			doc.Button = DefaultButton
		}
		if doc.Caption == OldDefaultCap {
			doc.Caption = DefaultCaption
			doc.CaptionEntities = nil
		}
		cfg = doc
	}
	cfg.prepared = prepareLinkPost(cfg)
	s.cacheMu.Lock()
	cp := cfg
	s.postConfig = &cp
	s.cacheMu.Unlock()
	return cfg, nil
}

func (s *Store) InvalidatePostConfig() {
	s.postLoad.Lock()
	defer s.postLoad.Unlock()
	s.cacheMu.Lock()
	s.postConfig = nil
	s.cacheMu.Unlock()
}

func (s *Store) GetStartConfig(ctx context.Context) (StartConfig, error) {
	s.cacheMu.RLock()
	if s.startConfig != nil {
		cfg := *s.startConfig
		s.cacheMu.RUnlock()
		return cfg, nil
	}
	s.cacheMu.RUnlock()

	s.startLoad.Lock()
	defer s.startLoad.Unlock()
	s.cacheMu.RLock()
	if s.startConfig != nil {
		cfg := *s.startConfig
		s.cacheMu.RUnlock()
		return cfg, nil
	}
	s.cacheMu.RUnlock()

	cfg := StartConfig{ID: StartConfigID}
	var doc StartConfig
	err := s.Settings.FindOne(ctx, bson.M{"_id": StartConfigID}).Decode(&doc)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return cfg, err
	}
	if err == nil {
		cfg = doc
	}
	s.cacheMu.Lock()
	cp := cfg
	s.startConfig = &cp
	s.cacheMu.Unlock()
	return cfg, nil
}

func (s *Store) InvalidateStartConfig() {
	s.startLoad.Lock()
	defer s.startLoad.Unlock()
	s.cacheMu.Lock()
	s.startConfig = nil
	s.cacheMu.Unlock()
}

func (s *Store) CleanupEmptyStartConfig(ctx context.Context) {
	filter := bson.M{"_id": StartConfigID}
	for _, key := range []string{
		"text", "about_enabled", "media_type", "media_file_id",
		"button1_text", "button1_url", "button2_text", "button2_url",
		"button3_text", "button3_url", "button4_text", "button4_url",
	} {
		filter[key] = bson.M{"$exists": false}
	}
	_, _ = s.Settings.DeleteOne(ctx, filter)
	s.InvalidateStartConfig()
}

func (s *Store) FindUIState(ctx context.Context, id string) *UIStateDoc {
	var doc UIStateDoc
	if err := s.UIState.FindOne(ctx, bson.M{"_id": id}).Decode(&doc); err != nil {
		return nil
	}
	return &doc
}

func (s *Store) FindUIStates(ctx context.Context, ids []string) map[string]*UIStateDoc {
	states := make(map[string]*UIStateDoc, len(ids))
	if len(ids) == 0 {
		return states
	}
	cursor, err := s.UIState.Find(ctx, bson.M{"_id": bson.M{"$in": ids}})
	if err != nil {
		return states
	}
	defer cursor.Close(ctx)
	for cursor.Next(ctx) {
		var doc UIStateDoc
		if err := cursor.Decode(&doc); err != nil {
			continue
		}
		states[doc.ID] = &doc
	}
	return states
}

func (s *Store) AddUIStatePrompt(ctx context.Context, id string, messageID int64) {
	_, _ = s.UIState.UpdateOne(ctx, bson.M{"_id": id}, bson.M{
		"$addToSet": bson.M{"extra_prompt_message_ids": messageID},
	})
}

func (s *Store) TrackUIStatePrompt(ctx context.Context, id string, chatID, messageID int64) {
	_, _ = s.UIState.UpdateOne(ctx, bson.M{"_id": id}, bson.M{
		"$set": bson.M{
			"action":            "command_result",
			"panel_chat_id":     chatID,
			"prompt_message_id": messageID,
		},
		"$addToSet": bson.M{"extra_prompt_message_ids": messageID},
	}, options.Update().SetUpsert(true))
}

func (s *Store) UpsertUIState(ctx context.Context, id string, set bson.M) {
	_, _ = s.UIState.UpdateOne(ctx, bson.M{"_id": id}, bson.M{"$set": set}, options.Update().SetUpsert(true))
}

func (s *Store) DeleteUIState(ctx context.Context, id string) {
	_, _ = s.UIState.DeleteOne(ctx, bson.M{"_id": id})
}

// ShouldRefreshChatMeta returns true at most once per minInterval per chatID.
func (s *Store) ShouldRefreshChatMeta(chatID int64, minInterval time.Duration) bool {
	now := time.Now().Unix()
	prev, loaded := s.chatSyncTimes.LoadOrStore(chatID, now)
	if !loaded {
		return true
	}
	if now-prev.(int64) < int64(minInterval.Seconds()) {
		return false
	}
	return s.chatSyncTimes.CompareAndSwap(chatID, prev, now)
}
