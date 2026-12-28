package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

func loadOwnerIDs() (map[int64]bool, error) {
	type envPair struct {
		name  string
		value string
	}
	var values []envPair
	for _, name := range []string{"OWNER_ID", "OWNER_IDS"} {
		if v := strings.TrimSpace(os.Getenv(name)); v != "" {
			values = append(values, envPair{name, v})
		}
	}
	for _, env := range os.Environ() {
		parts := strings.SplitN(env, "=", 2)
		if len(parts) != 2 {
			continue
		}
		name, val := parts[0], strings.TrimSpace(parts[1])
		if strings.HasPrefix(name, "OWNER_ID_") && val != "" {
			suffix := strings.TrimPrefix(name, "OWNER_ID_")
			if suffix != "" {
				allDigits := true
				for _, r := range suffix {
					if r < '0' || r > '9' {
						allDigits = false
						break
					}
				}
				if allDigits {
					values = append(values, envPair{name, val})
				}
			}
		}
	}

	owners := make(map[int64]bool)
	for _, pair := range values {
		for _, item := range strings.Split(pair.value, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			uid, err := strconv.ParseInt(item, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("%s must contain only comma-separated Telegram user IDs", pair.name)
			}
			if uid <= 0 {
				return nil, fmt.Errorf("%s contains an invalid Telegram user ID: %s", pair.name, item)
			}
			owners[uid] = true
		}
	}
	if len(owners) == 0 {
		return nil, fmt.Errorf("Set at least one owner using OWNER_ID, OWNER_IDS, or OWNER_ID_2 (and so on).")
	}
	return owners, nil
}

func randomSecretToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate webhook secret token: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

const (
	webhookUpdateWorkers  = 8
	webhookQueueCapacity  = 128
	maxWebhookUpdateBytes = 256 << 10
)

// A Telegram retry may arrive while the first request is still running.
// Keep active IDs and a bounded ring of completed IDs without polling.
type updateWindow struct {
	mu      sync.Mutex
	seen    map[int64]bool
	recent  [1024]int64
	next    int
	active  map[int64]int64
	pending map[int64][]Update
	waiting int
	onAdmit func(Update)
	queued  map[int64]chan struct{}
}

func (u Update) actorID() int64 {
	switch {
	case u.CallbackQuery != nil && u.CallbackQuery.From != nil:
		return u.CallbackQuery.From.ID
	case u.Message != nil && u.Message.From != nil:
		return u.Message.From.ID
	case u.ChannelPost != nil && u.ChannelPost.Chat != nil:
		return u.ChannelPost.Chat.ID
	}
	return 0
}

// Admit one work item per actor. A busy chat never ties up another worker
// waiting on a lock, and its callbacks and replies retain admission order.
func (w *updateWindow) enqueue(ctx context.Context, queue chan<- Update, update Update) bool {
	w.mu.Lock()
	fresh := false
	defer func() {
		w.mu.Unlock()
		if fresh && w.onAdmit != nil {
			w.onAdmit(update)
		}
	}()
	if ctx.Err() != nil {
		return false
	}
	if w.seen[update.UpdateID] {
		return true
	}
	if len(queue)+w.waiting >= cap(queue) {
		return false
	}
	if w.seen == nil {
		w.seen = make(map[int64]bool)
		w.active = make(map[int64]int64)
		w.pending = make(map[int64][]Update)
	}
	actor := update.actorID()
	if _, busy := w.pending[actor]; actor != 0 && busy {
		w.pending[actor] = append(w.pending[actor], update)
		w.waiting++
	} else {
		if !tryEnqueueUpdate(ctx, queue, update) {
			return false
		}
		if actor != 0 {
			w.pending[actor] = nil
			w.active[update.UpdateID] = actor
		}
	}
	w.seen[update.UpdateID] = true
	if w.queued != nil {
		w.queued[update.UpdateID] = make(chan struct{})
	}
	fresh = true
	return true
}

func (w *updateWindow) complete(id int64) (Update, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if old := w.recent[w.next]; old != 0 {
		delete(w.seen, old)
	}
	w.recent[w.next] = id
	w.next = (w.next + 1) % len(w.recent)
	actor := w.active[id]
	delete(w.active, id)
	if backlog := w.pending[actor]; len(backlog) > 0 {
		next := backlog[0]
		backlog[0] = Update{}
		w.pending[actor] = backlog[1:]
		w.waiting--
		w.active[next.UpdateID] = actor
		return next, true
	}
	delete(w.pending, actor)
	return Update{}, false
}

func tryEnqueueUpdate(ctx context.Context, queue chan<- Update, update Update) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case queue <- update:
		return true
	default:
		return false
	}
}

func startUpdateWorkers(ctx context.Context, queue <-chan Update, workers int, handle func(Update)) *sync.WaitGroup {
	var done sync.WaitGroup
	done.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer done.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case update, ok := <-queue:
					if !ok {
						return
					}
					handle(update)
				}
			}
		}()
	}
	return &done
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)

	botToken := strings.TrimSpace(os.Getenv("BOT_TOKEN"))
	if botToken == "" {
		log.Fatal("BOT_TOKEN must be set in Render environment variables.")
	}
	ownerIDs, err := loadOwnerIDs()
	if err != nil {
		log.Fatal(err)
	}
	mongoURI := strings.TrimSpace(os.Getenv("URI"))
	if mongoURI == "" {
		log.Fatal("URI must be set in Render environment variables.")
	}
	dbName := strings.TrimSpace(os.Getenv("DB_NAME"))
	if dbName == "" {
		dbName = "link_share"
	}

	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	rootCtx, cancelRoot := context.WithCancel(context.Background())
	defer cancelRoot()
	stopStartup := context.AfterFunc(signals, cancelRoot)

	bot := NewBot(botToken)
	startupCtx, cancelStartup := context.WithCancel(rootCtx)
	// Telegram and Atlas handshakes are independent on a cold start.
	var store *Store
	var storeErr error
	storeReady := make(chan struct{})
	go func() {
		defer close(storeReady)
		store, storeErr = NewStore(startupCtx, mongoURI, dbName)
	}()
	me, err := bot.GetMe(startupCtx)
	if err != nil {
		cancelStartup()
		log.Fatalf("getMe failed: %v", err)
	}
	bot.Me = me

	<-storeReady
	err = storeErr
	if err != nil {
		cancelStartup()
		log.Fatalf("MongoDB init failed: %v", err)
	}
	defer func() {
		dCtx, dCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer dCancel()
		_ = store.Client.Disconnect(dCtx)
	}()

	app := NewApp(rootCtx, bot, store, ownerIDs)
	if err := app.restorePendingExpiries(startupCtx); err != nil {
		log.Printf("Warning restoring pending expiries: %v", err)
	}
	if err := app.restorePendingBroadcasts(startupCtx); err != nil {
		log.Printf("Warning restoring pending broadcasts: %v", err)
	}
	cancelStartup()

	allowedUpdates := []string{"message", "channel_post", "callback_query"}
	publicURL := strings.TrimRight(strings.TrimSpace(os.Getenv("RENDER_EXTERNAL_URL")), "/")
	webhookSecret := strings.TrimSpace(os.Getenv("WEBHOOK_SECRET"))
	if webhookSecret == "" {
		webhookSecret, err = randomSecretToken()
		if err != nil {
			log.Fatalf("Could not generate webhook secret: %v", err)
		}
	}
	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "10000"
	}

	mux := http.NewServeMux()
	health := &healthCache{}
	healthHandler := func(w http.ResponseWriter, r *http.Request) {
		pCtx, pCancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer pCancel()
		w.Header().Set("Content-Type", "application/json")
		if err := health.check(pCtx, func(ctx context.Context) error { return store.Client.Ping(ctx, nil) }); err != nil {
			log.Printf("Health check database ping failed: %v", err)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"degraded","service":"Link-Share"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok","service":"Link-Share","database":"connected"}`))
	}
	mux.HandleFunc("/{$}", healthHandler)
	mux.HandleFunc("/health", healthHandler)

	if publicURL == "" {
		log.Fatal("RENDER_EXTERNAL_URL is required; Link Share runs in webhook-only mode")
	}

	updateQueue := make(chan Update, webhookQueueCapacity)
	updates := updateWindow{onAdmit: app.interruptOnCancel, queued: make(map[int64]chan struct{})}
	workersDone := startUpdateWorkers(rootCtx, updateQueue, webhookUpdateWorkers, func(update Update) {
		for {
			if update.Message != nil {
				update.Message.trace[2] = time.Now()
			}
			updates.claim(update.UpdateID)
			app.handleUpdate(update)
			next, ok := updates.complete(update.UpdateID)
			if !ok || rootCtx.Err() != nil {
				return
			}
			update = next
		}
	})

	webhookPath := fmt.Sprintf("/telegram/webhook/%d", me.ID)
	mux.HandleFunc(webhookPath, func(w http.ResponseWriter, r *http.Request) {
		arrival := time.Now()
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("X-Telegram-Bot-Api-Secret-Token") != webhookSecret {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxWebhookUpdateBytes)
		var update Update
		if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
			log.Printf("Failed to decode Telegram webhook update: %v", err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		if update.Message != nil {
			update.Message.trace = [3]time.Time{arrival, time.Now()}
		}
		if !updates.enqueue(signals, updateQueue, update) || !updates.awaitClaim(r.Context(), rootCtx, update.UpdateID) {
			http.Error(w, "temporarily busy", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	srv := &http.Server{
		Addr:              "0.0.0.0:" + port,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	whCtx, whCancel := context.WithCancel(rootCtx)
	webhookURL := publicURL + webhookPath
	if err := bot.SetWebhook(whCtx, webhookURL, webhookSecret, allowedUpdates, false); err != nil {
		whCancel()
		log.Fatalf("setWebhook failed: %v", err)
	}
	whCancel()
	log.Printf("Webhook active for @%s at %s with %d workers and queue capacity %d", me.Username, webhookURL, webhookUpdateWorkers, webhookQueueCapacity)

	stopStartup()
	go registerMenus(rootCtx, bot, ownerIDs)
	<-signals.Done()
	log.Println("Draining webhook workers...")
	shCtx, shCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer shCancel()
	shutdownErr := srv.Shutdown(shCtx)
	// No further admissions once all HTTP handlers exit. On a timeout,
	// cancel instead of closing a channel that could still have senders.
	if shutdownErr == nil {
		close(updateQueue)
	} else {
		cancelRoot()
	}
	stopDrain := context.AfterFunc(shCtx, cancelRoot)
	workersDone.Wait()
	app.cleanupDone.Wait()
	stopDrain()
	cancelRoot()
}

func registerMenus(startupCtx context.Context, bot *Bot, ownerIDs map[int64]bool) {
	// Set default administrator rights identical to Python bot.
	inviteRights := ChatAdministratorRights{
		CanInviteUsers: true,
	}
	_ = bot.SetMyDefaultAdministratorRights(startupCtx, inviteRights, false)
	_ = bot.SetMyDefaultAdministratorRights(startupCtx, inviteRights, true)

	// Register public and owner command menus.
	_ = bot.SetMyCommands(startupCtx, []BotCommand{
		{Command: "start", Description: "Start the Adventure ✨"},
	}, nil)

	ownerCommands := []BotCommand{
		{Command: "start", Description: "Start the Adventure ✨"},
		{Command: "owner", Description: "Open the owner panel"},
		{Command: "admin", Description: "Open the owner panel"},
		{Command: "settings", Description: "Open all bot settings"},
		{Command: "set", Description: "Configure Links Post"},
		{Command: "setstart", Description: "Configure Start Post & About"},
		{Command: "broadcast", Description: "Broadcast a message to all users"},
		{Command: "pbroadcast", Description: "Broadcast and pin a message for all users"},
		{Command: "all_info", Description: "List saved chats, IDs and full deep links"},
		{Command: "commands", Description: "Show Owner Commands"},
		{Command: "cancel", Description: "Cancel the active broadcast task"},
	}
	for ownerID := range ownerIDs {
		_ = bot.SetMyCommands(startupCtx, ownerCommands, BotCommandScopeChat{
			Type:   "chat",
			ChatID: ownerID,
		})
	}
	log.Printf("Bot command menus registered: public=/start; owner chats=%d", len(ownerIDs))
}
