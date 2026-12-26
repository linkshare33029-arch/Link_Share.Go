package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestRevokeRecordOnlyTreatsKnownInactiveLinksAsSuccess(t *testing.T) {
	tests := []struct {
		name           string
		status         int
		response       string
		wantSuccess    bool
		wantDBUpdate   bool
		wantLastError  bool
	}{
		{
			name:         "revoked successfully",
			status:       http.StatusOK,
			response:     `{"ok":true,"result":true}`,
			wantSuccess:  true,
			wantDBUpdate: true,
		},
		{
			name:         "already revoked",
			status:       http.StatusBadRequest,
			response:     `{"ok":false,"error_code":400,"description":"Bad Request: invite link is already revoked"}`,
			wantSuccess:  true,
			wantDBUpdate: true,
		},
		{
			name:          "generic bad request",
			status:        http.StatusBadRequest,
			response:      `{"ok":false,"error_code":400,"description":"Bad Request: CHAT_ADMIN_REQUIRED"}`,
			wantSuccess:   false,
			wantLastError: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
			defer mt.Close()
			mt.Run("revoke", func(mt *mtest.T) {
				if tt.wantDBUpdate {
					mt.AddMockResponses(mtest.CreateSuccessResponse())
				}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tt.status)
					_, _ = w.Write([]byte(tt.response))
				}))
				defer server.Close()

				app := &App{
					Bot:   &Bot{BaseURL: server.URL + "/", Client: server.Client()},
					Store: &Store{Issued: mt.Coll},
				}
				record := &IssuedLink{
					ID:         primitive.NewObjectID(),
					ChatID:     -100123,
					InviteLink: "https://t.me/+test",
				}
				got := app.revokeRecord(context.Background(), record)
				if got != tt.wantSuccess {
					t.Fatalf("revokeRecord() = %v, want %v", got, tt.wantSuccess)
				}
				if (record.LastRevokeError != "") != tt.wantLastError {
					t.Fatalf("LastRevokeError = %q, want present=%v", record.LastRevokeError, tt.wantLastError)
				}
			})
		})
	}
}

func TestExpireOneLinkRevokesAndDeletesExpiredRecord(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	defer mt.Close()
	mt.Run("expired link", func(mt *mtest.T) {
		id := primitive.NewObjectID()
		expiresAt := time.Now().Add(-time.Second).UTC()
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "test.issued_links", mtest.FirstBatch, bson.D{
				{Key: "_id", Value: id},
				{Key: "invite_link", Value: "https://t.me/+expired"},
				{Key: "chat_id", Value: int64(-100123)},
				{Key: "expires_at", Value: expiresAt},
				{Key: "revoked", Value: false},
			}),
			mtest.CreateSuccessResponse(),
			mtest.CreateSuccessResponse(),
		)
		var apiCalls int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			apiCalls++
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
		}))
		defer server.Close()

		app := &App{
			Bot:      &Bot{BaseURL: server.URL + "/", Client: server.Client()},
			Store:    &Store{Issued: mt.Coll},
			RootCtx:  context.Background(),
			OwnerIDs: map[int64]bool{},
		}
		record := IssuedLink{ID: id, ExpiresAt: expiresAt, ChatID: -100123, InviteLink: "https://t.me/+expired"}
		app.expireOneLink(context.Background(), id.Hex(), record)
		if apiCalls != 1 {
			t.Fatalf("Telegram revoke calls = %d, want 1", apiCalls)
		}
	})
}

func TestExpireOneLinkStopsWhenTaskIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	app := &App{}
	record := IssuedLink{ExpiresAt: time.Now().Add(time.Hour)}
	app.expireOneLink(ctx, "cancelled", record)
}

func TestCancelExpiryTaskCancelsAndRemovesTask(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	app := &App{expiryCancels: map[string]context.CancelFunc{"link": cancel}}
	app.cancelExpiryTask("link")
	if _, ok := app.expiryCancels["link"]; ok {
		t.Fatal("cancelExpiryTask did not remove the task")
	}
	if ctx.Err() == nil {
		t.Fatal("cancelExpiryTask did not cancel the task context")
	}
}
