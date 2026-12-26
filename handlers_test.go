package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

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
