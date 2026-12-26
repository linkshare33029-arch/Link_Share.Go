package main

import (
	"context"
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestBroadcastRequestDefinitelyRejected(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "bad request", err: &TelegramAPIError{ErrorCode: 400}, want: true},
		{name: "forbidden", err: &TelegramAPIError{ErrorCode: 403}, want: true},
		{name: "flood wait", err: &TelegramAPIError{ErrorCode: 429}, want: false},
		{name: "server error", err: &TelegramAPIError{ErrorCode: 500}, want: false},
		{name: "transport failure", err: errors.New("connection reset"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := broadcastRequestDefinitelyRejected(tt.err); got != tt.want {
				t.Fatalf("broadcastRequestDefinitelyRejected() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseBroadcastRecipientIDsDeduplicatesAndFiltersInvalidValues(t *testing.T) {
	got := parseBroadcastRecipientIDs("101, 202, 101, , invalid, 0, -3, 303")
	want := []int64{101, 202, 303}
	if len(got) != len(want) {
		t.Fatalf("recipient count = %d, want %d: %#v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("recipient IDs = %#v, want %#v", got, want)
		}
	}
}

func TestParseBroadcastRecipientIDsHandlesEmptyInput(t *testing.T) {
	if got := parseBroadcastRecipientIDs(" , , "); len(got) != 0 {
		t.Fatalf("empty recipient input returned IDs: %#v", got)
	}
}

func TestLoadBroadcastRecipientsReadsMongoUsersDocument(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("stored recipient list", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "test.users", mtest.FirstBatch, bson.D{
			{Key: "_id", Value: "all"},
			{Key: "id", Value: "101, 202, 101, invalid"},
		}))
		app := &App{Store: &Store{Users: mt.Coll}}
		got, err := app.loadBroadcastRecipients(context.Background())
		if err != nil {
			t.Fatalf("loadBroadcastRecipients() error = %v", err)
		}
		if len(got) != 2 || got[0] != 101 || got[1] != 202 {
			t.Fatalf("loadBroadcastRecipients() = %#v, want [101 202]", got)
		}
	})
}

func TestUpdateBroadcastTaskRequiresAnActiveCheckpoint(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("updates active checkpoint", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "n", Value: 1},
			bson.E{Key: "nModified", Value: 1},
		))
		app := &App{
			Store:   &Store{BroadcastTasks: mt.Coll},
			RootCtx: context.Background(),
		}
		task := &BroadcastTaskDoc{ID: "task-1", Status: "running", NextIndex: 2}
		if err := app.updateBroadcastTask(task); err != nil {
			t.Fatalf("updateBroadcastTask() error = %v", err)
		}
		if task.UpdatedAt.IsZero() {
			t.Fatal("updateBroadcastTask() did not set UpdatedAt")
		}
	})
	mt.Run("does not overwrite a cancelled checkpoint", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "n", Value: 0},
			bson.E{Key: "nModified", Value: 0},
		))
		app := &App{
			Store:   &Store{BroadcastTasks: mt.Coll},
			RootCtx: context.Background(),
		}
		task := &BroadcastTaskDoc{ID: "task-2", Status: "running"}
		if err := app.updateBroadcastTask(task); err == nil {
			t.Fatal("updateBroadcastTask() unexpectedly updated a missing/cancelled checkpoint")
		}
	})
}
