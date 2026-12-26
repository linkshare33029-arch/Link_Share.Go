package main

import (
	"errors"
	"testing"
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
