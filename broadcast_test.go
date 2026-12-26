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
