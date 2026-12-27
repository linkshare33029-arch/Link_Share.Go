package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueuedWebhookRetriesShareClaim(t *testing.T) {
	ctx := context.Background()
	window := updateWindow{queued: make(map[int64]chan struct{})}
	queue := make(chan Update, 2)
	update := Update{UpdateID: 123}
	if !window.enqueue(ctx, queue, update) || !window.enqueue(ctx, queue, update) || len(queue) != 1 {
		t.Fatal("duplicate delivery was not coalesced")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if window.awaitClaim(cancelled, ctx, 123) {
		t.Fatal("acknowledged an unclaimed update")
	}
	result := make(chan bool, 1)
	go func() { result <- window.awaitClaim(ctx, ctx, 123) }()
	window.claim((<-queue).UpdateID)
	select {
	case ok := <-result:
		if !ok || !window.awaitClaim(ctx, ctx, 123) {
			t.Fatal("claim did not acknowledge the original and retry")
		}
	case <-time.After(time.Second):
		t.Fatal("claim did not wake the request")
	}
}

func TestConcurrentHealthChecksAndRecovery(t *testing.T) {
	var cache healthCache
	var calls atomic.Int32
	ping := func(context.Context) error {
		if calls.Add(1) == 1 {
			return errors.New("unavailable")
		}
		return nil
	}
	if cache.check(context.Background(), ping) == nil {
		t.Fatal("failed ping reported healthy")
	}
	var group sync.WaitGroup
	for i := 0; i < 50; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			if cache.check(context.Background(), ping) != nil {
				t.Error("failed health result was cached")
			}
		}()
	}
	group.Wait()
	if calls.Load() != 2 {
		t.Fatal("concurrent healthy probes were not coalesced")
	}
	cache.last = time.Now().Add(-time.Minute)
	if cache.check(context.Background(), ping) != nil || calls.Load() != 3 {
		t.Fatal("expired health result was reused")
	}
}

func TestCountOnlySuccessfulSocketBytes(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	var count atomic.Int64
	conn := countedConn{Conn: left, counter: &count}
	go func() { _, _ = right.Read(make([]byte, 10)) }()
	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	right.Close()
	if _, err := conn.Write([]byte("fail")); err == nil || count.Load() != 5 {
		t.Fatal("incorrect socket byte count")
	}
}

func BenchmarkLinkReceipt(b *testing.B) {
	raw := []byte(`{"message_id":55,"chat":{"id":12,"type":"private"},"from":{"id":33,"first_name":"Bot"},"photo":[{"file_id":"A","width":30,"height":40},{"file_id":"B","width":300,"height":400}],"caption":"Invite","caption_entities":[{"type":"bold","offset":0,"length":6}],"reply_markup":{"inline_keyboard":[[{"text":"Open","url":"https://t.me/+example"}]]}}`)
	b.Run("full", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			var msg Message
			if err := json.Unmarshal(raw, &msg); err != nil || msg.MessageID != 55 {
				b.Fatal(err)
			}
		}
	})
	b.Run("id", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			var msg MessageIDResp
			if err := json.Unmarshal(raw, &msg); err != nil || msg.MessageID != 55 {
				b.Fatal(err)
			}
		}
	})
}
