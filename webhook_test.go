package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestWebhookUpdateQueueAppliesBackpressure(t *testing.T) {
	queue := make(chan Update, 1)
	if !tryEnqueueUpdate(context.Background(), queue, Update{UpdateID: 1}) {
		t.Fatal("first update should fit in an empty queue")
	}
	if tryEnqueueUpdate(context.Background(), queue, Update{UpdateID: 2}) {
		t.Fatal("full queue must reject the next update so Telegram can retry")
	}
	if got := len(queue); got != 1 {
		t.Fatalf("queued updates = %d, want 1", got)
	}
}

func TestWebhookUpdateQueueRejectsAfterShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	queue := make(chan Update, 1)
	if tryEnqueueUpdate(ctx, queue, Update{UpdateID: 1}) {
		t.Fatal("shutdown context must reject webhook updates")
	}
	if len(queue) != 0 {
		t.Fatalf("queued updates after shutdown = %d, want 0", len(queue))
	}
}

func TestWebhookWorkerLimitsAreBounded(t *testing.T) {
	if webhookUpdateWorkers <= 0 || webhookQueueCapacity <= webhookUpdateWorkers {
		t.Fatalf("invalid webhook worker/queue bounds: workers=%d queue=%d", webhookUpdateWorkers, webhookQueueCapacity)
	}
	if maxWebhookUpdateBytes <= 0 {
		t.Fatalf("invalid webhook body limit: %d", maxWebhookUpdateBytes)
	}
}

func TestWebhookWorkersProcessQueuedUpdatesAndStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	queue := make(chan Update, 2)
	var processed atomic.Int32
	workersDone := startUpdateWorkers(ctx, queue, 2, func(Update) {
		processed.Add(1)
	})
	queue <- Update{UpdateID: 1}
	queue <- Update{UpdateID: 2}

	deadline := time.Now().Add(time.Second)
	for processed.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	workersDone.Wait()
	if got := processed.Load(); got != 2 {
		t.Fatalf("processed updates = %d, want 2", got)
	}
}
