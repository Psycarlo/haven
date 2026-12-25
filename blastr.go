package main

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nbd-wtf/go-nostr"
)

// blast sends an event to all the blastr relays at once, so one that doesn't
// answer keeps none of the others waiting.
func blast(ctx context.Context, ev *nostr.Event) (reached int64) {
	// The client that published the event may leave before the relays answer, which
	// would count as a timeout of each of them.
	ctx = context.WithoutCancel(ctx)
	var successCount atomic.Int64
	var sending sync.WaitGroup
	for _, url := range config.BlastrRelays {
		sending.Go(func() {
			if blastTo(ctx, url, ev) {
				successCount.Add(1)
			}
		})
	}
	sending.Wait()
	slog.Info("🔫 blasted event", "id", ev.ID, "relays", successCount.Load())
	return successCount.Load()
}

func blastTo(ctx context.Context, url string, ev *nostr.Event) bool {
	relay, err := pool.EnsureRelay(url)
	if err != nil {
		slog.Error("⛓️‍💥 error connecting to relay", "relay", url, "error", err)
		return false
	}
	timeout := time.Second * time.Duration(config.BlastrTimeoutSeconds)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := relay.Publish(ctx, *ev); err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			slog.Error("🚫 timeout publishing to relay", "relay", url, "timeout", timeout)
		} else {
			slog.Error("🚫 error publishing to relay", "relay", url, "error", err)
		}
		return false
	}
	return true
}
