package main

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

// startImportRelay answers filters with the function, and uses a new pool to reach it.
func startImportRelay(t *testing.T, reject func(nostr.Filter) (bool, string)) (*khatru.Relay, string) {
	t.Helper()
	relay := khatru.NewRelay()
	relay.RejectFilter = append(relay.RejectFilter, func(_ context.Context, filter nostr.Filter) (bool, string) {
		return reject(filter)
	})
	server := httptest.NewServer(relay)
	t.Cleanup(server.Close)
	previousPool, previousInterval := pool, config.ListsReloadInterval
	ctx, cancel := context.WithCancel(context.Background())
	pool, config.ListsReloadInterval = nostr.NewSimplePool(ctx), 0
	t.Cleanup(func() {
		cancel()
		pool, config.ListsReloadInterval = previousPool, previousInterval
	})
	return relay, "ws" + strings.TrimPrefix(server.URL, "http")
}

func TestInboxFollowsTheWhitelist(t *testing.T) {
	filters := make(chan nostr.Filter, 10)
	_, url := startImportRelay(t, func(filter nostr.Filter) (bool, string) {
		filters <- filter
		return false, ""
	})
	followInTheBackground(t, url)
	next := func() nostr.Filter {
		select {
		case filter := <-filters:
			return filter
		case <-time.After(5 * time.Second):
			t.Fatal("the relay wasn't asked for events")
			return nostr.Filter{}
		}
	}

	before := next()
	_, added := newKey(t)
	whitelist(t, added)
	after := next()
	if len(after.Tags["p"]) != len(before.Tags["p"])+1 {
		t.Errorf("asked for %d pubkeys after adding one to %d", len(after.Tags["p"]), len(before.Tags["p"]))
	}
	if after.Since == nil || *after.Since > nostr.Now()-2*24*60*60 {
		t.Error("gift wraps, which have dates of up to two days ago, would be lost")
	}
}

func followInTheBackground(t *testing.T, url string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		followTagged(ctx, url, make(chan nostr.RelayEvent))
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func TestInboxAsksAgainAfterClosedSubscriptions(t *testing.T) {
	previous := config.InboxPullIntervalSeconds
	config.InboxPullIntervalSeconds = 0
	t.Cleanup(func() { config.InboxPullIntervalSeconds = previous })
	asked := make(chan struct{}, 10)
	_, url := startImportRelay(t, func(nostr.Filter) (bool, string) {
		asked <- struct{}{}
		return true, "error: shutting down"
	})
	followInTheBackground(t, url)
	for range 2 {
		select {
		case <-asked:
		case <-time.After(5 * time.Second):
			t.Fatal("the relay wasn't asked again")
		}
	}
}

func TestInboxKnowsHowLongItWasConnected(t *testing.T) {
	_, url := startImportRelay(t, func(nostr.Filter) (bool, string) { return false, "" })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	hourAgo := nostr.Now() - 60*60
	if last, _ := followTaggedOnce(ctx, url, hourAgo, make(chan nostr.RelayEvent)); last < nostr.Now()-10 {
		t.Errorf("last seen connected %d seconds ago", nostr.Now()-last)
	}
}
