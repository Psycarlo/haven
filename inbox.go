package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/fiatjaf/eventstore"
	"github.com/nbd-wtf/go-nostr"

	"github.com/barrydeen/haven/pkg/wot"
)

// subscribeInboxAndChat stores the events that tag whitelisted pubkeys as the
// import relays get them.
func subscribeInboxAndChat(ctx context.Context) {
	log.Println("📢 subscribing to inbox")

	events := make(chan nostr.RelayEvent)
	for _, relay := range config.ImportSeedRelays {
		go followTagged(ctx, relay, events)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-events:
			importTaggedEvent(ctx, ev)
		}
	}
}

// followTagged passes on a relay's events that tag whitelisted pubkeys, for as
// long as the context lasts. The pool reconnects by itself, but never asks again
// after a relay closes the subscription, and doesn't know when the whitelist changes.
func followTagged(ctx context.Context, relay string, events chan<- nostr.RelayEvent) {
	lastConnected := nostr.Now()
	for ctx.Err() == nil {
		var closed bool
		if lastConnected, closed = followTaggedOnce(ctx, relay, lastConnected, events); !closed {
			continue
		}
		wait := max(time.Duration(config.InboxPullIntervalSeconds)*time.Second, time.Minute)
		slog.Debug("ℹ️ a relay closed the inbox subscription", "relay", relay, "next try in", wait)
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

// followTaggedOnce lasts until the relay closes the subscription or the whitelist
// changes. It takes and returns when the relay was last known to be connected.
func followTaggedOnce(ctx context.Context, relay string, lastConnected nostr.Timestamp, events chan<- nostr.RelayEvent) (_ nostr.Timestamp, closed bool) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	check := time.NewTicker(max(config.ListsReloadInterval, time.Second))
	defer check.Stop()

	since := lastConnected - 5*60 // Events may take a while to reach the relay.
	pubkeys := config.WhitelistedPubKeys.Set()
	stream := pool.SubscribeMany(ctx, []string{relay}, nostr.Filter{
		Tags:  nostr.TagMap{"p": slices.Collect(maps.Keys(pubkeys))},
		Since: &since,
	})
	for {
		select {
		case <-ctx.Done():
			return lastConnected, false
		case ev, more := <-stream:
			if !more {
				return lastConnected, true
			}
			select {
			case events <- ev:
			case <-ctx.Done():
				return lastConnected, false
			}
		case <-check.C:
			if connection, ok := pool.Relays.Load(nostr.NormalizeURL(relay)); ok && connection.IsConnected() {
				lastConnected = nostr.Now()
			}
			if !maps.Equal(pubkeys, config.WhitelistedPubKeys.Set()) {
				return lastConnected, false
			}
		}
	}
}

func importTaggedEvent(ctx context.Context, ev nostr.RelayEvent) {
	if config.BlacklistedPubKeys.Has(ev.PubKey) {
		slog.Debug("🚫discarding imported note from blacklisted pubkey", "pubkey", ev.PubKey, "id", ev.ID)
		return
	}
	if !wot.GetInstance().Has(ctx, ev.PubKey) && ev.Kind != nostr.KindGiftWrap {
		return
	}
	tagsWhitelisted := false
	for tag := range ev.Tags.FindAll("p") {
		tagsWhitelisted = tagsWhitelisted || config.WhitelistedPubKeys.Has(tag[1])
	}
	if !tagsWhitelisted {
		return
	}

	db := eventstore.RelayWrapper{Store: inboxDB}
	if ev.Kind == nostr.KindGiftWrap {
		db = eventstore.RelayWrapper{Store: chatDB}
	}

	slog.Debug("ℹ️ importing event", "kind", ev.Kind, "id", ev.ID, "relay", ev.Relay.URL)

	if isDuplicate(ctx, db, ev.Event) {
		slog.Debug("ℹ️ skipping duplicate event", "id", ev.ID)
		return
	}

	if err := db.Publish(ctx, *ev.Event); errors.Is(err, errDeleted) {
		slog.Debug("🚫 skipping deleted event", "id", ev.ID)
		return
	} else if err != nil {
		log.Println("🚫 error importing tagged note", ev.ID, ":", "from relay", ev.Relay.URL, ":", err)
		return
	}

	switch ev.Kind {
	case nostr.KindTextNote:
		log.Println("📰 new note in your inbox")
	case nostr.KindReaction:
		log.Println(ev.Content, "new reaction in your inbox")
	case nostr.KindZap:
		log.Println("⚡️ new zap in your inbox")
	case nostr.KindEncryptedDirectMessage:
		log.Println("🔒✉️ new encrypted message in your inbox")
	case nostr.KindGiftWrap:
		log.Println("🎁🔒️✉️ new gift-wrapped message in your chat relay")
	case nostr.KindRepost:
		log.Println("🔁 new repost in your inbox")
	case nostr.KindFollowList:
		// do nothing
	default:
		log.Println("📦 new event kind", ev.Kind, "event in your inbox")
	}
}

func isDuplicate(ctx context.Context, db eventstore.RelayWrapper, event *nostr.Event) bool {
	filter := nostr.Filter{
		IDs:   []string{event.ID},
		Since: &event.CreatedAt,
		Limit: 1,
	}

	events, err := db.QuerySync(ctx, filter)
	if err != nil {
		log.Println("🚫 error querying for event", event.ID, ":", err)
		return false
	}

	return len(events) > 0
}
