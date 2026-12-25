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
		wait := max(time.Duration(config.InboxPullIntervalSeconds)*time.Second, time.Second)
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

	// Gift wraps have dates of up to two days ago (NIP-59), and events may take a while
	// to reach the relay.
	since := lastConnected - 2*24*60*60 - 5*60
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

// storeForTagged decides whether an event from a public relay belongs in the inbox
// or the chat relay.
func storeForTagged(ctx context.Context, event *nostr.Event) (db eventstore.RelayWrapper, wanted bool) {
	if config.BlacklistedPubKeys.Has(event.PubKey) {
		slog.Debug("🚫 skipping tagged event from blacklisted pubkey", "pubkey", event.PubKey, "id", event.ID)
		return db, false
	}
	if !wot.GetInstance().Has(ctx, event.PubKey) && event.Kind != nostr.KindGiftWrap {
		return db, false
	}
	for tag := range event.Tags.FindAll("p") {
		if !config.WhitelistedPubKeys.Has(tag[1]) {
			continue
		}
		if event.Kind == nostr.KindGiftWrap {
			return eventstore.RelayWrapper{Store: chatDB}, true
		}
		return eventstore.RelayWrapper{Store: inboxDB}, true
	}
	return db, false
}

func importTaggedEvent(ctx context.Context, ev nostr.RelayEvent) {
	db, wanted := storeForTagged(ctx, ev.Event)
	if !wanted {
		return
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
