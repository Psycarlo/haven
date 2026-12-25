package main

import (
	"context"

	"github.com/barrydeen/haven/pkg/wot"
	"github.com/fiatjaf/khatru"
	"github.com/fiatjaf/khatru/policies"
	"github.com/nbd-wtf/go-nostr"
)

// Who may read a relay is checked in three places, because khatru treats them
// apart: RejectFilter runs only for REQs that ask for stored events, so a REQ
// with "limit": 0 skips it and still gets a live listener. PreventBroadcast is
// what keeps live events from connections that couldn't read them stored, and
// RejectCountFilter does the same for COUNT.

// privateAccess lets only clients logged in with a whitelisted key read /private.
func privateAccess(rl *khatru.Relay) {
	rl.RejectFilter = append(rl.RejectFilter, policies.MustAuth, MustBeWhitelistedToQuery)
	rl.RejectCountFilter = append(rl.RejectCountFilter, policies.MustAuth, MustBeWhitelistedToQuery)
	rl.PreventBroadcast = append(rl.PreventBroadcast, notWhitelistedToRead)
}

// privateDeletions keeps strangers from finding out what /private holds. khatru
// looks up what a deletion points at, and answers whether it's there, before any
// policy runs. That lookup finds nothing here: the store carries the deletion out
// itself, once it has been accepted.
func privateDeletions(rl *khatru.Relay, store *relayStore) {
	for i, query := range rl.QueryEvents {
		rl.QueryEvents[i] = func(ctx context.Context, filter nostr.Filter) (chan *nostr.Event, error) {
			if khatru.IsInternalCall(ctx) && khatru.GetConnection(ctx) != nil {
				return noEvents(), nil
			}
			return query(ctx, filter)
		}
	}
	rl.RejectEvent = append(rl.RejectEvent, func(ctx context.Context, event *nostr.Event) (bool, string) {
		if event.Kind != nostr.KindDeletion {
			return false, ""
		}
		targets, err := store.targets(ctx, event)
		if err != nil {
			return true, "error: " + err.Error()
		}
		for _, target := range targets {
			if target.PubKey != event.PubKey {
				return true, "blocked: you are not the author of this event"
			}
		}
		return false, ""
	})
}

// chatAccess lets only clients logged in with a key in the web of trust read /chat.
func chatAccess(rl *khatru.Relay) {
	rl.RejectFilter = append(rl.RejectFilter, policies.MustAuth, MustBeInWotToQuery)
	rl.RejectCountFilter = append(rl.RejectCountFilter, policies.MustAuth, MustBeInWotToQuery)
	rl.PreventBroadcast = append(rl.PreventBroadcast, notInWotToRead)
}

func notWhitelistedToRead(ws *khatru.WebSocket, _ *nostr.Event) bool {
	return !config.WhitelistedPubKeys.Has(ws.AuthedPublicKey)
}

func notInWotToRead(ws *khatru.WebSocket, _ *nostr.Event) bool {
	return ws.AuthedPublicKey == "" || !wot.GetInstance().Has(ws.Context, ws.AuthedPublicKey)
}
