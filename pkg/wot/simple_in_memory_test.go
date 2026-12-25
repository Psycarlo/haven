package wot

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fiatjaf/eventstore/slicestore"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

func newKey(t *testing.T) (secret, pubkey string) {
	t.Helper()
	secret = nostr.GeneratePrivateKey()
	pubkey, err := nostr.GetPublicKey(secret)
	if err != nil {
		t.Fatal(err)
	}
	return secret, pubkey
}

func followList(t *testing.T, secret string, follows ...string) *nostr.Event {
	t.Helper()
	event := &nostr.Event{Kind: nostr.KindFollowList, CreatedAt: nostr.Now()}
	for _, pubkey := range follows {
		event.Tags = append(event.Tags, nostr.Tag{"p", pubkey})
	}
	if err := event.Sign(secret); err != nil {
		t.Fatal(err)
	}
	return event
}

// startRelay serves the events.
func startRelay(t *testing.T, events ...*nostr.Event) *httptest.Server {
	t.Helper()
	store := &slicestore.SliceStore{}
	if err := store.Init(); err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if err := store.SaveEvent(context.Background(), event); err != nil {
			t.Fatal(err)
		}
	}
	relay := khatru.NewRelay()
	relay.QueryEvents = append(relay.QueryEvents, store.QueryEvents)
	server := httptest.NewServer(relay)
	t.Cleanup(server.Close)
	return server
}

// startHangingRelay never finishes answering a query.
func startHangingRelay(t *testing.T) *httptest.Server {
	t.Helper()
	relay := khatru.NewRelay()
	relay.QueryEvents = append(relay.QueryEvents, func(ctx context.Context, _ nostr.Filter) (chan *nostr.Event, error) {
		events := make(chan *nostr.Event)
		go func() {
			<-ctx.Done()
			close(events)
		}()
		return events, nil
	})
	server := httptest.NewServer(relay)
	t.Cleanup(server.Close)
	return server
}

func newModel(t *testing.T, depth int, owner string, relays ...*httptest.Server) *SimpleInMemory {
	t.Helper()
	var urls []string
	for _, relay := range relays {
		urls = append(urls, "ws"+strings.TrimPrefix(relay.URL, "http"))
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	whitelist := func() map[string]struct{} { return map[string]struct{}{owner: {}} }
	return NewSimpleInMemory(nostr.NewSimplePool(ctx), whitelist, urls, depth, 1, 1)
}

func TestOneHangingRelayDoesNotEmptyTheWeb(t *testing.T) {
	ownerSecret, owner := newKey(t)
	friendSecret, friend := newKey(t)
	_, friendOfFriend := newKey(t)
	_, stranger := newKey(t)
	relay := startRelay(t, followList(t, ownerSecret, friend), followList(t, friendSecret, friendOfFriend))
	for depth, trusted := range map[int][]string{2: {owner, friend}, 3: {owner, friend, friendOfFriend}} {
		model := newModel(t, depth, owner, relay, startHangingRelay(t))
		model.Init(context.Background())
		for _, pubkey := range trusted {
			if !model.Has(context.Background(), pubkey) {
				t.Errorf("depth %d: someone who should be trusted isn't", depth)
			}
		}
		if model.Has(context.Background(), stranger) {
			t.Errorf("depth %d: a stranger is trusted", depth)
		}
	}
}

func TestRefreshWithoutRelaysKeepsTheWeb(t *testing.T) {
	ownerSecret, owner := newKey(t)
	friendSecret, friend := newKey(t)
	_, friendOfFriend := newKey(t)
	for depth, trusted := range map[int]string{2: friend, 3: friendOfFriend} {
		relay := startRelay(t, followList(t, ownerSecret, friend), followList(t, friendSecret, friendOfFriend))
		model := newModel(t, depth, owner, relay)
		model.Init(context.Background())
		if !model.Has(context.Background(), trusted) {
			t.Fatalf("depth %d: someone who should be trusted isn't", depth)
		}
		// Closing the relay would leave the websocket open.
		model.SeedRelays = []string{"ws://127.0.0.1:1"}
		model.Refresh(context.Background())
		if !model.Has(context.Background(), trusted) {
			t.Errorf("depth %d: a refresh without any relay ended someone's trust", depth)
		}
	}
}

func TestUnfollowedPubkeysAreNoLongerTrusted(t *testing.T) {
	ownerSecret, owner := newKey(t)
	_, friend := newKey(t)
	_, other := newKey(t)
	model := newModel(t, 3, owner, startRelay(t, followList(t, ownerSecret, friend, other)))
	model.Init(context.Background())
	relay := startRelay(t, followList(t, ownerSecret, other))
	model.SeedRelays = []string{"ws" + strings.TrimPrefix(relay.URL, "http")}
	model.Refresh(context.Background())
	if model.Has(context.Background(), friend) || !model.Has(context.Background(), other) {
		t.Error("the web doesn't match the new follow list")
	}
}

func TestNewWhitelistEntriesAreTrustedRightAway(t *testing.T) {
	_, owner := newKey(t)
	_, added := newKey(t)
	model := newModel(t, 1, owner)
	model.Init(context.Background())
	model.WhitelistedPubKeys = func() map[string]struct{} { return map[string]struct{}{owner: {}, added: {}} }
	if !model.Has(context.Background(), added) {
		t.Error("a pubkey added to the whitelist isn't trusted")
	}
}
