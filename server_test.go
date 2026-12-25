package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
	"github.com/spf13/afero"

	"github.com/barrydeen/haven/pkg/wot"
)

// startRelays runs all the relays on a new folder, as main does, minus anything
// that reaches the outside. They're set up once: khatru can't undo it.
func startRelays(t *testing.T) string {
	t.Helper()
	templates, err := os.ReadFile("templates/index.html")
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	if err := os.Mkdir("templates", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("templates/index.html", templates, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, name := range relayNames {
		prefix := strings.ToUpper(name) + "_RELAY_"
		t.Setenv(prefix+"CONNECTION_RATE_LIMITER_MAX_TOKENS", "10000")
		t.Setenv(prefix+"EVENT_IP_LIMITER_MAX_TOKENS", "10000")
	}

	previous := config
	t.Cleanup(func() { config = previous })
	config.BlastrRelays = nil
	fs = afero.NewOsFs()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	wot.Initialize(ctx, wot.NewSimpleInMemory(nil, config.WhitelistedPubKeys.Set, nil, 1, 0, 1))
	trustReady.Store(true)
	initRelays(ctx)
	t.Cleanup(func() {
		for _, db := range dbs {
			db.Close()
		}
	})

	server := httptest.NewServer(http.HandlerFunc(dynamicRelayHandler))
	t.Cleanup(server.Close)
	// Clients log in to the address they connected to.
	for name, relay := range map[string]*khatru.Relay{"private": privateRelay, "chat": chatRelay} {
		relay.ServiceURL = server.URL + "/" + name
	}
	return server.URL
}

func TestRelays(t *testing.T) {
	url := startRelays(t)
	ws := "ws" + strings.TrimPrefix(url, "http")
	ownerSecret, owner := newKey(t)
	whitelist(t, owner)

	answer := func(t *testing.T, client *testClient, event *nostr.Event) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.relay.Publish(ctx, *event); err != nil {
			return strings.TrimPrefix(err.Error(), "msg: ")
		}
		return "ok"
	}

	t.Run("a d tag without a value is refused", func(t *testing.T) {
		for _, path := range []string{"/private", "/chat", "/inbox", "/"} {
			event := signedEvent(t, ownerSecret, 30023, nostr.Now(), "article", nostr.Tag{"d"})
			if got := answer(t, connect(t, ws+path, ""), event); !strings.HasPrefix(got, "invalid:") {
				t.Errorf("%s answered %q", path, got)
			}
		}
	})

	t.Run("deletions don't tell strangers what is private", func(t *testing.T) {
		note := signedEvent(t, ownerSecret, 30078, nostr.Now(), "settings", nostr.Tag{"d", "app"})
		member := connect(t, ws+"/private", ownerSecret)
		if got := answer(t, member, note); got != "ok" {
			t.Fatal(got)
		}
		strangerSecret, _ := newKey(t)
		stranger := connect(t, ws+"/private", "")
		deleting := func(secret, d string) *nostr.Event {
			return signedEvent(t, secret, nostr.KindDeletion, nostr.Now(), "", nostr.Tag{"a", "30078:" + owner + ":" + d})
		}
		stored, missing := answer(t, stranger, deleting(strangerSecret, "app")), answer(t, stranger, deleting(strangerSecret, "other"))
		if stored != missing || !strings.HasPrefix(stored, "auth-required:") {
			t.Errorf("a stranger's deletion answered %q for a stored event and %q for a missing one", stored, missing)
		}
		if !isStored(t, privateDB, note) {
			t.Fatal("a stranger deleted a private event")
		}

		friendSecret, friend := newKey(t)
		whitelist(t, friend)
		if got := answer(t, connect(t, ws+"/private", friendSecret), deleting(friendSecret, "app")); got != "blocked: you are not the author of this event" {
			t.Errorf("another member's deletion answered %q", got)
		}
		if got := answer(t, member, deleting(ownerSecret, "app")); got != "ok" || isStored(t, privateDB, note) {
			t.Errorf("the author's deletion answered %q", got)
		}
	})
	t.Run("reactions are counted", func(t *testing.T) {
		client := connect(t, ws+"/", "")
		note := signedEvent(t, ownerSecret, nostr.KindTextNote, nostr.Now(), "note")
		for i := range 3 {
			reaction := signedEvent(t, ownerSecret, nostr.KindReaction, nostr.Timestamp(1000+i), "+", nostr.Tag{"e", note.ID})
			if got := answer(t, client, reaction); got != "ok" {
				t.Fatal(got)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		filter := nostr.Filter{Kinds: []int{nostr.KindReaction}, Tags: nostr.TagMap{"e": []string{note.ID}}}
		if count, _, err := client.relay.Count(ctx, nostr.Filters{filter}); err != nil || count != 3 {
			t.Errorf("counted %d reactions, want 3 (%v)", count, err)
		}
	})
	t.Run("every relay has a page", func(t *testing.T) {
		for path, address := range map[string]string{"/private": "/private", "/chat": "/chat", "/inbox": "/inbox", "/": "/outbox"} {
			code, page := send(t, "GET", url+path, "", "")
			if code != http.StatusOK || !strings.Contains(page, "wss://"+config.RelayURL+address) {
				t.Errorf("GET %s answered %d without the address of the relay", path, code)
			}
		}
	})

	t.Run("blossom", func(t *testing.T) { testBlossom(t, url, ownerSecret, owner) })
}
