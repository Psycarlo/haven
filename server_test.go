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
// that reaches the outside. khatru can't undo that, so it only works once.
func startRelays(t *testing.T) string {
	t.Helper()
	if privateRelay.Info.Name != khatru.NewRelay().Info.Name {
		t.Skip("the relays were started by an earlier run (-count)")
	}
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
	for name, relay := range map[string]*khatru.Relay{"private": privateRelay, "chat": chatRelay, "inbox": inboxRelay} {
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

	t.Run("deletions", func(t *testing.T) {
		giftWrapSecret, giftWrapKey := newKey(t)
		for path, test := range map[string]struct {
			db    *relayStore
			event *nostr.Event
			// Who signed it, which may not be who sent it.
			secret, author string
		}{
			"/private": {privateDB, signedEvent(t, ownerSecret, 30078, nostr.Now(), "settings", nostr.Tag{"d", "app"}), ownerSecret, owner},
			"/chat":    {chatDB, signedEvent(t, giftWrapSecret, nostr.KindGiftWrap, nostr.Now(), "message", nostr.Tag{"p", owner}), giftWrapSecret, giftWrapKey},
			"/inbox":   {inboxDB, signedEvent(t, ownerSecret, nostr.KindTextNote, nostr.Now(), "note", nostr.Tag{"p", owner}), ownerSecret, owner},
			"/":        {outboxDB, signedEvent(t, ownerSecret, nostr.KindTextNote, nostr.Now(), "another note"), ownerSecret, owner},
		} {
			t.Run(path, func(t *testing.T) {
				member := connect(t, ws+path, "")
				got := answer(t, member, test.event)
				if strings.HasPrefix(got, "auth-required:") {
					member.logIn(t, ownerSecret)
					got = answer(t, member, test.event)
				}
				if got != "ok" {
					t.Fatal(got)
				}
				deleting := func(secret string, event *nostr.Event) *nostr.Event {
					return signedEvent(t, secret, nostr.KindDeletion, nostr.Now(), "", nostr.Tag{"e", event.ID})
				}

				strangerSecret, _ := newKey(t)
				stranger := connect(t, ws+path, "")
				missing := signedEvent(t, ownerSecret, nostr.KindTextNote, nostr.Now(), "never sent")
				gotStored, gotMissing := answer(t, stranger, deleting(strangerSecret, test.event)), answer(t, stranger, deleting(strangerSecret, missing))
				if gotStored != gotMissing || !strings.HasPrefix(gotStored, "auth-required:") {
					t.Errorf("a stranger's deletion answered %q for a stored event and %q for a missing one", gotStored, gotMissing)
				}
				if !isStored(t, test.db, test.event) {
					t.Fatal("a stranger deleted the event")
				}

				if got := answer(t, stranger, deleting(test.secret, test.event)); got != "ok" || isStored(t, test.db, test.event) {
					t.Errorf("the author's deletion answered %q", got)
				}
				if got := answer(t, member, test.event); got != errDeleted.Error() || isStored(t, test.db, test.event) {
					t.Errorf("sending the deleted event again answered %q", got)
				}
			})
		}

		note := signedEvent(t, ownerSecret, nostr.KindTextNote, nostr.Now(), "someone else's")
		save(t, privateDB, note)
		friendSecret, friend := newKey(t)
		whitelist(t, friend)
		deletion := signedEvent(t, friendSecret, nostr.KindDeletion, nostr.Now(), "", nostr.Tag{"e", note.ID})
		if got := answer(t, connect(t, ws+"/private", friendSecret), deletion); got != "blocked: you are not the author of this event" {
			t.Errorf("another member's deletion answered %q", got)
		}
	})

	t.Run("chat and inbox wait for the web of trust", func(t *testing.T) {
		trustReady.Store(false)
		defer trustReady.Store(true)
		for path, want := range map[string]int{"/chat": 503, "/inbox": 503, "/private": 101, "/": 101} {
			if got := upgrade(t, url+path); got != want {
				t.Errorf("a websocket to %s answered %d while it's being built, want %d", path, got, want)
			}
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

// upgrade asks for a websocket and returns the status code.
func upgrade(t *testing.T, url string) int {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"Connection": "Upgrade", "Upgrade": "websocket", "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
	} {
		request.Header.Set(name, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	return response.StatusCode
}
