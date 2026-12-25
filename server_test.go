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
}
