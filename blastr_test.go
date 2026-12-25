package main

import (
	"context"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

func TestBlastReachesRelaysBesideADeadOne(t *testing.T) {
	received := make(chan string, 1)
	relay := khatru.NewRelay()
	relay.StoreEvent = append(relay.StoreEvent, func(_ context.Context, event *nostr.Event) error {
		received <- event.ID
		return nil
	})
	working := httptest.NewServer(relay)
	defer working.Close()
	// Takes connections, but never answers.
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	previousPool, previousRelays := pool, config.BlastrRelays
	poolCtx, closePool := context.WithCancel(context.Background())
	pool = nostr.NewSimplePool(poolCtx)
	config.BlastrRelays = []string{"ws://" + dead.Addr().String(), "ws" + strings.TrimPrefix(working.URL, "http")}

	// The client that published it is gone already.
	ctx, disconnect := context.WithCancel(context.Background())
	disconnect()
	secret, _ := newKey(t)
	event := signedEvent(t, secret, nostr.KindTextNote, nostr.Now(), "note")
	done := make(chan int64)
	go func() { done <- blast(ctx, event) }()

	select {
	case id := <-received:
		if id != event.ID {
			t.Errorf("the relay got event %s", id)
		}
	case <-time.After(3 * time.Second):
		t.Error("the event didn't reach the working relay")
	}

	_ = dead.Close()
	closePool()
	if reached := <-done; reached != 1 {
		t.Errorf("counted %d relays that took the event", reached)
	}
	pool, config.BlastrRelays = previousPool, previousRelays
}
