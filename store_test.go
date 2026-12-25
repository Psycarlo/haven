package main

import (
	"context"
	"testing"
	"time"

	"github.com/nbd-wtf/go-nostr"
)

var engines = []string{"badger", "lmdb"}

// newTestDB opens an empty database of the given engine.
func newTestDB(t *testing.T, engine string) DBBackend {
	t.Helper()
	previousEngine, previousSize := config.DBEngine, config.LmdbMapSize
	config.DBEngine, config.LmdbMapSize = engine, 1<<28
	db := newDBBackend(t.TempDir())
	config.DBEngine, config.LmdbMapSize = previousEngine, previousSize
	if err := db.Init(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

func signedEvent(t *testing.T, secret string, kind int, createdAt nostr.Timestamp, content string, tags ...nostr.Tag) *nostr.Event {
	t.Helper()
	event := &nostr.Event{Kind: kind, CreatedAt: createdAt, Content: content, Tags: tags}
	if err := event.Sign(secret); err != nil {
		t.Fatal(err)
	}
	return event
}

// LMDB used to count the first matching event forever.
func TestCountEnds(t *testing.T) {
	for _, engine := range engines {
		t.Run(engine, func(t *testing.T) {
			db := newTestDB(t, engine)
			secret, _ := newKey(t)
			for i := range 3 {
				event := signedEvent(t, secret, nostr.KindTextNote, nostr.Timestamp(1000+i), "note")
				if err := db.SaveEvent(context.Background(), event); err != nil {
					t.Fatal(err)
				}
			}
			counted := make(chan int64, 1)
			go func() {
				count, err := db.CountEvents(context.Background(), nostr.Filter{Kinds: []int{nostr.KindTextNote}})
				if err != nil {
					t.Error(err)
				}
				counted <- count
			}()
			select {
			case count := <-counted:
				if count != 3 {
					t.Errorf("counted %d events, want 3", count)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("counting never ended")
			}
		})
	}
}
