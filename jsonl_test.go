package main

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nbd-wtf/go-nostr"
)

func exported(t *testing.T, store *relayStore) string {
	t.Helper()
	var out bytes.Buffer
	if err := exportDB(context.Background(), store, &out); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

// A page of the export holds 1000 events: a second with more used to end it.
func TestExportKeepsEveryEvent(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, _ := newKey(t)
		for i := range 2100 {
			save(t, store, signedEvent(t, secret, nostr.KindTextNote, nostr.Timestamp(1000+i/2090), fmt.Sprint(i)))
		}
		if lines := strings.Count(exported(t, store), "\n"); lines != 2100 {
			t.Errorf("exported %d of 2100 events", lines)
		}
	})
}

// Some are read from the database after all, and some must be added at the end.
func TestExportIncludesEventsSavedMeanwhile(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, _ := newKey(t)
		save(t, store, signedEvent(t, secret, nostr.KindProfileMetadata, 500, "old profile"))
		for i := range pageSize + 10 {
			save(t, store, signedEvent(t, secret, nostr.KindTextNote, nostr.Timestamp(1000+i), "note"))
		}
		profile := signedEvent(t, secret, nostr.KindProfileMetadata, 5000, "new profile")
		late := signedEvent(t, secret, nostr.KindTextNote, 600, "imported meanwhile")
		visited := map[string]int{}
		err := store.eachEventWhileLive(context.Background(), func(event *nostr.Event) error {
			if len(visited) == 0 {
				save(t, store, profile, late)
			}
			visited[event.ID]++
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(visited) != pageSize+12 || visited[profile.ID] != 1 || visited[late.ID] != 1 {
			t.Errorf("visited %d events, the new profile %d times and the imported note %d times",
				len(visited), visited[profile.ID], visited[late.ID])
		}
		for _, times := range visited {
			if times != 1 {
				t.Fatalf("an event was visited %d times", times)
			}
		}
	})
}

// A backup restores to the same events on either engine, over newer or older ones.
func TestBackupAndRestore(t *testing.T) {
	secret, _ := newKey(t)
	events := []*nostr.Event{
		signedEvent(t, secret, nostr.KindTextNote, 1000, "note"),
		signedEvent(t, secret, nostr.KindTextNote, 1000, "another at the same time"),
		signedEvent(t, secret, nostr.KindProfileMetadata, 1005, "profile"),
		signedEvent(t, secret, 30023, 1006, "article", nostr.Tag{"d", "a"}),
		signedEvent(t, secret, nostr.KindDeletion, 1007, "", nostr.Tag{"e", strings.Repeat("a", 64)}),
	}
	previous := dbs
	t.Cleanup(func() { dbs = previous })
	for _, engines := range [][2]string{{"badger", "lmdb"}, {"lmdb", "badger"}} {
		t.Run(engines[0]+" to "+engines[1], func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "backup.zip")
			source, target := newTestStore(t, engines[0]), newTestStore(t, engines[1])
			save(t, source, events...)
			save(t, target,
				signedEvent(t, secret, nostr.KindProfileMetadata, 1001, "older profile"),
				signedEvent(t, secret, 30023, 1001, "older article", nostr.Tag{"d", "a"}),
			)

			dbs = map[string]*relayStore{"outbox": source}
			if err := exportToZip(context.Background(), file); err != nil {
				t.Fatal(err)
			}
			dbs = map[string]*relayStore{"outbox": target}
			for range 2 { // Restoring again changes nothing.
				if err := importFromZip(context.Background(), file); err != nil {
					t.Fatal(err)
				}
			}
			if exported(t, source) != exported(t, target) {
				t.Error("the restored database differs from the backed up one")
			}
		})
	}
}
