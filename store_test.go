package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fiatjaf/eventstore"
	"github.com/fiatjaf/eventstore/badger"
	"github.com/fiatjaf/eventstore/lmdb"
	"github.com/nbd-wtf/go-nostr"
)

// newTestStore opens an empty database of the given engine.
func newTestStore(t *testing.T, engine string) *relayStore {
	t.Helper()
	previousEngine, previousSize := config.DBEngine, config.LmdbMapSize
	config.DBEngine, config.LmdbMapSize = engine, 1<<28
	store := newRelayStore(t.TempDir())
	config.DBEngine, config.LmdbMapSize = previousEngine, previousSize
	if err := store.Init(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store
}

// onEachEngine runs a test on an empty database of every engine.
func onEachEngine(t *testing.T, test func(t *testing.T, store *relayStore)) {
	for _, engine := range []string{"badger", "lmdb"} {
		t.Run(engine, func(t *testing.T) {
			store := newTestStore(t, engine)
			t.Parallel()
			test(t, store)
		})
	}
}

// signedEvent counts small dates from a recent one: Badger's index of tags mixes up
// values and dates, which only shows with dates like those in production.
func signedEvent(t *testing.T, secret string, kind int, createdAt nostr.Timestamp, content string, tags ...nostr.Tag) *nostr.Event {
	t.Helper()
	if createdAt < 1_000_000 {
		createdAt += 1_782_000_000
	}
	event := &nostr.Event{Kind: kind, CreatedAt: createdAt, Content: content, Tags: tags}
	if err := event.Sign(secret); err != nil {
		t.Fatal(err)
	}
	return event
}

// publish stores an event the way khatru does.
func publish(store *relayStore, event *nostr.Event) error {
	if nostr.IsRegularKind(event.Kind) {
		return store.SaveEvent(context.Background(), event)
	}
	return store.ReplaceEvent(context.Background(), event)
}

func save(t *testing.T, store *relayStore, events ...*nostr.Event) {
	t.Helper()
	for _, event := range events {
		if err := publish(store, event); err != nil {
			t.Fatalf("storing kind %d: %v", event.Kind, err)
		}
	}
}

func stored(t *testing.T, store *relayStore, filter nostr.Filter) []string {
	t.Helper()
	ids := []string{}
	err := eachEvent(context.Background(), store, filter, func(event *nostr.Event) error {
		ids = append(ids, event.ID)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

func isStored(t *testing.T, store *relayStore, event *nostr.Event) bool {
	t.Helper()
	return len(stored(t, store, nostr.Filter{IDs: []string{event.ID}})) == 1
}

// LMDB used to count the first matching event forever.
func TestCountEnds(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, _ := newKey(t)
		for i := range 3 {
			save(t, store, signedEvent(t, secret, nostr.KindTextNote, nostr.Timestamp(1000+i), "note"))
		}
		counted := make(chan int64, 1)
		go func() {
			count, err := store.CountEvents(context.Background(), nostr.Filter{Kinds: []int{nostr.KindTextNote}})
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

func TestDeletedEventsStayDeleted(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, _ := newKey(t)
		note := signedEvent(t, secret, nostr.KindTextNote, 1000, "note")
		save(t, store, note, signedEvent(t, secret, nostr.KindDeletion, 1001, "", nostr.Tag{"e", note.ID}))
		if isStored(t, store, note) {
			t.Error("the deletion didn't delete the note")
		}
		if err := publish(store, note); !errors.Is(err, errDeleted) {
			t.Errorf("sending the deleted note again answered %v", err)
		}
		if isStored(t, store, note) {
			t.Error("the deleted note came back")
		}
	})
}

func TestDeletedAddressesStayDeleted(t *testing.T) {
	for name, d := range map[string]string{
		"short": "a", "empty": "", "uuid": "0192f0c1-7a5e-7c4e-9a53-3c1f6f0f8f11", "long": strings.Repeat("x", 150), "colons": "a:b:c",
	} {
		t.Run(name, func(t *testing.T) {
			onEachEngine(t, func(t *testing.T, store *relayStore) {
				secret, pubkey := newKey(t)
				card := func(createdAt nostr.Timestamp) *nostr.Event {
					return signedEvent(t, secret, 30302, createdAt, "card", nostr.Tag{"d", d})
				}
				address := fmt.Sprintf("30302:%s:%s", pubkey, d)
				save(t, store, card(1000), signedEvent(t, secret, nostr.KindDeletion, 1005, "", nostr.Tag{"a", address}))
				if left := stored(t, store, nostr.Filter{Kinds: []int{30302}}); len(left) != 0 {
					t.Errorf("%d versions survived the deletion", len(left))
				}
				if err := publish(store, card(1004)); !errors.Is(err, errDeleted) {
					t.Errorf("sending a version older than the deletion answered %v", err)
				}
				newer := card(1006)
				save(t, store, newer)
				if !isStored(t, store, newer) {
					t.Error("a version newer than the deletion wasn't stored")
				}
			})
		})
	}
}

func TestOthersCannotDelete(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		authorSecret, author := newKey(t)
		strangerSecret, _ := newKey(t)
		note := signedEvent(t, authorSecret, nostr.KindTextNote, 1000, "note")
		profile := signedEvent(t, authorSecret, nostr.KindProfileMetadata, 1000, "{}")
		later := signedEvent(t, authorSecret, nostr.KindTextNote, 1000, "sent after the deletion")
		save(t, store, note, profile, signedEvent(t, strangerSecret, nostr.KindDeletion, 1001, "",
			nostr.Tag{"e", note.ID}, nostr.Tag{"e", later.ID}, nostr.Tag{"a", "0:" + author + ":"}), later)
		for _, event := range []*nostr.Event{note, profile, later} {
			if !isStored(t, store, event) {
				t.Errorf("a stranger's deletion removed or blocked %q", event.Content)
			}
		}
	})
}

func TestOneVersionIsKept(t *testing.T) {
	for name, tags := range map[string]nostr.Tags{
		"no d": {}, "empty d": {{"d", ""}}, "long d": {{"d", strings.Repeat("x", 150)}}, "d": {{"d", "a"}},
	} {
		t.Run(name, func(t *testing.T) {
			onEachEngine(t, func(t *testing.T, store *relayStore) {
				secret, _ := newKey(t)
				var newest *nostr.Event
				for i := range 4 {
					newest = signedEvent(t, secret, 30023, nostr.Timestamp(1000+i), "version", tags...)
					save(t, store, newest)
				}
				other := signedEvent(t, secret, 30023, 1000, "another address", nostr.Tag{"d", "other"})
				save(t, store, other, signedEvent(t, secret, 30023, 999, "too old", tags...))
				if ids := stored(t, store, nostr.Filter{Kinds: []int{30023}}); !slices.Equal(ids, []string{newest.ID, other.ID}) {
					t.Errorf("%d events are stored, want the newest version and the other address", len(ids))
				}
			})
		})
	}
}

// Badger refuses one of two transactions that touch the same address, or keeps
// both versions when the address is new.
func TestVersionsSentTogether(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, _ := newKey(t)
		for address := range 50 {
			d := nostr.Tag{"d", fmt.Sprint(address)}
			if address%2 == 0 {
				save(t, store, signedEvent(t, secret, 30302, 1000, "first", d))
			}
			var sent sync.WaitGroup
			for version := range 3 {
				event := signedEvent(t, secret, 30302, nostr.Timestamp(1001+version), "next", d)
				sent.Go(func() {
					if err := publish(store, event); err != nil {
						t.Error(err)
					}
				})
			}
			sent.Wait()
		}
		if ids := stored(t, store, nostr.Filter{Kinds: []int{30302}}); len(ids) != 50 {
			t.Errorf("%d events are stored for 50 addresses", len(ids))
		}
	})
}

// khatru handles the messages of a connection at the same time, so a deletion
// may be stored before the event it was sent after.
func TestDeletionSentRightAfterItsEvent(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, _ := newKey(t)
		for i := range 50 {
			note := signedEvent(t, secret, nostr.KindTextNote, 1000, fmt.Sprint(i))
			deletion := signedEvent(t, secret, nostr.KindDeletion, 1001, "", nostr.Tag{"e", note.ID})
			var sent sync.WaitGroup
			for _, event := range []*nostr.Event{note, deletion} {
				sent.Go(func() {
					if err := publish(store, event); err != nil && !errors.Is(err, errDeleted) {
						t.Error(err)
					}
				})
			}
			sent.Wait()
		}
		if ids := stored(t, store, nostr.Filter{Kinds: []int{nostr.KindTextNote}}); len(ids) != 0 {
			t.Errorf("%d of 50 deleted notes are still stored", len(ids))
		}
	})
}

// Clients that ask for more than the maximum used to get fewer than others.
func TestLargeLimits(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		const most = 40
		switch engine := store.DBBackend.(type) {
		case *badger.BadgerBackend:
			engine.MaxLimit = most
		case *lmdb.LMDBBackend:
			engine.MaxLimit = most
		}
		secret, _ := newKey(t)
		for i := range most + 10 {
			save(t, store, signedEvent(t, secret, nostr.KindTextNote, nostr.Timestamp(1000+i), "note"))
		}
		for _, limit := range []int{15, most, 5000} {
			events, err := store.QueryEvents(context.Background(), nostr.Filter{Limit: limit})
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for range events {
				count++
			}
			if want := min(limit, most); count != want {
				t.Errorf("a limit of %d returned %d events, want %d", limit, count, want)
			}
		}
	})
}

// Badger finds "card-10" when it's asked for "card-1".
func TestAddressesThatStartAlike(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, pubkey := newKey(t)
		card := func(createdAt nostr.Timestamp, d string) *nostr.Event {
			return signedEvent(t, secret, 30302, createdAt, d, nostr.Tag{"d", d})
		}
		deletion := func(createdAt nostr.Timestamp, d string) *nostr.Event {
			return signedEvent(t, secret, nostr.KindDeletion, createdAt, "", nostr.Tag{"a", "30302:" + pubkey + ":" + d})
		}
		contents := func() []string {
			var contents []string
			err := eachEvent(context.Background(), store, nostr.Filter{Kinds: []int{30302}}, func(event *nostr.Event) error {
				contents = append(contents, event.Content)
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			slices.Sort(contents)
			return contents
		}

		for i := range 12 {
			save(t, store, card(nostr.Timestamp(1000+i%5), fmt.Sprintf("card-%d", i+1)))
		}
		save(t, store, deletion(1010, "card-1"), deletion(1011, "card-10"), deletion(1012, "card-11"))
		save(t, store, card(1020, "card"), signedEvent(t, secret, 30302, 1021, "no d"))
		want := []string{"card", "card-12", "card-2", "card-3", "card-4", "card-5", "card-6", "card-7", "card-8", "card-9", "no d"}
		if got := contents(); !slices.Equal(got, want) {
			t.Errorf("stored %q, want %q", got, want)
		}
		if err := publish(store, card(1009, "card-1")); !errors.Is(err, errDeleted) {
			t.Errorf("a deleted card was accepted: %v", err)
		}
		save(t, store, card(1013, "card-1"))
	})
}

// LMDB used to keep each copy, and a deletion only removed one.
func TestEventsSentTwice(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, _ := newKey(t)
		note := signedEvent(t, secret, nostr.KindTextNote, 1000, "note")
		save(t, store, note)
		if err := publish(store, note); !errors.Is(err, eventstore.ErrDupEvent) {
			t.Errorf("sending it again answered %v", err)
		}
		if count, err := store.CountEvents(context.Background(), nostr.Filter{}); err != nil || count != 1 {
			t.Errorf("%d events are stored (%v)", count, err)
		}
		save(t, store, signedEvent(t, secret, nostr.KindDeletion, 1001, "", nostr.Tag{"e", note.ID}))
		if left := stored(t, store, nostr.Filter{Kinds: []int{nostr.KindTextNote}}); len(left) != 0 {
			t.Error("the deletion left a copy")
		}
	})
}

// Databases from before there was a relayStore can hold both.
func TestDeletionsSentAgain(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, _ := newKey(t)
		note := signedEvent(t, secret, nostr.KindTextNote, 1000, "note")
		deletion := signedEvent(t, secret, nostr.KindDeletion, 1001, "", nostr.Tag{"e", note.ID})
		for _, event := range []*nostr.Event{note, deletion} {
			if err := store.DBBackend.SaveEvent(context.Background(), event); err != nil {
				t.Fatal(err)
			}
		}
		if err := publish(store, deletion); !errors.Is(err, eventstore.ErrDupEvent) {
			t.Errorf("sending the deletion again answered %v", err)
		}
		if isStored(t, store, note) {
			t.Error("the note is still there")
		}
	})
}

func TestDeletionsRemoveEveryOldVersion(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, pubkey := newKey(t)
		for i := range 3 {
			profile := signedEvent(t, secret, nostr.KindProfileMetadata, nostr.Timestamp(1000+i), "{}")
			if err := store.DBBackend.SaveEvent(context.Background(), profile); err != nil {
				t.Fatal(err)
			}
		}
		save(t, store, signedEvent(t, secret, nostr.KindDeletion, 1001, "", nostr.Tag{"a", "0:" + pubkey + ":"}))
		if left := stored(t, store, nostr.Filter{Kinds: []int{nostr.KindProfileMetadata}}); len(left) != 1 {
			t.Errorf("%d versions are left, want only the one newer than the deletion", len(left))
		}
	})
}

func TestDeletionsKeepDeletions(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, _ := newKey(t)
		note := signedEvent(t, secret, nostr.KindTextNote, 1000, "note")
		deletion := signedEvent(t, secret, nostr.KindDeletion, 1001, "", nostr.Tag{"e", note.ID})
		save(t, store, note, deletion, signedEvent(t, secret, nostr.KindDeletion, 1002, "", nostr.Tag{"e", deletion.ID}))
		if !isStored(t, store, deletion) {
			t.Error("a deletion was deleted, so the note can come back")
		}
	})
}

func TestQueriesByTagAreExact(t *testing.T) {
	onEachEngine(t, func(t *testing.T, store *relayStore) {
		secret, _ := newKey(t)
		note := signedEvent(t, secret, nostr.KindTextNote, 1000, "", nostr.Tag{"t", "nostr"})
		save(t, store, note, signedEvent(t, secret, nostr.KindTextNote, 1001, "", nostr.Tag{"t", "nostr-dev"}))
		events, err := store.QueryEvents(context.Background(), nostr.Filter{Tags: nostr.TagMap{"t": []string{"nostr"}}})
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for event := range events {
			ids = append(ids, event.ID)
		}
		if !slices.Equal(ids, []string{note.ID}) {
			t.Errorf("got %d events for a tag only one has", len(ids))
		}
	})
}

// repeating answers every page with the same events, whatever is asked.
type repeating []*nostr.Event

func (r repeating) QueryEvents(context.Context, nostr.Filter) (chan *nostr.Event, error) {
	events := make(chan *nostr.Event, len(r))
	for _, event := range r {
		events <- event
	}
	close(events)
	return events, nil
}

func TestEachEventEndsWithoutAnOrder(t *testing.T) {
	db := repeating{{ID: "a", CreatedAt: 3}, {ID: "b", CreatedAt: 1}, {ID: "c", CreatedAt: 2}}
	if err := eachEvent(context.Background(), db, nostr.Filter{}, func(*nostr.Event) error { return nil }); err == nil {
		t.Error("events in no order were taken for complete")
	}
}
