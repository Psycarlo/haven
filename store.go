package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/fiatjaf/eventstore"
	"github.com/fiatjaf/eventstore/badger"
	"github.com/fiatjaf/eventstore/lmdb"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
	"github.com/nbd-wtf/go-nostr/nip45/hyperloglog"
)

var errDeleted = errors.New("blocked: this event has been deleted")

// relayStore is a database as the relays use it. On top of the engine, it makes
// one write at a time, never stores an event its author deleted, and keeps one
// version of each replaceable event.
type relayStore struct {
	DBBackend
	writing sync.Mutex
	// The IDs saved since a backup began to read the database, nil outside of one.
	savedMeanwhile map[string]struct{}
}

func newRelayStore(path string) *relayStore {
	return &relayStore{DBBackend: newDBBackend(path)}
}

// attach makes a relay read from and write to the store.
func (s *relayStore) attach(rl *khatru.Relay) {
	rl.StoreEvent = append(rl.StoreEvent, s.SaveEvent)
	rl.ReplaceEvent = append(rl.ReplaceEvent, s.ReplaceEvent)
	rl.DeleteEvent = append(rl.DeleteEvent, s.DeleteEvent)
	rl.QueryEvents = append(rl.QueryEvents, s.QueryEvents)
	rl.CountEvents = append(rl.CountEvents, s.CountEvents)
	// khatru sends counts of reactions, followers and comments here, and answers
	// 0 without it. The estimate that goes with them is optional.
	rl.CountEventsHLL = append(rl.CountEventsHLL,
		func(ctx context.Context, filter nostr.Filter, _ int) (int64, *hyperloglog.HyperLogLog, error) {
			count, err := s.CountEvents(ctx, filter)
			return count, nil, err
		})
}

func (s *relayStore) QueryEvents(ctx context.Context, filter nostr.Filter) (chan *nostr.Event, error) {
	if isKhatruDeletionLookup(filter) {
		return noEvents(), nil
	}
	// Asked for more than their maximum, the engines return a quarter of it.
	if !eventstore.IsNegentropySession(ctx) {
		filter.Limit = min(filter.Limit, maxLimit(s.DBBackend))
	}
	return s.DBBackend.QueryEvents(ctx, filter)
}

// maxLimit is the most events an engine returns for a filter.
func maxLimit(db DBBackend) int {
	switch engine := db.(type) {
	case *badger.BadgerBackend:
		return engine.MaxLimit
	case *lmdb.LMDBBackend:
		return engine.MaxLimit
	default:
		return math.MaxInt
	}
}

// isKhatruDeletionLookup recognizes how khatru checks, before storing an event,
// whether it was deleted. It asks for a tag called "#e" or "#a" instead of "e"
// or "a", so it never finds anything, but reads every stored deletion each time.
// SaveEvent and ReplaceEvent do that check instead.
func isKhatruDeletionLookup(filter nostr.Filter) bool {
	if len(filter.Kinds) != 1 || filter.Kinds[0] != nostr.KindDeletion || len(filter.Tags) != 1 {
		return false
	}
	return filter.Tags["#e"] != nil || filter.Tags["#a"] != nil
}

func (s *relayStore) SaveEvent(ctx context.Context, event *nostr.Event) error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if err := s.checkNotDeleted(ctx, event); err != nil {
		return err
	}
	if err := s.DBBackend.SaveEvent(ctx, event); err != nil {
		return err
	}
	s.noteSaved(event)
	if event.Kind == nostr.KindDeletion {
		return s.deleteTargets(ctx, event)
	}
	return nil
}

func (s *relayStore) ReplaceEvent(ctx context.Context, event *nostr.Event) error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if err := s.checkNotDeleted(ctx, event); err != nil {
		return err
	}
	if !nostr.IsAddressableKind(event.Kind) || isIndexed(event.Tags.GetD()) {
		if err := s.DBBackend.ReplaceEvent(ctx, event); err != nil {
			return err
		}
		s.noteSaved(event)
		return nil
	}

	// The engine can't find the other versions of this address, so it would keep them all.
	versions, err := s.versions(ctx, addressOf(event), nil)
	if err != nil {
		return err
	}
	for _, version := range versions {
		if !isOlder(version, event) {
			return nil
		}
	}
	if err := s.DBBackend.ReplaceEvent(ctx, event); err != nil {
		return err
	}
	s.noteSaved(event)
	for _, version := range versions {
		if err := s.DBBackend.DeleteEvent(ctx, version); err != nil {
			return err
		}
	}
	return nil
}

func (s *relayStore) DeleteEvent(ctx context.Context, event *nostr.Event) error {
	s.writing.Lock()
	defer s.writing.Unlock()
	return s.DBBackend.DeleteEvent(ctx, event)
}

// noteSaved keeps track of an event for a running backup.
func (s *relayStore) noteSaved(event *nostr.Event) {
	if s.savedMeanwhile != nil {
		s.savedMeanwhile[event.ID] = struct{}{}
	}
}

// eachEventWhileLive visits every event once while the relay keeps saving others.
// Events saved meanwhile come last: one may replace a version that hasn't been
// visited yet, and is itself newer than what is left to visit.
func (s *relayStore) eachEventWhileLive(ctx context.Context, visit func(*nostr.Event) error) error {
	s.writing.Lock()
	s.savedMeanwhile = map[string]struct{}{}
	s.writing.Unlock()

	err := eachEvent(ctx, s.DBBackend, nostr.Filter{}, func(event *nostr.Event) error {
		s.writing.Lock()
		delete(s.savedMeanwhile, event.ID)
		s.writing.Unlock()
		return visit(event)
	})

	s.writing.Lock()
	defer s.writing.Unlock()
	left := slices.Sorted(maps.Keys(s.savedMeanwhile))
	s.savedMeanwhile = nil
	for _, id := range left {
		if err != nil {
			return err
		}
		err = eachEvent(ctx, s.DBBackend, nostr.Filter{IDs: []string{id}}, visit)
	}
	return err
}

// checkNotDeleted returns errDeleted when the event's author has asked to delete it (NIP-09).
func (s *relayStore) checkNotDeleted(ctx context.Context, event *nostr.Event) error {
	if event.Kind == nostr.KindDeletion {
		return nil
	}
	deleted, err := s.hasDeletion(ctx, nostr.Filter{Authors: []string{event.PubKey}}, "e", event.ID)
	if err == nil && !deleted && !nostr.IsRegularKind(event.Kind) {
		// By address, a deletion only covers the versions up to its own date.
		filter := nostr.Filter{Authors: []string{event.PubKey}, Since: &event.CreatedAt}
		deleted, err = s.hasDeletion(ctx, filter, "a", addressOf(event).String())
	}
	if err == nil && deleted {
		return errDeleted
	}
	return err
}

// hasDeletion tells whether any deletion among the filter's events has the tag.
func (s *relayStore) hasDeletion(ctx context.Context, filter nostr.Filter, tag, value string) (bool, error) {
	filter.Kinds = []int{nostr.KindDeletion}
	if isIndexed(value) {
		filter.Tags = nostr.TagMap{tag: []string{value}}
	}
	found := false
	err := eachEvent(ctx, s.DBBackend, filter, func(deletion *nostr.Event) error {
		// The index only holds the start of an ID.
		found = found || deletion.Tags.FindWithValue(tag, value) != nil
		return nil
	})
	return found, err
}

// targets are the stored events a deletion points at, whoever wrote them.
func (s *relayStore) targets(ctx context.Context, deletion *nostr.Event) ([]*nostr.Event, error) {
	var targets []*nostr.Event
	for _, tag := range deletion.Tags {
		if len(tag) < 2 {
			continue
		}
		switch tag[0] {
		case "e":
			if !nostr.IsValid32ByteHex(tag[1]) {
				continue
			}
			err := eachEvent(ctx, s.DBBackend, nostr.Filter{IDs: []string{tag[1]}}, func(event *nostr.Event) error {
				if event.ID == tag[1] {
					targets = append(targets, event)
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
		case "a":
			address, ok := parseAddress(tag[1])
			if !ok {
				continue
			}
			versions, err := s.versions(ctx, address, &deletion.CreatedAt)
			if err != nil {
				return nil, err
			}
			targets = append(targets, versions...)
		}
	}
	return targets, nil
}

// deleteTargets carries out a stored deletion. Clients may send an event and its
// deletion together, and khatru handles both at once: whichever is stored last
// finds the other one.
func (s *relayStore) deleteTargets(ctx context.Context, deletion *nostr.Event) error {
	targets, err := s.targets(ctx, deletion)
	if err != nil {
		return err
	}
	for _, target := range targets {
		if target.PubKey != deletion.PubKey || target.Kind == nostr.KindDeletion {
			continue
		}
		if err := s.DBBackend.DeleteEvent(ctx, target); err != nil {
			return err
		}
	}
	return nil
}

// eventAddress is what an "a" tag names: every version of a replaceable event.
type eventAddress struct {
	kind   int
	pubkey string
	d      string
}

func (a eventAddress) String() string {
	return fmt.Sprintf("%d:%s:%s", a.kind, a.pubkey, a.d)
}

func addressOf(event *nostr.Event) eventAddress {
	address := eventAddress{kind: event.Kind, pubkey: event.PubKey}
	if nostr.IsAddressableKind(event.Kind) {
		address.d = event.Tags.GetD()
	}
	return address
}

func parseAddress(value string) (eventAddress, bool) {
	parts := strings.SplitN(value, ":", 3)
	if len(parts) != 3 || !nostr.IsValid32ByteHex(parts[1]) {
		return eventAddress{}, false
	}
	kind, err := strconv.Atoi(parts[0])
	if err != nil || (!nostr.IsReplaceableKind(kind) && !nostr.IsAddressableKind(kind)) {
		return eventAddress{}, false
	}
	return eventAddress{kind: kind, pubkey: parts[1], d: parts[2]}, true
}

// versions are the stored events with the address, up to a date when one is given.
func (s *relayStore) versions(ctx context.Context, address eventAddress, until *nostr.Timestamp) ([]*nostr.Event, error) {
	filter := nostr.Filter{Authors: []string{address.pubkey}, Until: until}
	if nostr.IsAddressableKind(address.kind) && isIndexed(address.d) {
		// With the kind as well, the engines would return only one version.
		filter.Tags = nostr.TagMap{"d": []string{address.d}}
	} else {
		filter.Kinds = []int{address.kind}
	}
	var versions []*nostr.Event
	err := eachEvent(ctx, s.DBBackend, filter, func(event *nostr.Event) error {
		if addressOf(event) == address {
			versions = append(versions, event)
		}
		return nil
	})
	return versions, err
}

// isIndexed tells whether the engines can look a tag up by this value. They
// don't index empty and long ones, and never find them.
func isIndexed(tagValue string) bool {
	return len(tagValue) > 0 && len(tagValue) <= 100
}

// isOlder is how the engines decide which version of an event to keep.
func isOlder(previous, next *nostr.Event) bool {
	return previous.CreatedAt < next.CreatedAt ||
		(previous.CreatedAt == next.CreatedAt && previous.ID > next.ID)
}

func noEvents() chan *nostr.Event {
	events := make(chan *nostr.Event)
	close(events)
	return events
}

// eachEvent visits every stored event the filter matches exactly once, newest
// first and ordered by ID within the same second, however many there are.
//
// It reads page by page, each one starting at the second the previous one ended
// in. A page full of events from that one second can't move on, so it's read
// again, longer.
func eachEvent(ctx context.Context, db eventQuerier, filter nostr.Filter, visit func(*nostr.Event) error) error {
	const pageSize = 1000
	// Lifts the engines' maximum page length.
	ctx = eventstore.SetNegentropy(ctx)

	// The events of the second being read. The engines don't order them, and the
	// next page repeats them.
	var second []*nostr.Event
	flush := func() error {
		for _, event := range second {
			if err := visit(event); err != nil {
				return err
			}
		}
		second = second[:0]
		return nil
	}

	filter.Limit = pageSize
	for {
		events, err := db.QueryEvents(ctx, filter)
		if err != nil {
			return err
		}
		received, added := 0, 0
		for event := range events {
			if err != nil {
				continue // The query only ends once all its events are read.
			}
			received++
			if len(second) > 0 && event.CreatedAt != second[0].CreatedAt {
				if err = flush(); err != nil {
					continue
				}
			}
			position, repeated := slices.BinarySearchFunc(second, event, func(a, b *nostr.Event) int {
				return cmp.Compare(a.ID, b.ID)
			})
			if !repeated {
				second = slices.Insert(second, position, event)
				added++
			}
			until := event.CreatedAt
			filter.Until = &until
		}
		switch {
		case err != nil:
			return err
		case added > 0:
			filter.Limit = pageSize
		case received < filter.Limit:
			return flush()
		default:
			filter.Limit *= 4
		}
	}
}
