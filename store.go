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
	if isKhatruTargetLookup(ctx) || isKhatruDeletionLookup(filter) {
		return noEvents(), nil
	}
	// Asked for more than their maximum, the engines return a quarter of it.
	if !eventstore.IsNegentropySession(ctx) {
		filter.Limit = min(filter.Limit, maxLimit(s.DBBackend))
	}
	events, err := s.DBBackend.QueryEvents(ctx, filter)
	if err != nil || len(filter.Tags) == 0 {
		return events, err
	}
	// Badger also finds the tags that only start with the value.
	matching := make(chan *nostr.Event)
	go func() {
		defer close(matching)
		for event := range events { // The query only ends once all its events are read.
			if !filter.Matches(event) {
				continue
			}
			select {
			case matching <- event:
			case <-ctx.Done():
			}
		}
	}()
	return matching, nil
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

// isKhatruTargetLookup recognizes how khatru looks up what a deletion points at. It
// does so before any policy runs, deletes it and tells anyone whether it was there,
// even if the deletion itself is refused later and not kept. AuthorsMayDelete and
// SaveEvent do this instead.
func isKhatruTargetLookup(ctx context.Context) bool {
	// Its other internal calls are about events that expire, without a connection.
	return khatru.IsInternalCall(ctx) && khatru.GetConnection(ctx) != nil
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
	// LMDB doesn't check, and would keep a second copy that can't be deleted.
	stored, err := s.byID(ctx, event.ID)
	if err != nil {
		return err
	}
	if stored == nil {
		if err := s.DBBackend.SaveEvent(ctx, event); err != nil {
			return err
		}
		s.noteSaved(event)
	}
	if event.Kind == nostr.KindDeletion {
		// Also when it's sent again: it may not have been carried out before.
		if err := s.deleteTargets(ctx, event); err != nil {
			return err
		}
	}
	if stored != nil {
		return eventstore.ErrDupEvent
	}
	return nil
}

// ReplaceEvent looks for the other versions itself: for a "d" tag, Badger's own
// ReplaceEvent also deletes the events whose tag only starts with the same text,
// and both engines keep every version when the tag is empty or long.
func (s *relayStore) ReplaceEvent(ctx context.Context, event *nostr.Event) error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if err := s.checkNotDeleted(ctx, event); err != nil {
		return err
	}
	versions, err := s.versions(ctx, addressOf(event), nil)
	if err != nil {
		return err
	}
	for _, version := range versions {
		if !isOlder(version, event) {
			return nil
		}
	}
	// In this order, a crash in between leaves a version too many instead of none.
	if err := s.DBBackend.SaveEvent(ctx, event); err != nil {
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
		var event *nostr.Event
		if event, err = s.byID(ctx, id); err == nil && event != nil {
			err = visit(event)
		}
	}
	return err
}

// checkNotDeleted returns errDeleted when the event's author has asked to delete it (NIP-09).
func (s *relayStore) checkNotDeleted(ctx context.Context, event *nostr.Event) error {
	if event.Kind == nostr.KindDeletion {
		return nil
	}
	deletions := nostr.Filter{Authors: []string{event.PubKey}, Kinds: []int{nostr.KindDeletion}}
	found, err := s.tagged(ctx, deletions, "e", event.ID)
	if err == nil && len(found) == 0 && !nostr.IsRegularKind(event.Kind) {
		// By address, a deletion only covers the versions up to its own date.
		deletions.Since = &event.CreatedAt
		found, err = s.tagged(ctx, deletions, "a", addressOf(event).String())
	}
	if err == nil && len(found) > 0 {
		return errDeleted
	}
	return err
}

// byID returns a stored event, or nil.
func (s *relayStore) byID(ctx context.Context, id string) (*nostr.Event, error) {
	events, err := s.DBBackend.QueryEvents(ctx, nostr.Filter{IDs: []string{id}})
	if err != nil {
		return nil, err
	}
	var found *nostr.Event
	for event := range events {
		if event.ID == id { // The index only holds the start of an ID.
			found = event
		}
	}
	return found, nil
}

// tagged returns the stored events that match the filter, which names an author and
// a kind, and have a tag with exactly the value.
func (s *relayStore) tagged(ctx context.Context, filter nostr.Filter, tag, value string) ([]*nostr.Event, error) {
	var found []*nostr.Event
	keep := func(event *nostr.Event) error {
		if filter.Matches(event) && event.Tags.FindWithValue(tag, value) != nil {
			found = append(found, event)
		}
		return nil
	}

	// The engines don't index empty and long values.
	if len(value) > 0 && len(value) <= 100 {
		// Badger also returns tags that only start with the value, in any order and
		// whatever their date. So this counts on it only when it returns everything
		// there is, and asks for nothing but the tag.
		byTag := nostr.Filter{Authors: filter.Authors, Tags: nostr.TagMap{tag: []string{value}}, Limit: pageSize}
		events, err := s.DBBackend.QueryEvents(eventstore.SetNegentropy(ctx), byTag)
		if err != nil {
			return nil, err
		}
		received := 0
		for event := range events {
			received++
			_ = keep(event)
		}
		if received < pageSize {
			return found, nil
		}
		found = nil
	}
	err := eachEvent(ctx, s.DBBackend, filter, keep)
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
			target, err := s.byID(ctx, tag[1])
			if err != nil {
				return nil, err
			}
			if target != nil {
				targets = append(targets, target)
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
	filter := nostr.Filter{Authors: []string{address.pubkey}, Kinds: []int{address.kind}, Until: until}
	if address.d != "" {
		candidates, err := s.tagged(ctx, filter, "d", address.d)
		return slices.DeleteFunc(candidates, func(event *nostr.Event) bool {
			return addressOf(event) != address // Only the first of several "d" tags counts.
		}), err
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

const pageSize = 1000

// eachEvent visits every stored event the filter matches exactly once, newest
// first and ordered by ID within the same second, however many there are.
//
// It reads page by page, each one starting at the second the previous one ended
// in. A page full of events from that one second can't move on, so it's read
// again, longer. The engines ignore dates or order for filters with IDs, and for
// some with tags: those end with an error instead of going on forever.
func eachEvent(ctx context.Context, db eventQuerier, filter nostr.Filter, visit func(*nostr.Event) error) error {
	// Lifts the engines' maximum page length.
	ctx = eventstore.SetNegentropy(ctx)
	if len(filter.Kinds) > 0 {
		// With an author and only replaceable kinds, the engines stop at the newest
		// event. This other kind is never stored.
		filter.Kinds = append(slices.Clone(filter.Kinds), nostr.KindClientAuthentication)
	}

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
		if err := ctx.Err(); err != nil {
			return err
		}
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
			if filter.Until != nil && event.CreatedAt > *filter.Until {
				err = fmt.Errorf("the database doesn't answer %s from new to old", filter)
				continue
			}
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
