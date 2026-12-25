package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fiatjaf/eventstore"
	"github.com/nbd-wtf/go-nostr"

	"github.com/barrydeen/haven/pkg/wot"
)

const layout = "2006-01-02"

// ensureImportRelays connects to the import relays, and tells whether any could be reached.
func ensureImportRelays() bool {
	var failed atomic.Int64
	var connecting sync.WaitGroup
	log.Println("🧪 Testing import relays")
	for _, relay := range config.ImportSeedRelays {
		connecting.Go(func() {
			if _, err := pool.EnsureRelay(relay); err != nil {
				failed.Add(1)
				slog.Error("🚫 Error connecting to relay", "relay", relay, "error", err)
			} else {
				slog.Debug("✅ Connected to relay", "relay", relay)
			}
		})
	}
	connecting.Wait()
	switch int(failed.Load()) {
	case 0:
		slog.Info("✅ All relays connected successfully")
	case len(config.ImportSeedRelays):
		slog.Error("🚫 Unable to connect to any import relays, check your connectivity and relays_import.json file")
		return false
	default:
		slog.Warn("⚠️ Some relays failed to connect, proceeding, but this may cause issues")
		slog.Info("ℹ️ If you always see this message during startup, consider removing the relays that are not working from your relays_import.json file")
	}
	return true
}

func runImport(ctx context.Context) {
	importCmd := flag.NewFlagSet("import", flag.ExitOnError)
	importCmd.Usage = func() {
		_, _ = fmt.Fprintf(os.Stderr, "Usage of import:\n")
		importCmd.PrintDefaults()
	}
	err := importCmd.Parse(os.Args[2:])
	if err != nil {
		log.Fatal("🚫 failed to parse import command:", err)
		return
	}

	initDBs()
	wotModel := wot.NewSimpleInMemory(
		pool,
		config.WhitelistedPubKeys.Set,
		config.ImportSeedRelays,
		config.WotDepth,
		config.WotMinimumFollowers,
		config.WotFetchTimeoutSeconds,
	)
	wot.Initialize(ctx, wotModel)

	log.Println("📦 importing notes")
	importOwnerNotes(ctx)
	importTaggedNotes(ctx)
}

func importOwnerNotes(ctx context.Context) {
	ownerImportedNotes := 0
	nFailedImportNotes := 0
	wdb := eventstore.RelayWrapper{Store: outboxDB}

	startTime, err := time.Parse(layout, config.ImportStartDate)
	if err != nil {
		fmt.Println("Error parsing start date:", err)
		return
	}
	endTime := startTime.Add(240 * time.Hour)

	for {
		startTimestamp := nostr.Timestamp(startTime.Unix())
		endTimestamp := nostr.Timestamp(endTime.Unix())

		filter := nostr.Filter{
			Authors: config.WhitelistedPubKeys.List(),
			Since:   &startTimestamp,
			Until:   &endTimestamp,
		}

		done := make(chan int, 1)
		timeout := time.Duration(config.ImportOwnerNotesFetchTimeoutSeconds) * time.Second
		ctx, cancel := context.WithTimeout(ctx, timeout)

		go func() {
			defer cancel()
			batchImportedNotes := 0

			events := pool.FetchMany(ctx, config.ImportSeedRelays, filter)
			for ev := range events {
				if ctx.Err() != nil {
					break // Stop the loop on timeout
				}
				if config.BlacklistedPubKeys.Has(ev.PubKey) {
					slog.Debug("🚫 skipping event from blacklisted pubkey", "pubkey", ev.PubKey, "id", ev.ID)
					continue
				}
				if err := wdb.Publish(ctx, *ev.Event); errors.Is(err, errDeleted) {
					slog.Debug("🚫 skipping deleted event", "id", ev.ID)
					continue
				} else if err != nil {
					log.Println("🚫  error importing note", ev.ID, ":", err)
					nFailedImportNotes++
				}
				batchImportedNotes++
			}
			done <- batchImportedNotes
			close(done)
		}()

		select {
		case batchImportedNotes := <-done:
			ownerImportedNotes += batchImportedNotes
			if batchImportedNotes == 0 {
				log.Printf("ℹ️ No notes found for %s to %s", startTime.Format(layout), endTime.Format(layout))
			} else {
				log.Printf("📦 Imported %d notes from %s to %s", batchImportedNotes, startTime.Format(layout), endTime.Format(layout))
			}
		case <-ctx.Done():
			log.Printf("🚫 Timeout after %v while importing notes from %s to %s", timeout, startTime.Format(layout), endTime.Format(layout))
		}

		startTime = startTime.Add(240 * time.Hour)
		endTime = endTime.Add(240 * time.Hour)

		if startTime.After(time.Now()) {
			log.Println("✅ owner note import complete! Imported", ownerImportedNotes, "notes")
			break
		}
		if nFailedImportNotes > 0 {
			log.Printf("⚠️ Failed to import %d notes", nFailedImportNotes)
		}

		time.Sleep(1 * time.Second) // Avoid bombarding relays with too many requests
	}
}

func importTaggedNotes(ctx context.Context) {
	taggedImportedNotes := 0
	done := make(chan struct{}, 1)
	timeout := time.Duration(config.ImportTaggedNotesFetchTimeoutSeconds) * time.Second
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	wdbInbox := eventstore.RelayWrapper{Store: inboxDB}
	wdbChat := eventstore.RelayWrapper{Store: chatDB}
	filter := nostr.Filter{
		Tags: nostr.TagMap{
			"p": config.WhitelistedPubKeys.List(),
		},
	}

	log.Println("📦 importing inbox notes, please wait up to", timeout)

	go func() {
		events := pool.FetchMany(ctx, config.ImportSeedRelays, filter)
		for ev := range events {
			if ctx.Err() != nil {
				break // Stop the loop on timeout
			}

			if config.BlacklistedPubKeys.Has(ev.PubKey) {
				slog.Debug("🚫 skipping tagged event from blacklisted pubkey", "pubkey", ev.PubKey, "id", ev.ID)
				continue
			}

			if !wot.GetInstance().Has(ctx, ev.PubKey) && ev.Kind != nostr.KindGiftWrap {
				continue
			}
			for tag := range ev.Tags.FindAll("p") {
				if len(tag) < 2 {
					continue
				}
				if config.WhitelistedPubKeys.Has(tag[1]) {
					dbToWrite := wdbInbox
					if ev.Kind == nostr.KindGiftWrap {
						dbToWrite = wdbChat
					}
					if err := dbToWrite.Publish(ctx, *ev.Event); errors.Is(err, errDeleted) {
						slog.Debug("🚫 skipping deleted event", "id", ev.ID)
						break
					} else if err != nil {
						log.Println("🚫 error importing tagged note", ev.ID, ":", err)
					}
					taggedImportedNotes++
				}
			}
		}
		close(done)
	}()

	select {
	case <-done:
		log.Println("📦 imported", taggedImportedNotes, "tagged notes")
	case <-ctx.Done():
		log.Println("🚫 Timeout after", timeout, "while importing tagged notes")
	}

	log.Println("✅ tagged import complete")
}
