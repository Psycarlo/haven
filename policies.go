package main

import (
	"context"
	"log/slog"

	"github.com/barrydeen/haven/pkg/wot"
	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
)

func MustBeWhitelistedToQuery(ctx context.Context, _ nostr.Filter) (bool, string) {
	authenticatedUser := khatru.GetAuthed(ctx)
	if !config.WhitelistedPubKeys.Has(authenticatedUser) {
		slog.Debug("🚫 query rejected: user is not whitelisted", "user", authenticatedUser)
		return true, "restricted: you must be whitelisted to query this relay"
	}
	return false, ""
}

func MustBeInWotToQuery(ctx context.Context, _ nostr.Filter) (bool, string) {
	authenticatedUser := khatru.GetAuthed(ctx)
	if !wot.GetInstance().Has(ctx, authenticatedUser) {
		slog.Debug("🚫 query rejected: user is not in the web of trust", "user", authenticatedUser)
		return true, "restricted: you must be in the web of trust to query this relay"
	}
	return false, ""
}

// DTagMustHaveValue refuses events with a "d" tag of one item: khatru reads the
// second one before storing the event, and the whole relay crashes without it.
func DTagMustHaveValue(_ context.Context, event *nostr.Event) (bool, string) {
	for _, tag := range event.Tags {
		if len(tag) == 1 && tag[0] == "d" {
			return true, "invalid: the \"d\" tag needs a value"
		}
	}
	return false, ""
}

type eventPolicy = func(ctx context.Context, event *nostr.Event) (reject bool, msg string)

// AuthorsMayDelete makes an exception to a relay's policies: people may delete what
// they wrote (NIP-09), also when they may not write there, or not anymore. Others
// only learn that an event is stored when the policies let them write.
func AuthorsMayDelete(store *relayStore, policies ...eventPolicy) eventPolicy {
	return func(ctx context.Context, event *nostr.Event) (bool, string) {
		var own, others bool
		if event.Kind == nostr.KindDeletion {
			targets, err := store.targets(ctx, event)
			if err != nil {
				return true, "error: " + err.Error()
			}
			for _, target := range targets {
				// Deleting a deletion has no effect, so it's no reason for an exception.
				own = own || (target.PubKey == event.PubKey && target.Kind != nostr.KindDeletion)
				others = others || target.PubKey != event.PubKey
			}
			if own && !others {
				return false, ""
			}
		}
		for _, policy := range policies {
			if reject, msg := policy(ctx, event); reject {
				return true, msg
			}
		}
		if others {
			return true, "blocked: you are not the author of this event"
		}
		return false, ""
	}
}

func MustBeWhitelistedToPost(ctx context.Context, event *nostr.Event) (bool, string) {
	// Event from a whitelisted pubkey can always be posted, even if the user is not authenticated
	if config.WhitelistedPubKeys.Has(event.PubKey) {
		return false, ""
	}
	authenticatedUser := khatru.GetAuthed(ctx)
	if authenticatedUser == "" {
		return true, "auth-required: you must be authenticated to post to this relay"
	}
	if !config.WhitelistedPubKeys.Has(authenticatedUser) {
		slog.Debug("🚫 event rejected: user is not whitelisted", "event", event.ID, "pubkey", authenticatedUser)
		return true, "restricted: you must be whitelisted to post to this relay"
	}
	return false, ""
}

func MustBeInWotToPost(ctx context.Context, event *nostr.Event) (bool, string) {
	// Event from a pubkey in the WoT can always be posted, even if the user is not authenticated
	if wot.GetInstance().Has(ctx, event.PubKey) {
		return false, ""
	}
	authenticatedUser := khatru.GetAuthed(ctx)
	if authenticatedUser == "" {
		return true, "auth-required: you must be authenticated to post to this relay"
	}
	if !wot.GetInstance().Has(ctx, authenticatedUser) {
		slog.Debug("🚫 event rejected: user is not in web of trust", "event", event.ID, "pubkey", authenticatedUser)
		return true, "you must be in the web of trust to post to this relay"
	}
	return false, ""
}

func MustNotBeBlacklistedToPost(ctx context.Context, event *nostr.Event) (bool, string) {
	// Events from a blacklisted pubkey ARE always rejected
	if config.BlacklistedPubKeys.Has(event.PubKey) {
		slog.Debug("🚫 event rejected: event author is blacklisted", "event", event.ID, "pubkey", event.PubKey)
		return true, "you are blacklisted from this relay"
	}
	// Still need auth due to GiftWrap and other events with random pubkeys
	authenticatedUser := khatru.GetAuthed(ctx)
	if authenticatedUser == "" {
		return true, "auth-required: you must be authenticated to post to this relay"
	}
	if config.BlacklistedPubKeys.Has(authenticatedUser) {
		slog.Debug("🚫 event rejected: authenticated user is blacklisted", "event", event.ID, "pubkey", authenticatedUser)
		return true, "you are blacklisted from this relay"
	}
	return false, ""
}

var allowedChatKinds = map[int]struct{}{
	// Regular kinds
	nostr.KindSimpleGroupChatMessage:   {},
	nostr.KindSimpleGroupThreadedReply: {},
	nostr.KindSimpleGroupThread:        {},
	nostr.KindSimpleGroupReply:         {},
	nostr.KindChannelMessage:           {},
	nostr.KindChannelHideMessage:       {},

	nostr.KindGiftWrap: {},

	nostr.KindSimpleGroupPutUser:      {},
	nostr.KindSimpleGroupRemoveUser:   {},
	nostr.KindSimpleGroupEditMetadata: {},
	nostr.KindSimpleGroupDeleteEvent:  {},
	nostr.KindSimpleGroupCreateGroup:  {},
	nostr.KindSimpleGroupDeleteGroup:  {},
	nostr.KindSimpleGroupCreateInvite: {},
	nostr.KindSimpleGroupJoinRequest:  {},
	nostr.KindSimpleGroupLeaveRequest: {},

	// Addressable kinds
	nostr.KindSimpleGroupMetadata: {},
	nostr.KindSimpleGroupAdmins:   {},
	nostr.KindSimpleGroupMembers:  {},
	nostr.KindSimpleGroupRoles:    {},
}

func EventMustBeChatRelated(_ context.Context, event *nostr.Event) (bool, string) {
	if _, ok := allowedChatKinds[event.Kind]; ok {
		return false, ""
	}

	return true, "only chat related events are allowed"
}

func OnlyGiftWrappedDMs(_ context.Context, event *nostr.Event) (bool, string) {
	if event.Kind == nostr.KindEncryptedDirectMessage {
		return true, "only gift wrapped DMs are supported"
	}
	return false, ""
}

func MustTagWhitelistedPubKey(_ context.Context, event *nostr.Event) (bool, string) {
	// User must tag at least one whitelisted pubkey in this relay
	tags := event.Tags.FindAll("p")
	for tag := range tags {
		if len(tag) < 2 {
			continue
		}
		if config.WhitelistedPubKeys.Has(tag[1]) {
			return false, ""
		}
	}

	slog.Debug("🚫 event rejected: event does not tag any whitelisted pubkey", "eventID", event.ID)

	return true, "you can only post notes if you've tagged a whitelisted pubkey in this relay"
}
