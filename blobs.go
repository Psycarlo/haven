package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/nbd-wtf/go-nostr"
)

// blobPaths are where the file of a blob can be, the first one being where new
// ones go. BLOSSOM_PATH without a slash at the end used to be a prefix instead of
// a folder: files went next to it, which is outside of the volume in Docker.
func blobPaths(sha256 string) ([]string, error) {
	if !nostr.IsValid32ByteHex(sha256) {
		return nil, fmt.Errorf("invalid blob hash %q: %w", sha256, os.ErrNotExist)
	}
	return []string{filepath.Join(config.BlossomPath, sha256), config.BlossomPath + sha256}, nil
}

func storeBlob(_ context.Context, sha256 string, ext string, body []byte) error {
	slog.Debug("storing blob", "sha256", sha256, "ext", ext)
	paths, err := blobPaths(sha256)
	if err != nil {
		return err
	}
	// The file only gets its name once it's complete.
	unfinished := paths[0] + "." + rand.Text() + ".tmp"
	file, err := fs.Create(unfinished)
	if err != nil {
		return err
	}
	_, err = file.Write(body)
	if err = errors.Join(err, file.Close()); err == nil {
		err = fs.Rename(unfinished, paths[0])
	}
	if err != nil {
		return errors.Join(err, fs.Remove(unfinished))
	}
	return nil
}

func loadBlob(ctx context.Context, sha256 string, ext string) (io.ReadSeeker, error) {
	slog.Debug("loading blob", "sha256", sha256, "ext", ext)
	paths, err := blobPaths(sha256)
	if err != nil {
		return nil, err
	}
	for _, path := range paths {
		file, openErr := fs.Open(path)
		if openErr == nil {
			// khatru doesn't close it. The context ends with the request.
			context.AfterFunc(ctx, func() { _ = file.Close() })
			return file, nil
		}
		err = errors.Join(err, openErr)
	}
	return nil, err
}

func deleteBlob(_ context.Context, sha256 string, ext string) error {
	slog.Debug("deleting blob", "sha256", sha256, "ext", ext)
	paths, err := blobPaths(sha256)
	if err != nil {
		return err
	}
	deleted := false
	for _, path := range paths {
		switch removeErr := fs.Remove(path); {
		case removeErr == nil:
			deleted = true
		case errors.Is(removeErr, os.ErrNotExist):
			err = removeErr
		default:
			return removeErr
		}
	}
	if deleted {
		return nil
	}
	return err
}

// blobIndex is a database as Blossom uses it. Its lists are complete: the engines
// end a query without a limit after a few hundred events.
type blobIndex struct {
	*relayStore
}

func (s blobIndex) QueryEvents(ctx context.Context, filter nostr.Filter) (chan *nostr.Event, error) {
	if filter.Limit > 0 {
		return s.relayStore.QueryEvents(ctx, filter)
	}
	events := make(chan *nostr.Event)
	go func() {
		defer close(events)
		err := eachEvent(ctx, s.relayStore, filter, func(event *nostr.Event) error {
			select {
			case events <- event:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err != nil && ctx.Err() == nil {
			slog.Error("🚫 error listing blobs", "error", err)
		}
	}()
	return events, nil
}

const notWhitelistedToUpload = "only media signed by whitelisted pubkeys are allowed"

// guardBlossom stands before khatru's Blossom server, which makes room for the
// size an upload announces, or downloads the address to mirror, before it asks
// whether the user may upload. It also panics when a deletion has no token.
func guardBlossom(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, hasToken := strings.CutPrefix(r.Header.Get("Authorization"), "Nostr ")
		decoded, readable := decodeBase64(token)
		if hasToken && readable {
			r.Header.Set("Authorization", "Nostr "+base64.StdEncoding.EncodeToString(decoded))
		}

		switch {
		case r.Method == http.MethodPut && (r.URL.Path == "/upload" || r.URL.Path == "/mirror"):
			// khatru refuses a missing token, and checks the signature before anything else.
			// This reads the event exactly as it does: json.Unmarshal is stricter.
			var auth nostr.Event
			if hasToken && (auth.UnmarshalJSON(decoded) != nil || !config.WhitelistedPubKeys.Has(auth.PubKey)) {
				refuseBlossom(w, notWhitelistedToUpload, http.StatusForbidden)
				return
			}
		case r.Method == http.MethodDelete && !hasToken:
			refuseBlossom(w, `missing "Authorization" header`, http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// decodeBase64 reads any variant. Blossom clients use the one for URLs, without
// padding, but khatru only reads the standard one.
func decodeBase64(token string) ([]byte, bool) {
	token = strings.NewReplacer("-", "+", "_", "/").Replace(strings.TrimRight(token, "="))
	data, err := base64.RawStdEncoding.DecodeString(token)
	return data, err == nil && len(data) > 0
}

func refuseBlossom(w http.ResponseWriter, reason string, code int) {
	w.Header().Set("X-Reason", reason)
	w.WriteHeader(code)
}
