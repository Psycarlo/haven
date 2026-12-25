package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fiatjaf/khatru/blossom"
	"github.com/nbd-wtf/go-nostr"
)

func blobHash(content string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(content)))
}

func blossomToken(t *testing.T, secret, verb string, tags ...nostr.Tag) []byte {
	t.Helper()
	tags = append(tags, nostr.Tag{"t", verb}, nostr.Tag{"expiration", fmt.Sprint(nostr.Now() + 60)})
	// The content gives base64 the two characters its variants don't share.
	return []byte(signedEvent(t, secret, 24242, nostr.Now(), "~~~ ~~~ ~~~ ??? ??? ???", tags...).String())
}

// send answers with the code and the body. Without a token there's no Authorization header.
func send(t *testing.T, method, url, body, token string) (int, string) {
	t.Helper()
	request, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Nostr "+token)
	}
	client := http.Client{Timeout: 5 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, string(answer)
}

// testBlossom runs on the relays TestRelays starts.
func testBlossom(t *testing.T, url, ownerSecret, owner string) {
	config.BlossomPath = "media"
	if err := fs.MkdirAll(config.BlossomPath, 0o755); err != nil {
		t.Fatal(err)
	}
	standard := base64.StdEncoding.EncodeToString

	t.Run("files live in the folder", func(t *testing.T) {
		for name, encoding := range map[string]*base64.Encoding{
			"standard": base64.StdEncoding, "url": base64.URLEncoding, "raw url": base64.RawURLEncoding,
		} {
			content := "sent with a token in base64, " + name
			token := encoding.EncodeToString(blossomToken(t, ownerSecret, "upload"))
			if code, _ := send(t, "PUT", url+"/upload", content, token); code != http.StatusOK {
				t.Fatalf("%s: the upload answered %d", name, code)
			}
			if file, err := os.ReadFile(filepath.Join("media", blobHash(content))); err != nil || string(file) != content {
				t.Errorf("%s: the folder doesn't have the file: %v", name, err)
			}
			if code, body := send(t, "GET", url+"/"+blobHash(content), "", ""); code != http.StatusOK || body != content {
				t.Errorf("%s: the file answered %d %q", name, code, body)
			}
		}
		if files, _ := filepath.Glob("media/*.tmp"); len(files) > 0 {
			t.Errorf("unfinished files are left: %v", files)
		}
	})

	t.Run("files next to the folder still work", func(t *testing.T) {
		content := "stored by an earlier version"
		file := url + "/" + blobHash(content)
		if err := os.WriteFile("media"+blobHash(content), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if code, body := send(t, "GET", file, "", ""); code != http.StatusOK || body != content {
			t.Errorf("the file answered %d %q", code, body)
		}
		// Uploaded again, it's in both places, and has to go from both.
		if code, _ := send(t, "PUT", url+"/upload", content, standard(blossomToken(t, ownerSecret, "upload"))); code != http.StatusOK {
			t.Fatalf("the upload answered %d", code)
		}
		if code, _ := send(t, "DELETE", file, "", ""); code != http.StatusUnauthorized {
			t.Errorf("deleting without a token answered %d", code)
		}
		token := standard(blossomToken(t, ownerSecret, "delete", nostr.Tag{"x", blobHash(content)}))
		if code, _ := send(t, "DELETE", file, "", token); code != http.StatusOK {
			t.Errorf("deleting answered %d", code)
		}
		if code, _ := send(t, "GET", file, "", ""); code != http.StatusNotFound {
			t.Errorf("the deleted file answered %d", code)
		}
	})

	t.Run("strangers can't make the relay do work", func(t *testing.T) {
		// khatru reads JSON that encoding/json refuses, like a tab in a string.
		lax := func(token []byte) []byte { return bytes.Replace(token, []byte(`\t`), []byte("\t"), 1) }
		fetched := make(chan struct{}, 1)
		target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { fetched <- struct{}{} }))
		defer target.Close()
		strangerSecret, _ := newKey(t)
		token := blossomToken(t, strangerSecret, "upload")
		for name, encoding := range map[string]*base64.Encoding{"standard": base64.StdEncoding, "raw url": base64.RawURLEncoding} {
			if code, _ := send(t, "PUT", url+"/mirror", `{"url":"`+target.URL+`"}`, encoding.EncodeToString(token)); code != http.StatusForbidden {
				t.Errorf("%s: mirroring for a stranger answered %d", name, code)
			}
			if code, _ := send(t, "PUT", url+"/upload", "x", encoding.EncodeToString(token)); code != http.StatusForbidden {
				t.Errorf("%s: a stranger's upload answered %d", name, code)
			}
		}
		withTab := nostr.Event{Kind: 24242, CreatedAt: nostr.Now(), Content: "a\tb", Tags: nostr.Tags{
			{"t", "upload"}, {"expiration", fmt.Sprint(nostr.Now() + 60)},
		}}
		if err := withTab.Sign(strangerSecret); err != nil {
			t.Fatal(err)
		}
		if code, _ := send(t, "PUT", url+"/mirror", `{"url":"`+target.URL+`"}`, standard(lax([]byte(withTab.String())))); code != http.StatusForbidden {
			t.Errorf("a token with a tab answered %d", code)
		}
		if len(fetched) > 0 {
			t.Error("the relay downloaded a file for a stranger")
		}
		if code, _ := send(t, "PUT", url+"/upload", "x", ""); code != http.StatusUnauthorized {
			t.Errorf("an upload without a token answered %d", code)
		}
	})

	t.Run("lists are complete", func(t *testing.T) {
		before := len(stored(t, blossomDB, nostr.Filter{Kinds: []int{24242}}))
		index := blossom.EventStoreBlobIndexWrapper{Store: blobIndex{blossomDB}}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		for i := range 400 {
			blob := blossom.BlobDescriptor{SHA256: blobHash(fmt.Sprint(i)), Type: "image/png", Uploaded: nostr.Timestamp(1000 + i)}
			if err := index.Keep(ctx, blob, owner); err != nil {
				t.Fatal(err)
			}
		}
		_, body := send(t, "GET", url+"/list/"+owner, "", "")
		var blobs []blossom.BlobDescriptor
		if err := json.Unmarshal([]byte(body), &blobs); err != nil || len(blobs) != before+400 {
			t.Errorf("the list has %d files, want %d (%v)", len(blobs), before+400, err)
		}
	})
}
