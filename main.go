package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr"
	"github.com/spf13/afero"

	"github.com/barrydeen/haven/pkg/wot"
)

var (
	pool   *nostr.SimplePool
	config = loadConfig()
	fs     afero.Fs
)

func main() {
	nostr.InfoLogger = log.New(io.Discard, "", 0)
	slog.SetLogLoggerLevel(getLogLevelFromConfig())
	green := "\033[32m"
	reset := "\033[0m"
	fmt.Println(green + art + reset)

	mainCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fs = afero.NewOsFs()
	if err := fs.MkdirAll(config.BlossomPath, 0755); err != nil {
		log.Fatal("🚫 error creating blossom path:", err)
	}

	pool = nostr.NewSimplePool(mainCtx,
		nostr.WithPenaltyBox(),
		nostr.WithRelayOptions(
			nostr.WithRequestHeader{
				"User-Agent": []string{config.UserAgent},
			}),
	)

	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "backup":
			runBackup(mainCtx)
			return
		case "restore":
			runRestore(mainCtx)
			return
		case "import":
			if !ensureImportRelays() {
				os.Exit(1)
			}
			runImport(mainCtx)
			return
		case "help":
			printHelp()
			return
		}

		if os.Args[1] == "-h" || os.Args[1] == "--help" {
			printHelp()
			return
		}
	}

	flag.Parse()

	log.Println("🚀 HAVEN", config.RelayVersion, "is booting up")
	defer log.Println("🔌 HAVEN is shutting down")
	log.Println("👥 Number of whitelisted pubkeys:", config.WhitelistedPubKeys.Len())
	log.Println("🚷 Number of blacklisted pubkeys:", config.BlacklistedPubKeys.Len())

	log.Println("🛰️ Relays:", strings.Join(enabledRelayNames(), ", "))

	// Only the chat and inbox relays reach out to public relays: for the web of
	// trust, and to pull in events that tag whitelisted pubkeys.
	// That takes a while, so the other relays don't wait for it.
	initRelays(mainCtx)
	if config.Relays["chat"] || config.Relays["inbox"] {
		go followPublicRelays(mainCtx)
	}
	go startPeriodicCloudBackups(mainCtx)
	go watchPubkeyLists(mainCtx, config.ListsReloadInterval)

	http.Handle("GET /health", healthHandler(privateDB))
	http.Handle("/static/", http.StripPrefix("/static/", http.FileServer(http.Dir("templates/static"))))
	http.HandleFunc("/", dynamicRelayHandler)

	addr := fmt.Sprintf("%s:%d", config.RelayBindAddress, config.RelayPort)

	log.Printf("🔗 listening at %s", addr)
	// Only what must be quick is limited: uploads and downloads take what they need.
	server := &http.Server{
		Addr:              addr,
		ReadHeaderTimeout: 10 * time.Second,
		// Longer than reverse proxies keep theirs, so they never use one that's closing.
		IdleTimeout: 5 * time.Minute,
	}
	if err := server.ListenAndServe(); err != nil {
		log.Fatal("🚫 error starting server:", err)
	}
}

// trustReady tells whether the web of trust is known. Until then, the chat and
// inbox relays would refuse people they trust, so they take no connections.
var trustReady atomic.Bool

func followPublicRelays(ctx context.Context) {
	// Without a web of trust, or with only the whitelist in it, nothing has to be fetched.
	fetches := config.WotDepth != 0 && config.WotDepth != 1
	for fetches && !ensureImportRelays() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}
	}
	wot.Initialize(ctx, wot.NewSimpleInMemory(
		pool,
		config.WhitelistedPubKeys.Set,
		config.ImportSeedRelays,
		config.WotDepth,
		config.WotMinimumFollowers,
		config.WotFetchTimeoutSeconds,
	))
	trustReady.Store(true)
	go wot.PeriodicRefresh(ctx, config.WotRefreshInterval)
	subscribeInboxAndChat(ctx)
}

func printHelp() {
	fmt.Println("haven is a personal nostr relay.")
	fmt.Println()
	fmt.Println("usage: haven [command]")
	fmt.Println()
	fmt.Println("commands:")
	fmt.Println("  backup  - backup the database")
	fmt.Println("  restore - restore the database")
	fmt.Println("  import  - import notes from seed relays")
	fmt.Println("  help    - show this help message")
	fmt.Println()
	fmt.Println("if no command is provided, the relay starts by default.")
	fmt.Println()
	fmt.Println("run 'haven [command] --help' for more information on a command.")
}

// relayForPath names the relay a request is for. Everything that isn't another
// relay's path belongs to the outbox relay, including its Blossom routes.
func relayForPath(path string) (string, *khatru.Relay) {
	switch path {
	case "/private":
		return "private", privateRelay
	case "/chat":
		return "chat", chatRelay
	case "/inbox":
		return "inbox", inboxRelay
	default:
		return "outbox", outboxRelay
	}
}

func dynamicRelayHandler(w http.ResponseWriter, r *http.Request) {
	name, relay := relayForPath(r.URL.Path)
	if !config.Relays[name] {
		http.NotFound(w, r)
		return
	}
	if r.Header.Get("Upgrade") == "websocket" {
		if (name == "chat" || name == "inbox") && !trustReady.Load() {
			w.Header().Set("Retry-After", "10")
			http.Error(w, "still building the web of trust", http.StatusServiceUnavailable)
			return
		}
		w = websocketWriter{w}
	}
	relay.ServeHTTP(w, r)
}

func enabledRelayNames() []string {
	var names []string
	for _, name := range relayNames {
		if config.Relays[name] {
			names = append(names, name)
		}
	}
	return names
}

func getLogLevelFromConfig() slog.Level {
	switch config.LogLevel {
	case "DEBUG":
		return slog.LevelDebug
	case "INFO":
		return slog.LevelInfo
	case "WARN", "WARNING":
		return slog.LevelWarn
	case "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo // Default level
	}
}
