package main

import (
	"bytes"
	"net/http"
	"sync"
	"text/template"

	"github.com/fiatjaf/khatru"
)

var landingTemplate = sync.OnceValues(func() (*template.Template, error) {
	return template.ParseFiles("templates/index.html")
})

// landingPage is what a browser gets at the address of a relay.
func landingPage(relay *khatru.Relay, path string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		page, err := landingTemplate()
		var html bytes.Buffer
		if err == nil {
			err = page.Execute(&html, struct {
				RelayName        string
				RelayPubkey      string
				RelayDescription string
				RelayURL         string
			}{
				RelayName:        relay.Info.Name,
				RelayPubkey:      relay.Info.PubKey,
				RelayDescription: relay.Info.Description,
				RelayURL:         getWSScheme(config.RelayURL) + config.RelayURL + path,
			})
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(html.Bytes())
	}
}
