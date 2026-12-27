package gateway

import (
	"embed"
	"net/http"

	"github.com/go-chi/chi/v5"
)

// The web page (ADR 0011) is a client of the public API like any other: it is
// served without a key and holds no data itself.
//
//go:embed web
var webFiles embed.FS

// webTypes lists what is served, so that every file is a route of its own and
// nothing else in the directory is reachable.
var webTypes = map[string]string{
	"app.css":                       "text/css; charset=utf-8",
	"app.js":                        "text/javascript; charset=utf-8",
	"OFL.txt":                       "text/plain; charset=utf-8",
	"barlow-latin-400-normal.woff2": "font/woff2",
	"barlow-latin-600-normal.woff2": "font/woff2",
	"barlow-semi-condensed-latin-600-normal.woff2": "font/woff2",
}

// webPolicy allows the page its own files and this API, nothing else: injected
// markup could neither run nor send the API key anywhere.
const webPolicy = "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; connect-src 'self'; " +
	"img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

func serveWeb(r chi.Router) {
	serve := func(route, file, contentType string) {
		body, err := webFiles.ReadFile("web/" + file)
		if err != nil {
			panic(err) // embedded at compile time; a test loads every file
		}
		r.Get(route, func(w http.ResponseWriter, _ *http.Request) {
			h := w.Header()
			h.Set("Content-Type", contentType)
			h.Set("Content-Security-Policy", webPolicy)
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("Referrer-Policy", "no-referrer")
			h.Set("Cache-Control", "no-cache") // a new version shows at once
			_, _ = w.Write(body)
		})
	}
	serve("/", "index.html", "text/html; charset=utf-8")
	for file, contentType := range webTypes {
		serve("/ui/"+file, file, contentType)
	}
}
