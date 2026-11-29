package main

import (
	_ "embed"
	"net/http"
)

//go:embed branding/favicon.ico
var favicon []byte

func serveFavicon(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "image/x-icon")
	w.Header().Set("Cache-Control", "public, max-age=86400")
	_, _ = w.Write(favicon)
}
