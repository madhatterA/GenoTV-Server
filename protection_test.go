package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestClientLimitsAndTrustedAddress(t *testing.T) {
	now := time.Now()
	l := newClientLimits()
	l.now = func() time.Time { return now }
	for i := 0; i < 400; i++ {
		if !l.allow("a", false) {
			t.Fatal(i)
		}
	}
	if l.allow("a", false) || !l.allow("b", false) {
		t.Fatal("request isolation")
	}
	for i := 0; i < 60; i++ {
		if !l.allow("a", true) {
			t.Fatal(i)
		}
	}
	if l.allow("a", true) {
		t.Fatal("title budget")
	}
	now = now.Add(time.Minute)
	if !l.allow("a", true) {
		t.Fatal("refill")
	}
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("X-Geno-Client-IP", "1.2.3.4")
	r.RemoteAddr = "192.0.2.1:1234"
	if clientIP(r) != "192.0.2.1" {
		t.Fatal("trusted external header")
	}
	r.RemoteAddr = "127.0.0.1:1234"
	if clientIP(r) != "1.2.3.4" {
		t.Fatal("loopback header ignored")
	}
}
func TestImageRejectsInvalidPaths(t *testing.T) {
	for _, path := range []string{"/t/p/w342/a.jpg?x=1", "/t/p/w342/a.txt", "/t/p/w342/a/b.jpg"} {
		w := httptest.NewRecorder()
		imageHandler(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 404 {
			t.Fatalf("%s: %d", path, w.Code)
		}
	}
}

func TestImageProxyDropsPrivateHeaders(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, h := range []string{"Cookie", "Authorization", "CF-Connecting-IP", "X-Geno-Client-IP", "X-Forwarded-For"} {
			if r.Header.Get(h) != "" {
				t.Errorf("leaked %s", h)
			}
		}
		if r.Header.Get("Accept") != "image/*" {
			t.Error("missing Accept")
		}
		w.Header().Set("Set-Cookie", "private=value")
		w.Header().Set("Cache-Control", "public")
		w.WriteHeader(200)
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/t/p/w342/a.jpg", nil)
	for _, h := range []string{"Cookie", "Authorization", "CF-Connecting-IP", "X-Geno-Client-IP", "X-Forwarded-For"} {
		req.Header.Set(h, "secret")
	}
	w := httptest.NewRecorder()
	newImageProxy(target, http.DefaultTransport).ServeHTTP(w, req)
	if w.Code != 200 || w.Header().Get("Set-Cookie") != "" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("unexpected response: %d %v", w.Code, w.Header())
	}
}
