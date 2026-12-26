package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"
)

func TestClientLimitsAndTrustedAddress(t *testing.T) {
	now := time.Now()
	l := newClientLimits()
	l.now = func() time.Time { return now }
	for i := 0; i < requestBurstLimit; i++ {
		if !l.allow("a", false) {
			t.Fatal(i)
		}
	}
	if l.allow("a", false) || !l.allow("b", false) {
		t.Fatal("request isolation")
	}
	for i := 0; i < titleBurstLimit; i++ {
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

func TestHomeBrowseAndFilterChipBurstPermittedAndRateLimitEmitsRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	s := &server{limits: newClientLimits()}
	s.limits.now = func() time.Time { return now }

	handler := s.limited(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Legitimate Home + Browse + rapid filter-chip burst (e.g. 250 requests)
	// must all succeed without false 429 or 503 responses.
	for i := 0; i < 250; i++ {
		req := httptest.NewRequest("GET", "/api/catalogue/discover/movie?page=1", nil)
		req.RemoteAddr = "127.0.0.1:54321"
		req.Header.Set("X-Geno-Client-IP", "203.0.113.10")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("burst request %d got status %d, want 200", i, w.Code)
		}
	}

	// Exhaust remaining general burst budget.
	for i := 250; i < requestBurstLimit; i++ {
		req := httptest.NewRequest("GET", "/api/catalogue/discover/movie?page=1", nil)
		req.RemoteAddr = "127.0.0.1:54321"
		req.Header.Set("X-Geno-Client-IP", "203.0.113.10")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("budget request %d got status %d, want 200", i, w.Code)
		}
	}

	// Advance 4 seconds into the 10-second window; excess request returns 429
	// (never 503) with an accurate Retry-After of 6 seconds.
	now = now.Add(4 * time.Second)
	req := httptest.NewRequest("GET", "/api/catalogue/discover/movie?page=1", nil)
	req.RemoteAddr = "127.0.0.1:54321"
	req.Header.Set("X-Geno-Client-IP", "203.0.113.10")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on excess burst, got %d", w.Code)
	}
	ra := w.Header().Get("Retry-After")
	secs, err := strconv.Atoi(ra)
	if err != nil || secs != 6 {
		t.Fatalf("expected Retry-After=6, got %q (err=%v)", ra, err)
	}
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected Cache-Control=no-store, got %q", w.Header().Get("Cache-Control"))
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
	ccVals := w.Header().Values("Cache-Control")
	if w.Code != 200 || w.Header().Get("Set-Cookie") != "" || len(ccVals) != 1 || ccVals[0] != imageOKCacheControl {
		t.Fatalf("unexpected response: %d %v", w.Code, w.Header())
	}
}

func TestImageHandlerSingleCacheControlHeader(t *testing.T) {
	orig := imageProxy
	defer func() { imageProxy = orig }()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/t/p/w185/ok.jpg":
			w.Header().Set("Cache-Control", "public, max-age=120")
			w.WriteHeader(http.StatusOK)
		case "/t/p/w185/missing.jpg":
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusBadGateway)
		}
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	imageProxy = newImageProxy(target, http.DefaultTransport)

	for _, tc := range []struct {
		path       string
		wantStatus int
		wantCC     string
	}{
		{"/t/p/w185/ok.jpg", http.StatusOK, imageOKCacheControl},
		{"/t/p/w185/missing.jpg", http.StatusNotFound, image404CacheControl},
		{"/t/p/w185/err.jpg", http.StatusBadGateway, "no-store"},
		{"/t/p/w185/bad.txt", http.StatusNotFound, "no-store"},
	} {
		w := httptest.NewRecorder()
		imageHandler(w, httptest.NewRequest("GET", tc.path, nil))
		vals := w.Header().Values("Cache-Control")
		if w.Code != tc.wantStatus || len(vals) != 1 || vals[0] != tc.wantCC {
			t.Fatalf("%s: status=%d (want %d) Cache-Control=%v (want [%q])", tc.path, w.Code, tc.wantStatus, vals, tc.wantCC)
		}
	}
}
