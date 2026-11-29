package main

import (
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"sync"
	"time"
)

type clientEntry struct {
	requests, titles               int
	requestStart, titleStart, seen time.Time
}
type clientLimits struct {
	mu        sync.Mutex
	clients   map[string]*clientEntry
	now       func() time.Time
	lastSweep time.Time
	limited   map[string]struct{}
}

func newClientLimits() *clientLimits {
	return &clientLimits{clients: make(map[string]*clientEntry), limited: make(map[string]struct{}), now: time.Now}
}
func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer := net.ParseIP(host)
	if peer != nil && peer.IsLoopback() {
		if ip := net.ParseIP(r.Header.Get("X-Geno-Client-IP")); ip != nil {
			return ip.String()
		}
	}
	if peer != nil {
		return peer.String()
	}
	return host
}
func (l *clientLimits) allow(ip string, title bool) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if l.lastSweep.IsZero() || now.Sub(l.lastSweep) >= time.Minute {
		for k, v := range l.clients {
			if now.Sub(v.seen) >= 10*time.Minute {
				delete(l.clients, k)
			}
		}
		l.lastSweep = now
	}
	e := l.clients[ip]
	if e == nil {
		if len(l.clients) >= 100000 {
			return false
		}
		e = &clientEntry{requestStart: now, titleStart: now}
		l.clients[ip] = e
	}
	e.seen = now
	if title {
		if now.Sub(e.titleStart) >= time.Minute {
			e.titleStart = now
			e.titles = 0
		}
		if e.titles >= 60 {
			return false
		}
		e.titles++
		return true
	}
	if now.Sub(e.requestStart) >= 10*time.Second {
		e.requestStart = now
		e.requests = 0
	}
	if e.requests >= 400 {
		return false
	}
	e.requests++
	return true
}
func (l *clientLimits) markLimited(ip string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.limited) < 100000 {
		l.limited[ip] = struct{}{}
	}
}
func (l *clientLimits) limitedCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	count := len(l.limited)
	l.limited = make(map[string]struct{})
	return count
}
func rejectLimit(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Retry-After", "10")
	http.Error(w, "too many requests", http.StatusTooManyRequests)
}
func (s *server) limited(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.limits.allow(clientIP(r), false) {
			s.stats.limited.Add(1)
			s.limits.markLimited(clientIP(r))
			rejectLimit(w)
			return
		}
		next.ServeHTTP(w, r)
	})
}

var imagePath = regexp.MustCompile(`^/t/p/(w[0-9]+|h[0-9]+|original)/[A-Za-z0-9_-]+\.(jpg|png|svg)$`)

var imageProxy = newImageProxy(&url.URL{Scheme: "https", Host: "image.tmdb.org"}, &http.Transport{
	Proxy:                 http.ProxyFromEnvironment,
	DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	ForceAttemptHTTP2:     true,
	TLSHandshakeTimeout:   5 * time.Second,
	ResponseHeaderTimeout: 10 * time.Second,
})

func newImageProxy(target *url.URL, transport http.RoundTripper) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			req.Out.Header = make(http.Header)
			req.Out.Header.Set("Accept", "image/*")
		},
		ModifyResponse: func(res *http.Response) error {
			res.Header.Del("Set-Cookie")
			res.Header.Set("Cache-Control", "no-store")
			return nil
		},
	}
}

func imageHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !imagePath.MatchString(r.URL.Path) || r.URL.RawQuery != "" {
		http.NotFound(w, r)
		return
	}
	imageProxy.ServeHTTP(w, r)
}
