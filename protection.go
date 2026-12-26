package main

import (
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strconv"
	"sync"
	"time"
)

const (
	// Burst allowances tuned so legitimate Home + Browse + rapid filter-chip
	// switches (and small multi-device NAT households) never hit false limits
	// while still bounding abusive floods.
	requestBurstLimit  = 600
	requestBurstWindow = 10 * time.Second
	titleBurstLimit    = 120
	titleBurstWindow   = time.Minute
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
	ok, _ := l.allowWithRetryAfter(ip, title)
	return ok
}

func remainingWindowSeconds(window time.Duration, start, now time.Time) int {
	rem := window - now.Sub(start)
	if rem <= 0 {
		return 1
	}
	secs := int(math.Ceil(rem.Seconds()))
	if secs < 1 {
		return 1
	}
	return secs
}

func (l *clientLimits) allowWithRetryAfter(ip string, title bool) (bool, int) {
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
			return false, int(requestBurstWindow.Seconds())
		}
		e = &clientEntry{requestStart: now, titleStart: now}
		l.clients[ip] = e
	}
	e.seen = now
	if title {
		if now.Sub(e.titleStart) >= titleBurstWindow {
			e.titleStart = now
			e.titles = 0
		}
		if e.titles >= titleBurstLimit {
			return false, remainingWindowSeconds(titleBurstWindow, e.titleStart, now)
		}
		e.titles++
		return true, 0
	}
	if now.Sub(e.requestStart) >= requestBurstWindow {
		e.requestStart = now
		e.requests = 0
	}
	if e.requests >= requestBurstLimit {
		return false, remainingWindowSeconds(requestBurstWindow, e.requestStart, now)
	}
	e.requests++
	return true, 0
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
	rejectLimitWithRetryAfter(w, int(requestBurstWindow.Seconds()))
}
func rejectLimitWithRetryAfter(w http.ResponseWriter, retryAfterSeconds int) {
	if retryAfterSeconds < 1 {
		retryAfterSeconds = 1
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds))
	http.Error(w, "too many requests", http.StatusTooManyRequests)
}
func (s *server) limited(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip := clientIP(r)
		if ok, retryAfter := s.limits.allowWithRetryAfter(ip, false); !ok {
			s.stats.limited.Add(1)
			s.limits.markLimited(ip)
			rejectLimitWithRetryAfter(w, retryAfter)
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
	MaxIdleConns:          128,
	MaxIdleConnsPerHost:   64,
	IdleConnTimeout:       60 * time.Second,
	TLSHandshakeTimeout:   5 * time.Second,
	ResponseHeaderTimeout: 10 * time.Second,
})

const (
	imageOKCacheControl  = "public, max-age=604800, s-maxage=31536000, immutable"
	image404CacheControl = "public, max-age=3600, s-maxage=86400"
)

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
			res.Header.Del("Vary")
			res.Header.Del("Expires")
			switch res.StatusCode {
			case http.StatusOK:
				res.Header.Set("Cache-Control", imageOKCacheControl)
			case http.StatusNotFound:
				res.Header.Set("Cache-Control", image404CacheControl)
			default:
				res.Header.Set("Cache-Control", "no-store")
			}
			return nil
		},
	}
}

func imageHandler(w http.ResponseWriter, r *http.Request) {
	if !imagePath.MatchString(r.URL.Path) || r.URL.RawQuery != "" {
		w.Header().Set("Cache-Control", "no-store")
		http.NotFound(w, r)
		return
	}
	imageProxy.ServeHTTP(w, r)
}
