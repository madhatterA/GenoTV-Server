package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"sort"
	"strings"
)

const maxETagBufferBytes = 4 << 20

type discoverRevisionProvider interface {
	CurrentRevision(ctx context.Context) int64
}

type etagResponseBuffer struct {
	header     http.Header
	statusCode int
	body       bytes.Buffer
	overflow   bool
	wroteHead  bool
}

func newETagResponseBuffer() *etagResponseBuffer {
	return &etagResponseBuffer{header: make(http.Header)}
}

func (b *etagResponseBuffer) Header() http.Header { return b.header }

func (b *etagResponseBuffer) WriteHeader(code int) {
	if !b.wroteHead {
		b.statusCode = code
		b.wroteHead = true
	}
}

func (b *etagResponseBuffer) Write(p []byte) (int, error) {
	if !b.wroteHead {
		b.WriteHeader(http.StatusOK)
	}
	if b.body.Len()+len(p) > maxETagBufferBytes {
		b.overflow = true
	}
	if !b.overflow {
		return b.body.Write(p)
	}
	return len(p), nil
}

// canonicalRequestScope builds a deterministic scope string from path and
// sorted query parameters (including lang, include_adult, include_softcore)
// so different locales or safety filters never collide on conditional 304s.
func canonicalRequestScope(r *http.Request) string {
	q := r.URL.Query()
	if len(q) == 0 {
		return r.URL.Path
	}
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var sb strings.Builder
	sb.WriteString(r.URL.Path)
	sb.WriteByte('?')
	for i, k := range keys {
		if i > 0 {
			sb.WriteByte('&')
		}
		vals := append([]string(nil), q[k]...)
		sort.Strings(vals)
		sb.WriteString(k)
		sb.WriteByte('=')
		sb.WriteString(strings.Join(vals, ","))
	}
	return sb.String()
}

// etagMatchesIfNoneMatch performs RFC 9110 weak comparison against comma-separated
// If-None-Match header values (supporting W/"...", "...", and "*").
func etagMatchesIfNoneMatch(headerVal, etag string) bool {
	if strings.TrimSpace(headerVal) == "" || strings.TrimSpace(etag) == "" {
		return false
	}
	target := stripWeakPrefix(strings.TrimSpace(etag))
	for _, part := range strings.Split(headerVal, ",") {
		candidate := strings.TrimSpace(part)
		if candidate == "" {
			continue
		}
		if candidate == "*" {
			return true
		}
		if stripWeakPrefix(candidate) == target {
			return true
		}
	}
	return false
}

func stripWeakPrefix(tag string) string {
	if strings.HasPrefix(tag, "W/") || strings.HasPrefix(tag, "w/") {
		return strings.TrimSpace(tag[2:])
	}
	return tag
}

// withWeakETag wraps JSON GET/HEAD handlers with deterministic weak ETag
// generation and conditional 304 Not Modified responses.
func withWeakETag(next http.Handler, revProvider discoverRevisionProvider) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			next.ServeHTTP(w, r)
			return
		}
		buf := newETagResponseBuffer()
		next.ServeHTTP(buf, r)

		status := buf.statusCode
		if status == 0 {
			status = http.StatusOK
		}
		copyHeaders(w.Header(), buf.header)

		contentType := strings.ToLower(buf.header.Get("Content-Type"))
		if buf.overflow || status != http.StatusOK || !strings.Contains(contentType, "application/json") {
			w.WriteHeader(status)
			if r.Method != http.MethodHead && !buf.overflow {
				_, _ = w.Write(buf.body.Bytes())
			}
			return
		}

		etag := buf.header.Get("ETag")
		if etag == "" {
			scope := canonicalRequestScope(r)
			h := sha256.New()
			_, _ = h.Write([]byte(scope))
			_, _ = h.Write([]byte{'|'})
			_, _ = h.Write(buf.body.Bytes())
			digest := hex.EncodeToString(h.Sum(nil)[:12])
			if revProvider != nil {
				if rev := revProvider.CurrentRevision(r.Context()); rev > 0 {
					etag = fmt.Sprintf(`W/"rev-%d-%s"`, rev, digest)
				}
			}
			if etag == "" {
				etag = fmt.Sprintf(`W/"%s"`, digest)
			}
			w.Header().Set("ETag", etag)
		}
		if w.Header().Get("Vary") == "" {
			w.Header().Set("Vary", "Accept-Encoding")
		}

		if etagMatchesIfNoneMatch(r.Header.Get("If-None-Match"), etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.WriteHeader(status)
		if r.Method != http.MethodHead {
			_, _ = w.Write(buf.body.Bytes())
		}
	})
}

func copyHeaders(dst, src http.Header) {
	for k, vals := range src {
		dst[k] = append([]string(nil), vals...)
	}
}
