package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

type stubRevProvider struct{ rev atomic.Int64 }

func (s *stubRevProvider) CurrentRevision(_ context.Context) int64 { return s.rev.Load() }

func TestWeakETagMiddlewareReturns304AndScopesByQueryAndRevision(t *testing.T) {
	rev := &stubRevProvider{}
	rev.rev.Store(42)

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = w.Write([]byte(`{"ok":true,"lang":"` + r.URL.Query().Get("lang") + `"}`))
	})
	h := withWeakETag(inner, rev)

	// 1. First GET produces rev-scoped weak ETag.
	w1 := httptest.NewRecorder()
	h.ServeHTTP(w1, httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&lang=en&include_adult=false", nil))
	if w1.Code != http.StatusOK {
		t.Fatalf("status=%d", w1.Code)
	}
	etag1 := w1.Header().Get("ETag")
	if etag1 == "" || etag1[:7] != `W/"rev-` {
		t.Fatalf("expected rev-scoped weak ETag, got %q", etag1)
	}

	// 2. Matching If-None-Match returns 304 Not Modified with empty body.
	req2 := httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&lang=en&include_adult=false", nil)
	req2.Header.Set("If-None-Match", etag1)
	w2 := httptest.NewRecorder()
	h.ServeHTTP(w2, req2)
	if w2.Code != http.StatusNotModified || w2.Body.Len() != 0 {
		t.Fatalf("expected 304 empty body, got status=%d len=%d", w2.Code, w2.Body.Len())
	}

	// 3. Different lang/include_adult produces a distinct ETag (no cross-locale collision).
	reqFa := httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&lang=fa&include_adult=false", nil)
	reqFa.Header.Set("If-None-Match", etag1)
	wFa := httptest.NewRecorder()
	h.ServeHTTP(wFa, reqFa)
	if wFa.Code != http.StatusOK || wFa.Header().Get("ETag") == etag1 {
		t.Fatalf("lang=fa must not 304 on lang=en ETag: status=%d etag=%q", wFa.Code, wFa.Header().Get("ETag"))
	}

	// 4. Revision bump invalidates prior ETag.
	rev.rev.Store(43)
	reqBump := httptest.NewRequest(http.MethodGet, "/api/discover?type=movie&lang=en&include_adult=false", nil)
	reqBump.Header.Set("If-None-Match", etag1)
	wBump := httptest.NewRecorder()
	h.ServeHTTP(wBump, reqBump)
	if wBump.Code != http.StatusOK || wBump.Header().Get("ETag") == etag1 {
		t.Fatalf("revision bump must invalidate old ETag: status=%d etag=%q", wBump.Code, wBump.Header().Get("ETag"))
	}
}

func TestWeakETagMiddlewareSkipsNonJSONAndErrors(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stream" {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: ping\n\n"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"bad"}`))
	})
	h := withWeakETag(inner, nil)

	wStream := httptest.NewRecorder()
	h.ServeHTTP(wStream, httptest.NewRequest(http.MethodGet, "/stream", nil))
	if wStream.Header().Get("ETag") != "" {
		t.Fatalf("non-JSON stream should not get ETag: %q", wStream.Header().Get("ETag"))
	}

	wErr := httptest.NewRecorder()
	h.ServeHTTP(wErr, httptest.NewRequest(http.MethodGet, "/err", nil))
	if wErr.Code != http.StatusBadRequest || wErr.Header().Get("ETag") != "" {
		t.Fatalf("error response should not get ETag: code=%d etag=%q", wErr.Code, wErr.Header().Get("ETag"))
	}
}
