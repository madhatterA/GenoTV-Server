package main

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestClickTokenBindsMediaAndExpires(t *testing.T) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	signer := newClickTokenSigner([]byte(strings.Repeat("k", 32)))
	token, err := signer.issue("query-1", "movie_27205", "cold", now)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := signer.verify(token, now.Add(time.Minute))
	if err != nil || claims.MediaUID != "movie_27205" || claims.Tier != "cold" || claims.QueryID != "query-1" {
		t.Fatalf("claims=%#v err=%v", claims, err)
	}
	if _, err := signer.verify(token+"x", now); err == nil {
		t.Fatal("tampered token accepted")
	}
	if _, err := signer.verify(token, now.Add(clickTokenTTL+time.Second)); err == nil {
		t.Fatal("expired token accepted")
	}
}

func TestClickTokenReplayUsesSameDurableClickID(t *testing.T) {
	signer := newClickTokenSigner([]byte(strings.Repeat("k", 32)))
	now := time.Now().UTC()
	token, err := signer.issue("query-1", "movie_27205", "cold", now)
	if err != nil {
		t.Fatal(err)
	}
	first, err := signer.verify(token, now)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := signer.verify(token, now)
	if err != nil || replay.ClickID != first.ClickID {
		t.Fatalf("first=%#v replay=%#v err=%v", first, replay, err)
	}
}

func TestClickTokenRejectsInvalidUIDAndTier(t *testing.T) {
	signer := newClickTokenSigner([]byte(strings.Repeat("k", 32)))
	now := time.Now().UTC()
	for _, test := range []struct{ uid, tier string }{{"movie_0", "cold"}, {"movie_27205", "people"}, {"../../x", "hot"}} {
		if _, err := signer.issue("q", test.uid, test.tier, now); err == nil {
			t.Errorf("issue(%q,%q) accepted", test.uid, test.tier)
		}
	}
}

func TestSearchLifecycleQueueDoesNotBlockWhenFull(t *testing.T) {
	lifecycle := &searchLifecycle{queue: make(chan lifecycleEvent, 1)}
	if !lifecycle.enqueue(lifecycleEvent{}) {
		t.Fatal("first event was not queued")
	}
	done := make(chan bool, 1)
	go func() { done <- lifecycle.enqueue(lifecycleEvent{}) }()
	select {
	case queued := <-done:
		if queued {
			t.Fatal("second event unexpectedly queued")
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("enqueue blocked on a full queue")
	}
}

func TestClickRouteRejectsInvalidTokenAndQueuesValidToken(t *testing.T) {
	signer := newClickTokenSigner([]byte(strings.Repeat("k", 32)))
	lifecycle := &searchLifecycle{signer: signer, queue: make(chan lifecycleEvent, 2)}
	for _, body := range []string{`{"token":"bad"}`, `{"token":"bad","media_uid":"movie_1"}`} {
		response := httptest.NewRecorder()
		lifecycle.handleClick(response, httptest.NewRequest("POST", "/api/search/click", strings.NewReader(body)))
		if response.Code != 400 {
			t.Errorf("invalid body status=%d want=400", response.Code)
		}
	}
	token, err := signer.issue("q", "movie_1", "cold", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{"token": token})
	for i := 0; i < 2; i++ {
		response := httptest.NewRecorder()
		lifecycle.handleClick(response, httptest.NewRequest("POST", "/api/search/click", bytes.NewReader(body)))
		if response.Code != 202 {
			t.Fatalf("valid click status=%d body=%s", response.Code, response.Body.String())
		}
	}
	first, replay := <-lifecycle.queue, <-lifecycle.queue
	if first.click == nil || replay.click == nil || first.click.ClickID != replay.click.ClickID {
		t.Fatalf("duplicate token did not preserve durable click identity: %#v %#v", first, replay)
	}
}

func TestSearchResponseAttachesTokenAndQueuesNormalizedTelemetry(t *testing.T) {
	lifecycle := &searchLifecycle{signer: newClickTokenSigner([]byte(strings.Repeat("k", 32))), queue: make(chan lifecycleEvent, 2)}
	meili := &fakeSearchClient{result: MeiliResult{Media: []SearchHit{{ID: "movie_27205", Title: "Inception", Score: .92}}}}
	h := NewSearchHandler(meili, &fakeSearchRepository{}, allowCold(false), lifecycle)
	response := httptest.NewRecorder()
	h.ServeHTTP(response, httptest.NewRequest("GET", "/api/search?q=++Inception+++", nil))
	var body SearchResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || response.Code != 200 {
		t.Fatalf("status=%d response=%#v err=%v", response.Code, body, err)
	}
	if body.Media[0].ClickToken == "" {
		t.Fatal("returned media has no click token")
	}
	if _, err := lifecycle.signer.verify(body.Media[0].ClickToken, time.Now()); err != nil {
		t.Fatalf("attached token invalid: %v", err)
	}
	event := <-lifecycle.queue
	if event.telemetry == nil || event.telemetry.QueryNorm != "Inception" || event.telemetry.HotHitCount != 1 || event.telemetry.TierUsed != "hot" {
		t.Fatalf("telemetry event=%#v", event)
	}
}
