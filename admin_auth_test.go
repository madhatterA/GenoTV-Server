package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	altcha "github.com/altcha-org/altcha-lib-go/v2"
)

func TestAdminAuthLoginSessionLogoutAndCaptchaReplay(t *testing.T) {
	pool := startTempPG(t)
	if err := migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	password := "synthetic-test-password-123"
	encodedHash, err := makeArgon2idHash(password)
	if err != nil {
		t.Fatal(err)
	}
	secret := strings.Repeat("a7", 32)
	a, err := newAdminAuth("synthetic-admin", encodedHash, secret,
		"https://admin.example.invalid", pool, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	a.routes(mux)

	captchaResponse := httptest.NewRecorder()
	mux.ServeHTTP(captchaResponse, httptest.NewRequest(http.MethodGet, "/admin/api/captcha", nil))
	var challenge altcha.Challenge
	if err := json.Unmarshal(captchaResponse.Body.Bytes(), &challenge); err != nil {
		t.Fatal(err)
	}
	solution, err := altcha.SolveChallenge(altcha.SolveChallengeOptions{
		Challenge: challenge, DeriveKey: altcha.DeriveKeyPBKDF2(), Timeout: 30 * time.Second,
	})
	if err != nil || solution == nil {
		t.Fatalf("solve captcha failed: solution=%v err=%v", solution, err)
	}
	payload, err := json.Marshal(adminLoginRequest{Username: "synthetic-admin", Password: password,
		Captcha: altcha.Payload{Challenge: challenge, Solution: *solution}})
	if err != nil {
		t.Fatal(err)
	}
	loginRequest := func() *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/admin/api/login", bytes.NewReader(payload))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Origin", a.origin)
		return r
	}
	loginResponse := httptest.NewRecorder()
	mux.ServeHTTP(loginResponse, loginRequest())
	if loginResponse.Code != http.StatusNoContent {
		t.Fatalf("login status = %d, want 204: %s", loginResponse.Code, loginResponse.Body.String())
	}
	cookie := loginResponse.Result().Cookies()
	if len(cookie) != 1 || cookie[0].Name != adminCookieName || !cookie[0].Secure || !cookie[0].HttpOnly ||
		cookie[0].SameSite != http.SameSiteStrictMode || cookie[0].Path != "/" {
		t.Fatalf("login cookie missing required flags: %+v", cookie)
	}
	if len(cookie[0].Value) < 40 || strings.Contains(loginResponse.Body.String(), password) {
		t.Fatal("session token missing or credential leaked in response")
	}

	sessionResponse := httptest.NewRecorder()
	sessionRequest := httptest.NewRequest(http.MethodGet, "/admin/api/session", nil)
	sessionRequest.AddCookie(cookie[0])
	mux.ServeHTTP(sessionResponse, sessionRequest)
	if sessionResponse.Code != http.StatusOK || !strings.Contains(sessionResponse.Body.String(), `"authenticated":true`) {
		t.Fatalf("valid session response = %d %q", sessionResponse.Code, sessionResponse.Body.String())
	}

	replayResponse := httptest.NewRecorder()
	mux.ServeHTTP(replayResponse, loginRequest())
	if replayResponse.Code != http.StatusBadRequest {
		t.Fatalf("replayed CAPTCHA status = %d, want 400", replayResponse.Code)
	}
	for i := 0; i < 4; i++ {
		a.failedLogin(loginRequest(), "synthetic-admin", "login_fail")
	}
	limitedResponse := httptest.NewRecorder()
	mux.ServeHTTP(limitedResponse, loginRequest())
	if limitedResponse.Code != http.StatusTooManyRequests || limitedResponse.Header().Get("Retry-After") == "" {
		t.Fatalf("sixth attempt status=%d Retry-After=%q, want 429 and retry delay",
			limitedResponse.Code, limitedResponse.Header().Get("Retry-After"))
	}

	logoutResponse := httptest.NewRecorder()
	logoutRequest := httptest.NewRequest(http.MethodPost, "/admin/api/logout", nil)
	logoutRequest.Header.Set("Origin", a.origin)
	logoutRequest.AddCookie(cookie[0])
	mux.ServeHTTP(logoutResponse, logoutRequest)
	if logoutResponse.Code != http.StatusNoContent {
		t.Fatalf("logout status = %d, want 204", logoutResponse.Code)
	}
	var sessions int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM admin_sessions`).Scan(&sessions); err != nil {
		t.Fatal(err)
	}
	if sessions != 0 {
		t.Fatalf("sessions after logout = %d, want 0", sessions)
	}
}

func TestAdminAuthRejectsUnsafeConfigurationAndOrigin(t *testing.T) {
	if _, err := newAdminAuth("admin", "not-a-hash", strings.Repeat("00", 32), "https://admin.example.invalid", nil, nil); err == nil {
		t.Fatal("expected missing database to disable auth")
	}
	if _, err := parseArgon2idHash("$argon2id$v=19$m=999999,t=3,p=2$c2FsdHNhbHQ$YWJj"); err == nil {
		t.Fatal("expected excessive Argon2 work factor to be rejected")
	}
	a := &adminAuth{origin: "https://admin.example.invalid"}
	r := httptest.NewRequest(http.MethodPost, "/admin/api/logout", nil)
	r.Header.Set("Origin", "https://attacker.example.invalid")
	if a.sameOrigin(r) {
		t.Fatal("cross-origin request accepted")
	}
}

func TestAdminRoutesRemainAbsentByDefault(t *testing.T) {
	mux := newMux(&server{})
	paths := []string{
		"/admin", "/admin/", "/admin/assets/app.js", "/admin/assets/app.css", "/admin/assets/logo.png",
		"/admin/api/captcha", "/admin/api/login", "/admin/api/session", "/admin/api/logout",
		"/admin/api/sessions", "/admin/api/sessions/revoke", "/admin/api/sessions/revoke-other",
		"/admin/api/sessions/revoke-all", "/admin/api/snapshot", "/admin/api/history",
		"/admin/api/usage", "/admin/api/diagnostics", "/admin/api/stream", "/metrics",
	}
	for _, path := range paths {
		method := http.MethodGet
		if strings.Contains(path, "login") || strings.Contains(path, "logout") || strings.Contains(path, "revoke") {
			method = http.MethodPost
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		if w.Code != http.StatusNotFound {
			t.Errorf("%s %s status = %d, want 404", method, path, w.Code)
		}
	}
}

func TestAdminRateLimitReservesFiveConcurrentSlots(t *testing.T) {
	a := &adminAuth{attempts: make(map[string]adminAttempt)}
	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !a.startAttempt("192.0.2.9", time.Now()) {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if allowed != 5 {
		t.Fatalf("concurrent attempts admitted = %d, want 5", allowed)
	}
}

func loginTestSession(t *testing.T, mux *http.ServeMux, origin, username, password string) *http.Cookie {
	t.Helper()
	capW := httptest.NewRecorder()
	mux.ServeHTTP(capW, httptest.NewRequest(http.MethodGet, "/admin/api/captcha", nil))
	if capW.Code != http.StatusOK {
		t.Fatalf("captcha status = %d, want 200", capW.Code)
	}
	var challenge altcha.Challenge
	if err := json.Unmarshal(capW.Body.Bytes(), &challenge); err != nil {
		t.Fatal(err)
	}
	solution, err := altcha.SolveChallenge(altcha.SolveChallengeOptions{
		Challenge: challenge, DeriveKey: altcha.DeriveKeyPBKDF2(), Timeout: 30 * time.Second,
	})
	if err != nil || solution == nil {
		t.Fatalf("solve captcha failed: solution=%v err=%v", solution, err)
	}
	payload, err := json.Marshal(adminLoginRequest{
		Username: username,
		Password: password,
		Captcha:  altcha.Payload{Challenge: challenge, Solution: *solution},
	})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/admin/api/login", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", origin)
	req.RemoteAddr = "192.0.2.50:12345"
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusNoContent {
		t.Fatalf("login status = %d, want 204: %s", w.Code, w.Body.String())
	}
	cookies := w.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("expected 1 cookie, got %d", len(cookies))
	}
	return cookies[0]
}

func TestAdminAuthUnauthenticatedDenialOriginExpiryAndRevocation(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	password := "synthetic-test-password-456"
	hash, err := makeArgon2idHash(password)
	if err != nil {
		t.Fatal(err)
	}
	secret := strings.Repeat("b4", 32)
	a, err := newAdminAuth("synthetic-admin", hash, secret, "https://admin.example.invalid", pool, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	srv := &server{pool: pool, admin: a, log: discardLogger()}
	mux := newMux(srv)

	// Unauthenticated denial (401) across all protected endpoints.
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/admin/api/session"},
		{http.MethodGet, "/admin/api/sessions"},
		{http.MethodGet, "/admin/api/snapshot"},
		{http.MethodGet, "/admin/api/history?range=15m"},
		{http.MethodGet, "/admin/api/usage?days=7"},
		{http.MethodGet, "/admin/api/diagnostics"},
		{http.MethodGet, "/admin/api/stream"},
		{http.MethodPost, "/admin/api/logout"},
		{http.MethodPost, "/admin/api/sessions/revoke"},
		{http.MethodPost, "/admin/api/sessions/revoke-other"},
		{http.MethodPost, "/admin/api/sessions/revoke-all"},
	} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != http.StatusUnauthorized {
			t.Errorf("unauthenticated %s %s = %d, want 401", tc.method, tc.path, w.Code)
		}
	}

	// /metrics remains 404 even when admin dashboard is enabled.
	metricsW := httptest.NewRecorder()
	mux.ServeHTTP(metricsW, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if metricsW.Code != http.StatusNotFound {
		t.Fatalf("/metrics status = %d, want 404", metricsW.Code)
	}

	// /admin shell is reachable (200) with strict CSP headers.
	pageW := httptest.NewRecorder()
	mux.ServeHTTP(pageW, httptest.NewRequest(http.MethodGet, "/admin", nil))
	if pageW.Code != http.StatusOK || !strings.Contains(pageW.Header().Get("Content-Security-Policy"), "script-src 'self'") {
		t.Fatalf("/admin status=%d csp=%q", pageW.Code, pageW.Header().Get("Content-Security-Policy"))
	}

	// Create three independent sessions.
	c1 := loginTestSession(t, mux, a.origin, "synthetic-admin", password)
	c2 := loginTestSession(t, mux, a.origin, "synthetic-admin", password)
	c3 := loginTestSession(t, mux, a.origin, "synthetic-admin", password)

	// Origin guard rejects missing/mismatched Origin on state-changing routes.
	badOriginReq := httptest.NewRequest(http.MethodPost, "/admin/api/sessions/revoke-other", nil)
	badOriginReq.AddCookie(c1)
	badOriginReq.Header.Set("Origin", "https://evil.example.invalid")
	badOriginW := httptest.NewRecorder()
	mux.ServeHTTP(badOriginW, badOriginReq)
	if badOriginW.Code != http.StatusForbidden {
		t.Fatalf("cross-origin revoke-other = %d, want 403", badOriginW.Code)
	}

	// List active sessions as c1 and revoke c2 specifically.
	listReq := httptest.NewRequest(http.MethodGet, "/admin/api/sessions", nil)
	listReq.AddCookie(c1)
	listW := httptest.NewRecorder()
	mux.ServeHTTP(listW, listReq)
	if listW.Code != http.StatusOK {
		t.Fatalf("list sessions = %d", listW.Code)
	}
	var listed struct {
		Sessions []adminSessionInfo `json:"sessions"`
	}
	if err := json.Unmarshal(listW.Body.Bytes(), &listed); err != nil || len(listed.Sessions) != 3 {
		t.Fatalf("listed sessions = %+v, err=%v", listed, err)
	}
	var nonCurrentID string
	for _, s := range listed.Sessions {
		if !s.Current {
			nonCurrentID = s.SessionID
			break
		}
	}
	revBody, _ := json.Marshal(map[string]string{"session_id": nonCurrentID})
	revReq := httptest.NewRequest(http.MethodPost, "/admin/api/sessions/revoke", bytes.NewReader(revBody))
	revReq.Header.Set("Origin", a.origin)
	revReq.Header.Set("Content-Type", "application/json")
	revReq.AddCookie(c1)
	revW := httptest.NewRecorder()
	mux.ServeHTTP(revW, revReq)
	if revW.Code != http.StatusNoContent {
		t.Fatalf("single revoke = %d, want 204", revW.Code)
	}

	// Revoke other sessions from c1 (leaves c1 valid, revokes remaining other session).
	revOtherReq := httptest.NewRequest(http.MethodPost, "/admin/api/sessions/revoke-other", nil)
	revOtherReq.Header.Set("Origin", a.origin)
	revOtherReq.AddCookie(c1)
	revOtherW := httptest.NewRecorder()
	mux.ServeHTTP(revOtherW, revOtherReq)
	if revOtherW.Code != http.StatusOK {
		t.Fatalf("revoke-other = %d, want 200", revOtherW.Code)
	}
	for _, revoked := range []*http.Cookie{c2, c3} {
		checkReq := httptest.NewRequest(http.MethodGet, "/admin/api/session", nil)
		checkReq.AddCookie(revoked)
		checkW := httptest.NewRecorder()
		mux.ServeHTTP(checkW, checkReq)
		if checkW.Code != http.StatusUnauthorized {
			t.Fatalf("revoked session status = %d, want 401", checkW.Code)
		}
	}
	checkC1 := httptest.NewRequest(http.MethodGet, "/admin/api/session", nil)
	checkC1.AddCookie(c1)
	checkC1W := httptest.NewRecorder()
	mux.ServeHTTP(checkC1W, checkC1)
	if checkC1W.Code != http.StatusOK {
		t.Fatalf("c1 should remain valid, got %d", checkC1W.Code)
	}

	// Revoke all sessions from c1 -> c1 is now denied too.
	revAllReq := httptest.NewRequest(http.MethodPost, "/admin/api/sessions/revoke-all", nil)
	revAllReq.Header.Set("Origin", a.origin)
	revAllReq.AddCookie(c1)
	revAllW := httptest.NewRecorder()
	mux.ServeHTTP(revAllW, revAllReq)
	if revAllW.Code != http.StatusOK {
		t.Fatalf("revoke-all = %d, want 200", revAllW.Code)
	}
	afterAllReq := httptest.NewRequest(http.MethodGet, "/admin/api/session", nil)
	afterAllReq.AddCookie(c1)
	afterAllW := httptest.NewRecorder()
	mux.ServeHTTP(afterAllW, afterAllReq)
	if afterAllW.Code != http.StatusUnauthorized {
		t.Fatalf("c1 after revoke-all = %d, want 401", afterAllW.Code)
	}

	// Idle expiry (expires_at < now) and absolute 24h expiry (created_at < now - 24h) denial.
	cIdle := loginTestSession(t, mux, a.origin, "synthetic-admin", password)
	hIdle, _ := currentTokenHash(&http.Request{Header: http.Header{"Cookie": []string{cIdle.Name + "=" + cIdle.Value}}})
	if _, err := pool.Exec(ctx, `UPDATE admin_sessions SET expires_at = now() - interval '1 minute' WHERE token_hash = $1`, hIdle[:]); err != nil {
		t.Fatal(err)
	}
	idleReq := httptest.NewRequest(http.MethodGet, "/admin/api/session", nil)
	idleReq.AddCookie(cIdle)
	idleW := httptest.NewRecorder()
	mux.ServeHTTP(idleW, idleReq)
	if idleW.Code != http.StatusUnauthorized {
		t.Fatalf("idle-expired session = %d, want 401", idleW.Code)
	}

	cAbs := loginTestSession(t, mux, a.origin, "synthetic-admin", password)
	hAbs, _ := currentTokenHash(&http.Request{Header: http.Header{"Cookie": []string{cAbs.Name + "=" + cAbs.Value}}})
	if _, err := pool.Exec(ctx, `UPDATE admin_sessions SET created_at = now() - interval '25 hours', expires_at = now() + interval '1 hour' WHERE token_hash = $1`, hAbs[:]); err != nil {
		t.Fatal(err)
	}
	absReq := httptest.NewRequest(http.MethodGet, "/admin/api/session", nil)
	absReq.AddCookie(cAbs)
	absW := httptest.NewRecorder()
	mux.ServeHTTP(absW, absReq)
	if absW.Code != http.StatusUnauthorized {
		t.Fatalf("absolute-expired session = %d, want 401", absW.Code)
	}
}
