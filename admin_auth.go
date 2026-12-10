package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	altcha "github.com/altcha-org/altcha-lib-go/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/argon2"
)

const (
	adminCookieName  = "__Host-admin_session"
	adminIdleTTL     = 12 * time.Hour
	adminAbsoluteTTL = 24 * time.Hour
	adminRateWindow  = 15 * time.Minute
	adminCaptchaTTL  = 2 * time.Minute
)

type argonPasswordHash struct {
	memory  uint32
	time    uint32
	threads uint8
	salt    []byte
	hash    []byte
}

type adminAttempt struct {
	failures []time.Time
	inFlight int
}

type revListener struct {
	tokenHash [32]byte
	ch        chan struct{}
}

type adminAuth struct {
	pool          *pgxpool.Pool
	log           *slog.Logger
	monitor       *monitorMetrics
	username      string
	password      argonPasswordHash
	captchaSecret string
	origin        string
	mu            sync.Mutex
	attempts      map[string]adminAttempt
	replays       map[string]time.Time
	revMu         sync.Mutex
	revNextID     int64
	revListeners  map[int64]revListener
}

func newAdminAuthFromEnv(pool *pgxpool.Pool, log *slog.Logger) (*adminAuth, error) {
	return newAdminAuth(os.Getenv("ADMIN_USERNAME"), os.Getenv("ADMIN_PASSWORD_HASH"),
		os.Getenv("ADMIN_CAPTCHA_HMAC_SECRET"), os.Getenv("ADMIN_ORIGIN"), pool, log)
}

func newAdminAuth(username, encodedPasswordHash, captchaSecretHex, origin string, pool *pgxpool.Pool, log *slog.Logger) (*adminAuth, error) {
	if pool == nil {
		return nil, errors.New("admin authentication requires PostgreSQL")
	}
	if strings.TrimSpace(username) == "" || len(username) > 128 {
		return nil, errors.New("ADMIN_USERNAME is missing or invalid")
	}
	password, err := parseArgon2idHash(encodedPasswordHash)
	if err != nil {
		return nil, fmt.Errorf("ADMIN_PASSWORD_HASH: %w", err)
	}
	secret, err := hex.DecodeString(captchaSecretHex)
	if err != nil || len(secret) != 32 {
		return nil, errors.New("ADMIN_CAPTCHA_HMAC_SECRET must be 32 bytes encoded as hex")
	}
	parsedOrigin, err := url.Parse(origin)
	if err != nil || parsedOrigin.Scheme != "https" || parsedOrigin.Host == "" || parsedOrigin.User != nil || parsedOrigin.Path != "" || parsedOrigin.RawQuery != "" || parsedOrigin.Fragment != "" {
		return nil, errors.New("ADMIN_ORIGIN must be an https origin without a path")
	}
	return &adminAuth{pool: pool, log: log, username: username, password: password,
		captchaSecret: captchaSecretHex, origin: strings.TrimSuffix(origin, "/"),
		attempts: make(map[string]adminAttempt), replays: make(map[string]time.Time),
		revListeners: make(map[int64]revListener)}, nil
}

func parseArgon2idHash(encoded string) (argonPasswordHash, error) {
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 || parts[0] != "" || parts[1] != "argon2id" || parts[2] != "v=19" {
		return argonPasswordHash{}, errors.New("expected PHC argon2id v=19 string")
	}
	params := make(map[string]uint64, 3)
	for _, field := range strings.Split(parts[3], ",") {
		pair := strings.SplitN(field, "=", 2)
		if len(pair) != 2 {
			return argonPasswordHash{}, errors.New("invalid Argon2id parameters")
		}
		value, err := strconv.ParseUint(pair[1], 10, 32)
		if err != nil {
			return argonPasswordHash{}, errors.New("invalid Argon2id parameters")
		}
		params[pair[0]] = value
	}
	salt, saltErr := base64.RawStdEncoding.DecodeString(parts[4])
	hash, hashErr := base64.RawStdEncoding.DecodeString(parts[5])
	if saltErr != nil || hashErr != nil || len(salt) < 16 || len(salt) > 64 || len(hash) != 32 ||
		params["m"] != 65536 || params["t"] != 3 || params["p"] != 2 {
		return argonPasswordHash{}, errors.New("expected Argon2id parameters m=65536,t=3,p=2 with valid salt and output")
	}
	return argonPasswordHash{memory: uint32(params["m"]), time: uint32(params["t"]), threads: uint8(params["p"]), salt: salt, hash: hash}, nil
}

func makeArgon2idHash(password string) (string, error) {
	if len(password) < 12 || len(password) > 1024 {
		return "", errors.New("password must be 12 to 1024 bytes")
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	const memory, iterations, threads = uint32(64 * 1024), uint32(3), uint8(2)
	derived := argon2.IDKey([]byte(password), salt, iterations, memory, threads, 32)
	return fmt.Sprintf("$argon2id$v=19$m=%d,t=%d,p=%d$%s$%s", memory, iterations, threads,
		base64.RawStdEncoding.EncodeToString(salt), base64.RawStdEncoding.EncodeToString(derived)), nil
}

func (a *adminAuth) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /admin/api/captcha", a.handleCaptcha)
	mux.HandleFunc("POST /admin/api/login", a.handleLogin)
	mux.Handle("GET /admin/api/session", a.requireSession(http.HandlerFunc(a.handleSession)))
	mux.Handle("POST /admin/api/logout", a.requireSession(http.HandlerFunc(a.handleLogout)))
	mux.Handle("GET /admin/api/sessions", a.requireSession(http.HandlerFunc(a.handleListSessions)))
	mux.Handle("POST /admin/api/sessions/revoke", a.requireSession(http.HandlerFunc(a.handleRevokeSession)))
	mux.Handle("POST /admin/api/sessions/revoke-other", a.requireSession(http.HandlerFunc(a.handleRevokeOtherSessions)))
	mux.Handle("POST /admin/api/sessions/revoke-all", a.requireSession(http.HandlerFunc(a.handleRevokeAllSessions)))
	a.dashboardRoutes(mux)
}

func (a *adminAuth) handleCaptcha(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	expires := now.Add(adminCaptchaTTL)
	challenge, err := altcha.CreateChallenge(altcha.CreateChallengeOptions{
		Algorithm: "PBKDF2/SHA-256", Cost: 5000, DeriveKey: altcha.DeriveKeyPBKDF2(),
		ExpiresAt: &expires, HMACSignatureSecret: a.captchaSecret,
		Data: map[string]interface{}{"purpose": "admin-login"},
	})
	if err != nil {
		http.Error(w, "challenge unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(challenge)
}

type adminLoginRequest struct {
	Username string         `json:"username"`
	Password string         `json:"password"`
	Captcha  altcha.Payload `json:"captcha"`
}

func (a *adminAuth) handleLogin(w http.ResponseWriter, r *http.Request) {
	ip := clientIP(r)
	if a.startAttempt(ip, time.Now()) {
		a.audit(r, "rate_limit", "", "login_rate_limited")
		w.Header().Set("Retry-After", "900")
		http.Error(w, "too many attempts", http.StatusTooManyRequests)
		return
	}
	attemptFinished := false
	defer func() {
		if !attemptFinished {
			a.finishAttempt(ip, false)
		}
	}()
	if !a.sameOrigin(r) {
		a.failedLogin(r, "", "login_fail")
		attemptFinished = true
		http.Error(w, "request rejected", http.StatusForbidden)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 16*1024)
	var request adminLoginRequest
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || decoder.Decode(new(any)) != io.EOF || len(request.Password) > 1024 || len(request.Username) > 128 {
		a.failedLogin(r, request.Username, "captcha_fail")
		attemptFinished = true
		http.Error(w, "invalid challenge", http.StatusBadRequest)
		return
	}
	verified := a.verifyCaptcha(request.Captcha)
	if !verified {
		a.failedLogin(r, request.Username, "captcha_fail")
		attemptFinished = true
		http.Error(w, "invalid challenge", http.StatusBadRequest)
		return
	}
	validPassword := argon2.IDKey([]byte(request.Password), a.password.salt, a.password.time,
		a.password.memory, a.password.threads, uint32(len(a.password.hash)))
	usernameOK := subtle.ConstantTimeCompare([]byte(request.Username), []byte(a.username)) == 1
	passwordOK := subtle.ConstantTimeCompare(validPassword, a.password.hash) == 1
	if !usernameOK || !passwordOK {
		a.failedLogin(r, request.Username, "login_fail")
		attemptFinished = true
		http.Error(w, "invalid credentials", http.StatusUnauthorized)
		return
	}
	token := make([]byte, 32)
	if _, err := rand.Read(token); err != nil {
		http.Error(w, "login unavailable", http.StatusInternalServerError)
		return
	}
	tokenText := base64.RawURLEncoding.EncodeToString(token)
	tokenHash := sha256.Sum256(token)
	_, err := a.pool.Exec(r.Context(), `INSERT INTO admin_sessions
		(token_hash, username, ip_address, user_agent, expires_at)
		VALUES ($1,$2,$3,$4,now()+interval '12 hours')`, tokenHash[:], a.username, ip, safeUserAgent(r.UserAgent()))
	if err != nil {
		a.audit(r, "login_fail", request.Username, "session_store_failed")
		http.Error(w, "login unavailable", http.StatusServiceUnavailable)
		return
	}
	a.finishAttempt(ip, false)
	attemptFinished = true
	a.audit(r, "login_ok", a.username, "")
	http.SetCookie(w, &http.Cookie{Name: adminCookieName, Value: tokenText, Path: "/", HttpOnly: true,
		Secure: true, SameSite: http.SameSiteStrictMode, MaxAge: int(adminIdleTTL.Seconds())})
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (a *adminAuth) verifyCaptcha(payload altcha.Payload) bool {
	data := payload.Challenge.Parameters.Data
	if data == nil || data["purpose"] != "admin-login" {
		return false
	}
	result, err := altcha.VerifySolution(altcha.VerifySolutionOptions{Challenge: payload.Challenge,
		Solution: payload.Solution, DeriveKey: altcha.DeriveKeyPBKDF2(), HMACSignatureSecret: a.captchaSecret})
	if err != nil || !result.Verified {
		return false
	}
	now := time.Now()
	key := payload.Challenge.Signature + ":" + payload.Challenge.Parameters.Nonce
	a.mu.Lock()
	defer a.mu.Unlock()
	for replay, expires := range a.replays {
		if !expires.After(now) {
			delete(a.replays, replay)
		}
	}
	if _, exists := a.replays[key]; exists || len(a.replays) >= 10000 {
		return false
	}
	a.replays[key] = now.Add(5 * time.Minute)
	return true
}

func (a *adminAuth) startAttempt(ip string, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.attempts) >= 10000 {
		for k, v := range a.attempts {
			if v.inFlight > 0 {
				continue
			}
			active := false
			for _, f := range v.failures {
				if now.Sub(f) < adminRateWindow {
					active = true
					break
				}
			}
			if !active {
				delete(a.attempts, k)
			}
		}
		if len(a.attempts) >= 10000 {
			if _, exists := a.attempts[ip]; !exists {
				return true
			}
		}
	}
	state := a.attempts[ip]
	failures := state.failures[:0]
	for _, failure := range state.failures {
		if now.Sub(failure) < adminRateWindow {
			failures = append(failures, failure)
		}
	}
	state.failures = failures
	a.attempts[ip] = state
	if len(failures)+state.inFlight >= 5 {
		return true
	}
	state.inFlight++
	a.attempts[ip] = state
	return false
}

func (a *adminAuth) failedLogin(r *http.Request, username, event string) {
	ip := clientIP(r)
	a.finishAttempt(ip, true)
	a.audit(r, event, username, "")
}

func (a *adminAuth) finishAttempt(ip string, failed bool) {
	a.mu.Lock()
	state := a.attempts[ip]
	if state.inFlight > 0 {
		state.inFlight--
	}
	if failed {
		state.failures = append(state.failures, time.Now())
	}
	if len(state.failures) == 0 && state.inFlight == 0 {
		delete(a.attempts, ip)
	} else {
		a.attempts[ip] = state
	}
	a.mu.Unlock()
}

func (a *adminAuth) sameOrigin(r *http.Request) bool {
	return r.Header.Get("Origin") == a.origin
}

func (a *adminAuth) audit(r *http.Request, event, username, detail string) {
	if _, err := a.pool.Exec(r.Context(), `INSERT INTO admin_audit_log
		(event_type, username, ip_address, user_agent, detail) VALUES ($1,$2,$3,$4,$5)`,
		event, nullableString(username), clientIP(r), safeUserAgent(r.UserAgent()), detail); err != nil && a.log != nil {
		a.log.Error("admin audit write failed", "event", event, "err", err)
	}
}

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func safeUserAgent(s string) string {
	if len(s) > 256 {
		return s[:256]
	}
	return s
}

func (a *adminAuth) requireSession(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookie, err := r.Cookie(adminCookieName)
		if err != nil || !a.validSession(r, cookie.Value) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		http.SetCookie(w, &http.Cookie{Name: adminCookieName, Value: cookie.Value, Path: "/", HttpOnly: true,
			Secure: true, SameSite: http.SameSiteStrictMode, MaxAge: int(adminIdleTTL.Seconds())})
		if r.Method != http.MethodGet && !a.sameOrigin(r) {
			http.Error(w, "request rejected", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *adminAuth) validSession(r *http.Request, tokenText string) bool {
	token, err := base64.RawURLEncoding.DecodeString(tokenText)
	if err != nil || len(token) != 32 {
		return false
	}
	hash := sha256.Sum256(token)
	var valid bool
	err = a.pool.QueryRow(r.Context(), `UPDATE admin_sessions
		SET last_seen_at=now(), expires_at=LEAST(now()+interval '12 hours', created_at+interval '24 hours')
		WHERE token_hash=$1 AND expires_at>now() AND created_at>now()-interval '24 hours'
		RETURNING true`, hash[:]).Scan(&valid)
	return err == nil && valid
}

func sessionIDFromHash(hash []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte("admin-session-id:"))
	_, _ = h.Write(hash)
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:16])
}

func currentTokenHash(r *http.Request) ([32]byte, bool) {
	var zero [32]byte
	cookie, err := r.Cookie(adminCookieName)
	if err != nil {
		return zero, false
	}
	token, err := base64.RawURLEncoding.DecodeString(cookie.Value)
	if err != nil || len(token) != 32 {
		return zero, false
	}
	return sha256.Sum256(token), true
}

func (a *adminAuth) checkSessionAlive(ctx context.Context, hash [32]byte) bool {
	if a.pool == nil {
		return false
	}
	var alive bool
	err := a.pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM admin_sessions
		WHERE token_hash=$1 AND expires_at>now() AND created_at>now()-interval '24 hours'
	)`, hash[:]).Scan(&alive)
	return err == nil && alive
}

func (a *adminAuth) registerRevocationListener(hash [32]byte) (int64, <-chan struct{}) {
	ch := make(chan struct{}, 1)
	a.revMu.Lock()
	a.revNextID++
	id := a.revNextID
	if a.revListeners == nil {
		a.revListeners = make(map[int64]revListener)
	}
	a.revListeners[id] = revListener{tokenHash: hash, ch: ch}
	a.revMu.Unlock()
	return id, ch
}

func (a *adminAuth) unregisterRevocationListener(id int64) {
	a.revMu.Lock()
	delete(a.revListeners, id)
	a.revMu.Unlock()
}

func (a *adminAuth) notifyRevoked(targetHash [32]byte, all bool, exceptCurrent bool) {
	a.revMu.Lock()
	defer a.revMu.Unlock()
	for _, listener := range a.revListeners {
		match := bytes.Equal(listener.tokenHash[:], targetHash[:])
		if (all && !exceptCurrent) || (all && exceptCurrent && !match) || (!all && match) {
			select {
			case listener.ch <- struct{}{}:
			default:
			}
		}
	}
}

func (a *adminAuth) handleSession(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	hash, ok := currentTokenHash(r)
	if !ok {
		_, _ = io.WriteString(w, `{"authenticated":true}`)
		return
	}
	var username string
	var createdAt, lastSeenAt, expiresAt time.Time
	err := a.pool.QueryRow(r.Context(), `SELECT username, created_at, last_seen_at, expires_at
		FROM admin_sessions WHERE token_hash=$1`, hash[:]).
		Scan(&username, &createdAt, &lastSeenAt, &expiresAt)
	if err != nil {
		_, _ = io.WriteString(w, `{"authenticated":true}`)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"authenticated":      true,
		"username":           username,
		"current_session_id": sessionIDFromHash(hash[:]),
		"created_at":         createdAt.UTC(),
		"last_seen_at":       lastSeenAt.UTC(),
		"expires_at":         expiresAt.UTC(),
	})
}

func (a *adminAuth) handleLogout(w http.ResponseWriter, r *http.Request) {
	if !a.sameOrigin(r) {
		http.Error(w, "request rejected", http.StatusForbidden)
		return
	}
	if hash, ok := currentTokenHash(r); ok {
		_, _ = a.pool.Exec(r.Context(), `DELETE FROM admin_sessions WHERE token_hash=$1`, hash[:])
		a.notifyRevoked(hash, false, false)
	}
	http.SetCookie(w, &http.Cookie{Name: adminCookieName, Value: "", Path: "/", HttpOnly: true,
		Secure: true, SameSite: http.SameSiteStrictMode, MaxAge: -1})
	a.audit(r, "logout", a.username, "")
	w.WriteHeader(http.StatusNoContent)
}

type adminSessionInfo struct {
	SessionID  string    `json:"session_id"`
	Username   string    `json:"username"`
	IPAddress  string    `json:"ip_address"`
	UserAgent  string    `json:"user_agent"`
	CreatedAt  time.Time `json:"created_at"`
	LastSeenAt time.Time `json:"last_seen_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	Current    bool      `json:"current"`
}

func (a *adminAuth) handleListSessions(w http.ResponseWriter, r *http.Request) {
	currentHash, _ := currentTokenHash(r)
	rows, err := a.pool.Query(r.Context(), `SELECT token_hash, username, host(ip_address), coalesce(user_agent,''), created_at, last_seen_at, expires_at
		FROM admin_sessions
		WHERE expires_at > now() AND created_at > now() - interval '24 hours'
		ORDER BY last_seen_at DESC`)
	if err != nil {
		http.Error(w, "sessions unavailable", http.StatusInternalServerError)
		return
	}
	defer rows.Close()
	sessions := []adminSessionInfo{}
	for rows.Next() {
		var rawHash []byte
		var info adminSessionInfo
		if err := rows.Scan(&rawHash, &info.Username, &info.IPAddress, &info.UserAgent, &info.CreatedAt, &info.LastSeenAt, &info.ExpiresAt); err != nil {
			http.Error(w, "sessions unavailable", http.StatusInternalServerError)
			return
		}
		info.SessionID = sessionIDFromHash(rawHash)
		info.Current = bytes.Equal(rawHash, currentHash[:])
		info.CreatedAt = info.CreatedAt.UTC()
		info.LastSeenAt = info.LastSeenAt.UTC()
		info.ExpiresAt = info.ExpiresAt.UTC()
		sessions = append(sessions, info)
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"sessions": sessions})
}

func (a *adminAuth) handleRevokeSession(w http.ResponseWriter, r *http.Request) {
	if !a.sameOrigin(r) {
		http.Error(w, "request rejected", http.StatusForbidden)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	var req struct {
		SessionID string `json:"session_id"`
	}
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil || decoder.Decode(new(any)) != io.EOF || len(req.SessionID) != 32 {
		http.Error(w, "invalid session id", http.StatusBadRequest)
		return
	}
	rows, err := a.pool.Query(r.Context(), `SELECT token_hash FROM admin_sessions`)
	if err != nil {
		http.Error(w, "revoke unavailable", http.StatusInternalServerError)
		return
	}
	var target []byte
	for rows.Next() {
		var h []byte
		if rows.Scan(&h) == nil && subtle.ConstantTimeCompare([]byte(sessionIDFromHash(h)), []byte(req.SessionID)) == 1 {
			target = append([]byte(nil), h...)
			break
		}
	}
	rows.Close()
	if len(target) == 0 {
		http.Error(w, "session not found", http.StatusNotFound)
		return
	}
	if _, err := a.pool.Exec(r.Context(), `DELETE FROM admin_sessions WHERE token_hash=$1`, target); err != nil {
		http.Error(w, "revoke unavailable", http.StatusInternalServerError)
		return
	}
	var targetArr [32]byte
	copy(targetArr[:], target)
	a.notifyRevoked(targetArr, false, false)
	if cur, ok := currentTokenHash(r); ok && bytes.Equal(cur[:], target) {
		http.SetCookie(w, &http.Cookie{Name: adminCookieName, Value: "", Path: "/", HttpOnly: true,
			Secure: true, SameSite: http.SameSiteStrictMode, MaxAge: -1})
	}
	a.audit(r, "session_revoke", a.username, "session="+req.SessionID)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (a *adminAuth) handleRevokeOtherSessions(w http.ResponseWriter, r *http.Request) {
	if !a.sameOrigin(r) {
		http.Error(w, "request rejected", http.StatusForbidden)
		return
	}
	cur, ok := currentTokenHash(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	tag, err := a.pool.Exec(r.Context(), `DELETE FROM admin_sessions WHERE token_hash <> $1`, cur[:])
	if err != nil {
		http.Error(w, "revoke unavailable", http.StatusInternalServerError)
		return
	}
	a.notifyRevoked(cur, true, true)
	a.audit(r, "sessions_revoke_other", a.username, fmt.Sprintf("revoked=%d", tag.RowsAffected()))
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"revoked": tag.RowsAffected()})
}

func (a *adminAuth) handleRevokeAllSessions(w http.ResponseWriter, r *http.Request) {
	if !a.sameOrigin(r) {
		http.Error(w, "request rejected", http.StatusForbidden)
		return
	}
	tag, err := a.pool.Exec(r.Context(), `DELETE FROM admin_sessions`)
	if err != nil {
		http.Error(w, "revoke unavailable", http.StatusInternalServerError)
		return
	}
	a.notifyRevoked([32]byte{}, true, false)
	http.SetCookie(w, &http.Cookie{Name: adminCookieName, Value: "", Path: "/", HttpOnly: true,
		Secure: true, SameSite: http.SameSiteStrictMode, MaxAge: -1})
	a.audit(r, "sessions_revoke_all", a.username, fmt.Sprintf("revoked=%d", tag.RowsAffected()))
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"revoked": tag.RowsAffected()})
}
