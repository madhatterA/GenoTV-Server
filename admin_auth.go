package main

import (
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

type adminAuth struct {
	pool          *pgxpool.Pool
	log           *slog.Logger
	username      string
	password      argonPasswordHash
	captchaSecret string
	origin        string
	mu            sync.Mutex
	attempts      map[string]adminAttempt
	replays       map[string]time.Time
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
		attempts: make(map[string]adminAttempt), replays: make(map[string]time.Time)}, nil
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
		if _, exists := a.attempts[ip]; !exists {
			return true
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

func (a *adminAuth) handleSession(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"authenticated":true}`)
}

func (a *adminAuth) handleLogout(w http.ResponseWriter, r *http.Request) {
	if !a.sameOrigin(r) {
		http.Error(w, "request rejected", http.StatusForbidden)
		return
	}
	cookie, _ := r.Cookie(adminCookieName)
	if cookie != nil {
		if token, err := base64.RawURLEncoding.DecodeString(cookie.Value); err == nil && len(token) == 32 {
			hash := sha256.Sum256(token)
			_, _ = a.pool.Exec(r.Context(), `DELETE FROM admin_sessions WHERE token_hash=$1`, hash[:])
		}
	}
	http.SetCookie(w, &http.Cookie{Name: adminCookieName, Value: "", Path: "/", HttpOnly: true,
		Secure: true, SameSite: http.SameSiteStrictMode, MaxAge: -1})
	a.audit(r, "logout", a.username, "")
	w.WriteHeader(http.StatusNoContent)
}
