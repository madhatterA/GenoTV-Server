package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	clickTokenTTL        = 15 * time.Minute
	searchEventQueueSize = 1024
)

var mediaUIDPattern = regexp.MustCompile(`^(movie|tv)_[1-9][0-9]{0,9}$`)

type clickTokenClaims struct {
	QueryID  string `json:"q"`
	ClickID  string `json:"j"`
	MediaUID string `json:"u"`
	Tier     string `json:"t"`
	Expires  int64  `json:"e"`
}

type clickTokenSigner struct{ key []byte }

func newClickTokenSigner(key []byte) *clickTokenSigner {
	return &clickTokenSigner{key: append([]byte(nil), key...)}
}

func (s *clickTokenSigner) issue(queryID, mediaUID, tier string, now time.Time) (string, error) {
	if len(s.key) < 32 || queryID == "" || !mediaUIDPattern.MatchString(mediaUID) || (tier != "hot" && tier != "cold") {
		return "", errors.New("invalid click token claims")
	}
	clickID, err := randomSearchID()
	if err != nil {
		return "", err
	}
	claims := clickTokenClaims{QueryID: queryID, ClickID: clickID, MediaUID: mediaUID, Tier: tier, Expires: now.Add(clickTokenTTL).Unix()}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	encoded := base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, s.key)
	_, _ = mac.Write([]byte(encoded))
	return encoded + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s *clickTokenSigner) verify(token string, now time.Time) (clickTokenClaims, error) {
	var claims clickTokenClaims
	if len(s.key) < 32 || len(token) > 2048 {
		return claims, errors.New("invalid click token")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return claims, errors.New("invalid click token")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return claims, errors.New("invalid click token")
	}
	mac := hmac.New(sha256.New, s.key)
	_, _ = mac.Write([]byte(parts[0]))
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return claims, errors.New("invalid click token")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil || json.Unmarshal(payload, &claims) != nil || claims.Expires <= now.Unix() ||
		claims.Expires > now.Add(clickTokenTTL+time.Minute).Unix() || claims.QueryID == "" || claims.ClickID == "" ||
		!mediaUIDPattern.MatchString(claims.MediaUID) || (claims.Tier != "hot" && claims.Tier != "cold") {
		return clickTokenClaims{}, errors.New("invalid click token")
	}
	return claims, nil
}

func randomSearchID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", id[:]), nil
}

type searchTelemetry struct {
	ID          string
	QueryNorm   string
	Mode        SearchMode
	TierUsed    string
	HotHitCount int
	ResultCount int
	TopScore    *float64
	LatencyMS   int64
}

type lifecycleEvent struct {
	telemetry *searchTelemetry
	click     *clickTokenClaims
}

type searchLifecycle struct {
	pool             *pgxpool.Pool
	log              *slog.Logger
	signer           *clickTokenSigner
	queue            chan lifecycleEvent
	droppedTelemetry atomic.Uint64
}

func newSearchLifecycle(pool *pgxpool.Pool, log *slog.Logger) (*searchLifecycle, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	return &searchLifecycle{pool: pool, log: log, signer: newClickTokenSigner(key), queue: make(chan lifecycleEvent, searchEventQueueSize)}, nil
}

func (l *searchLifecycle) enqueue(event lifecycleEvent) bool {
	if event.telemetry != nil && strings.TrimSpace(event.telemetry.QueryNorm) == "" {
		return false
	}
	select {
	case l.queue <- event:
		return true
	default:
		if event.telemetry != nil {
			l.droppedTelemetry.Add(1)
		}
		return false
	}
}

func (l *searchLifecycle) run(ctx context.Context) {
	purge := time.NewTicker(24 * time.Hour)
	defer purge.Stop()
	stats := time.NewTicker(time.Minute)
	defer stats.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-purge.C:
			writeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_, err := l.pool.Exec(writeCtx, `DELETE FROM public.search_query_log WHERE created_at < now() - interval '30 days'`)
			if err == nil {
				_, err = l.pool.Exec(writeCtx, `DELETE FROM public.search_click_events WHERE created_at < now() - interval '30 days'`)
			}
			cancel()
			if err != nil && l.log != nil {
				l.log.Warn("search telemetry purge failed", "err", err)
			}
		case <-stats.C:
			if dropped := l.droppedTelemetry.Swap(0); dropped > 0 && l.log != nil {
				l.log.Warn("search telemetry events dropped", "count", dropped)
			}
		case event := <-l.queue:
			writeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			var err error
			switch {
			case event.telemetry != nil:
				err = l.recordSearch(writeCtx, *event.telemetry)
			case event.click != nil:
				err = l.recordClick(writeCtx, *event.click)
			}
			cancel()
			if err != nil && l.log != nil {
				l.log.Warn("search lifecycle write failed", "err", err)
			}
		}
	}
}

func (l *searchLifecycle) recordSearch(ctx context.Context, event searchTelemetry) error {
	queryNorm := strings.TrimSpace(event.QueryNorm)
	if queryNorm == "" {
		return nil
	}
	_, err := l.pool.Exec(ctx, `INSERT INTO public.search_query_log
		(search_id, query_norm, mode, tier_used, hot_hit_count, result_count, top_ranking_score, total_latency_ms, clicked_uid)
		SELECT $1,$2,$3,$4,$5,$6,$7,$8,
		       (SELECT media_uid FROM public.search_click_events WHERE search_id=$1 ORDER BY created_at LIMIT 1)
		ON CONFLICT (search_id) DO NOTHING`, event.ID, queryNorm, string(event.Mode), event.TierUsed,
		event.HotHitCount, event.ResultCount, event.TopScore, event.LatencyMS)
	return err
}

func (l *searchLifecycle) recordClick(ctx context.Context, event clickTokenClaims) error {
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `INSERT INTO public.search_click_events
		(click_id, search_id, media_uid, tier, token_expires_at)
		VALUES ($1,$2,$3,$4,to_timestamp($5)) ON CONFLICT (click_id) DO NOTHING`,
		event.ClickID, event.QueryID, event.MediaUID, event.Tier, event.Expires)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	updated, err := tx.Exec(ctx, `UPDATE public.media_search_catalog
		SET local_click_count = local_click_count + 1,
		    last_clicked_at = now(),
		    promotion_pending = CASE WHEN in_hot_index = FALSE THEN TRUE ELSE promotion_pending END
		WHERE media_uid = $1`, event.MediaUID)
	if err != nil {
		return err
	}
	if updated.RowsAffected() == 0 {
		return errors.New("search click target missing")
	}
	if _, err := tx.Exec(ctx, `UPDATE public.search_query_log SET clicked_uid=$2 WHERE search_id=$1`, event.QueryID, event.MediaUID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (l *searchLifecycle) handleClick(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		searchError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	var request struct {
		Token string `json:"token"`
	}
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		searchError(w, http.StatusBadRequest, "invalid click request")
		return
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		searchError(w, http.StatusBadRequest, "invalid click request")
		return
	}
	claims, err := l.signer.verify(request.Token, time.Now())
	if err != nil {
		searchError(w, http.StatusBadRequest, "invalid click token")
		return
	}
	if !l.enqueue(lifecycleEvent{click: &claims}) {
		searchError(w, http.StatusServiceUnavailable, "click queue unavailable")
		return
	}
	w.WriteHeader(http.StatusAccepted)
}
