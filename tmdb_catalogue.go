package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"sync"
	"time"
)

var tmdbIMDbID = regexp.MustCompile(`^tt[0-9]{7,10}$`)
var errTMDBCatalogueReview = fmt.Errorf("catalogue item requires review")

type tmdbCatalogueWork struct {
	kind  string
	id    int
	token string
}

type tmdbCatalogueIdentity struct {
	IMDbID string `json:"imdb_id"`
	TVDBID int    `json:"tvdb_id"`
}

type tmdbCatalogueBody struct {
	ID          int                    `json:"id"`
	IMDbID      string                 `json:"imdb_id"`
	ExternalIDs *tmdbCatalogueIdentity `json:"external_ids"`
	Rating      float64                `json:"vote_average"`
	Votes       int                    `json:"vote_count"`
	Popularity  float64                `json:"popularity"`
}

// scheduleTMDBCatalogue admits a bounded popularity-ordered due page. Typed
// keys preserve movie and TV identities even when their numeric IDs overlap.
func (s *server) scheduleTMDBCatalogue(ctx context.Context) error {
	if !s.tmdbCatalogueEnabled() || s.pool == nil {
		return nil
	}
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass('catalog.titles') IS NOT NULL`).Scan(&exists); err != nil || !exists {
		return err
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO tmdb_catalogue_queue(media_type,tmdb_id,priority,due_at)
SELECT kind,tmdb_id,CASE WHEN imdb_id IS NULL THEN 10 WHEN kind='tv' AND tvdb_id IS NULL THEN 25 ELSE 50 END,now() FROM catalog.titles
WHERE (tmdb_api_fetched_at IS NULL OR tmdb_api_fetched_at<now()-interval '30 days')
AND NOT EXISTS (SELECT 1 FROM tmdb_catalogue_queue q WHERE q.media_type=catalog.titles.kind AND q.tmdb_id=catalog.titles.tmdb_id AND q.status IN ('pending','processing','review'))
ORDER BY CASE WHEN imdb_id IS NULL THEN 10 WHEN kind='tv' AND tvdb_id IS NULL THEN 25 ELSE 50 END,popularity DESC NULLS LAST,kind,tmdb_id LIMIT 100
ON CONFLICT(media_type,tmdb_id) DO UPDATE SET priority=LEAST(tmdb_catalogue_queue.priority,EXCLUDED.priority),status='pending',due_at=now(),updated_at=now(),last_error=NULL
WHERE tmdb_catalogue_queue.status='done' AND tmdb_catalogue_queue.updated_at<now()-interval '30 days'`)
	return err
}

func (s *server) claimTMDBCatalogue(ctx context.Context, limit int) ([]tmdbCatalogueWork, error) {
	rows, err := s.pool.Query(ctx, `WITH picked AS (
 SELECT media_type,tmdb_id FROM tmdb_catalogue_queue
 WHERE (status='pending' AND due_at<=now()) OR (status='processing' AND lease_expires<now())
 ORDER BY due_at + priority*interval '1 minute',priority,due_at,media_type,tmdb_id LIMIT $1 FOR UPDATE SKIP LOCKED
), claimed AS (
 UPDATE tmdb_catalogue_queue q SET status='processing',lease_token=md5(random()::text||clock_timestamp()::text),
 lease_expires=now()+interval '2 minutes',attempts=attempts+1,updated_at=now()
 FROM picked p WHERE q.media_type=p.media_type AND q.tmdb_id=p.tmdb_id
 RETURNING q.media_type,q.tmdb_id,q.lease_token
) SELECT media_type,tmdb_id,lease_token FROM claimed`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var batch []tmdbCatalogueWork
	for rows.Next() {
		var w tmdbCatalogueWork
		if err := rows.Scan(&w.kind, &w.id, &w.token); err != nil {
			return nil, err
		}
		batch = append(batch, w)
	}
	return batch, rows.Err()
}

func (s *server) processTMDBCatalogueBatch(ctx context.Context) {
	if !s.tmdbCatalogueEnabled() || s.pool == nil {
		return
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM tmdb_http_attempt_windows WHERE attempted_at<now()-interval '1 minute'`); err != nil {
		s.log.Warn("tmdb request window prune failed", "err", err)
	}
	if err := s.scheduleTMDBCatalogue(ctx); err != nil {
		s.log.Warn("tmdb catalogue scheduling failed", "err", err)
		return
	}
	batch, err := s.claimTMDBCatalogue(ctx, 20)
	if err != nil {
		s.log.Warn("tmdb catalogue claim failed", "err", err)
		return
	}
	var workers sync.WaitGroup
	for _, work := range batch {
		work := work
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := s.processTMDBCatalogue(ctx, work); err != nil {
				s.deferTMDBCatalogue(ctx, work, err)
			}
		}()
	}
	workers.Wait()
}

func (s *server) processTMDBCatalogue(ctx context.Context, w tmdbCatalogueWork) error {
	if until := time.Unix(0, s.tmdb.cooldownUntil.Load()); until.After(time.Now()) {
		return fmt.Errorf("TMDB shared cooldown active until %s", until.UTC().Format(time.RFC3339))
	}
	var ready bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass('catalog.titles') IS NOT NULL AND to_regclass('catalog.imdb_only_titles') IS NOT NULL AND to_regclass('catalog.ratings') IS NOT NULL AND to_regclass('catalog.alt_titles') IS NOT NULL AND to_regclass('public.media_search_catalog') IS NOT NULL`).Scan(&ready); err != nil || !ready {
		return fmt.Errorf("%w: required catalogue schema is incomplete", errTMDBCatalogueReview)
	}
	path := fmt.Sprintf("%s/%d", w.kind, w.id)
	q := url.Values{"language": {"en-US"}, "append_to_response": {"external_ids,images"}}
	key, err := canonicalKey(path, q)
	if err != nil {
		return err
	}
	res, err := s.fetchSingle(ctx, key, path, q, w.kind, true)
	if err != nil {
		return err
	}
	if res.status != http.StatusOK || !res.fresh.After(time.Now()) {
		return fmt.Errorf("%w: cached TMDB detail is not a fresh successful response", errTMDBCatalogueReview)
	}
	body := gunzipBytes(res.body)
	var details tmdbCatalogueBody
	if err := json.Unmarshal(body, &details); err != nil || details.ID != w.id || details.ExternalIDs == nil {
		return fmt.Errorf("%w: invalid TMDB detail identity", errTMDBCatalogueReview)
	}
	imdb := details.ExternalIDs.IMDbID
	if imdb == "" {
		imdb = details.IMDbID
	}
	if imdb != "" && !tmdbIMDbID.MatchString(imdb) {
		imdb = ""
	}
	candidateIMDb := imdb
	sum := sha256.Sum256(body)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(749381205)`); err != nil {
		return err
	}
	var owned bool
	err = tx.QueryRow(ctx, `SELECT status='processing' AND lease_token=$3 AND lease_expires>now()
FROM tmdb_catalogue_queue WHERE media_type=$1 AND tmdb_id=$2 FOR UPDATE`, w.kind, w.id, w.token).Scan(&owned)
	if err != nil || !owned {
		return fmt.Errorf("TMDB catalogue lease fence lost")
	}
	var beforeImage []byte
	if err := tx.QueryRow(ctx, `SELECT jsonb_build_object('imdb_id',imdb_id,'imdb_id_source',imdb_id_source,'imdb_verified',imdb_verified,'tvdb_id',tvdb_id,'tmdb_rating',tmdb_rating,'tmdb_votes',tmdb_votes,'popularity',popularity) FROM catalog.titles WHERE kind=$1 AND tmdb_id=$2 FOR UPDATE`, w.kind, w.id).Scan(&beforeImage); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE catalog.titles SET
 tmdb_rating=$3,tmdb_votes=$4,popularity=$5,tmdb_api_fetched_at=now()
 WHERE kind=$1 AND tmdb_id=$2`, w.kind, w.id, details.Rating, details.Votes, details.Popularity)
	if err != nil {
		return err
	}
	if imdb != "" {
		var claimRows int64
		result, updateErr := tx.Exec(ctx, `UPDATE catalog.titles t SET imdb_id=$3,
 imdb_id_source=CASE WHEN t.imdb_id IS NULL THEN 'tmdb_api' ELSE t.imdb_id_source END,
 imdb_verified=CASE WHEN t.imdb_id IS NULL THEN false ELSE t.imdb_verified END
 WHERE t.kind=$1 AND t.tmdb_id=$2 AND (t.imdb_id IS NULL OR t.imdb_id=$3)
 AND NOT EXISTS (SELECT 1 FROM catalog.titles o WHERE o.imdb_id=$3 AND (o.kind<>$1 OR o.tmdb_id<>$2))
 AND NOT EXISTS (SELECT 1 FROM catalog.reviewed_identity_rejections r WHERE r.kind=$1 AND r.tmdb_id=$2 AND r.rejected_imdb_id=$3)
		 AND NOT EXISTS (SELECT 1 FROM catalog.imdb_only_titles a WHERE a.imdb_id=$3 AND (a.kind<>$1 OR ($1='tv' AND a.imdb_type NOT IN ('tvSeries','tvMiniSeries')) OR ($1='movie' AND a.imdb_type NOT IN ('movie','tvMovie'))))`, w.kind, w.id, imdb)
		err = updateErr
		if err != nil {
			return err
		}
		claimRows = result.RowsAffected()
		if claimRows == 0 {
			imdb = ""
		}
	}
	if w.kind == "tv" && details.ExternalIDs.TVDBID > 0 {
		_, err = tx.Exec(ctx, `UPDATE catalog.titles t SET tvdb_id=COALESCE(tvdb_id,$3) WHERE kind=$1 AND tmdb_id=$2
 AND (tvdb_id IS NULL OR tvdb_id=$3) AND NOT EXISTS (SELECT 1 FROM catalog.titles o WHERE o.kind='tv' AND o.tvdb_id=$3 AND o.tmdb_id<>$2)`, w.kind, w.id, details.ExternalIDs.TVDBID)
		if err != nil {
			return err
		}
	}
	var projected bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('public.media_search_catalog') IS NOT NULL`).Scan(&projected); err != nil {
		return err
	}
	if projected {
		var projectionExists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM public.media_search_catalog WHERE media_type=$1 AND tmdb_id=$2)`, w.kind, w.id).Scan(&projectionExists); err != nil {
			return err
		}
		if !projectionExists {
			return fmt.Errorf("%w: search projection row missing", errTMDBCatalogueReview)
		}
		_, updateErr := tx.Exec(ctx, `UPDATE public.media_search_catalog m SET imdb_id=t.imdb_id,imdb_rating=r.imdb_rating,imdb_votes=COALESCE(r.imdb_votes,0),alt_titles=COALESCE(a.titles,'{}'),tmdb_rating=t.tmdb_rating,tmdb_votes=COALESCE(t.tmdb_votes,0),tmdb_popularity=COALESCE(t.popularity,0),updated_at=GREATEST(clock_timestamp(),m.updated_at+interval '1 microsecond') FROM catalog.titles t LEFT JOIN catalog.ratings r ON r.imdb_id=t.imdb_id LEFT JOIN LATERAL (SELECT array_agg(title ORDER BY ordering) titles FROM catalog.alt_titles WHERE imdb_id=t.imdb_id) a ON TRUE WHERE t.kind=$1 AND t.tmdb_id=$2 AND m.media_type=t.kind AND m.tmdb_id=t.tmdb_id AND (m.imdb_id IS DISTINCT FROM t.imdb_id OR m.imdb_rating IS DISTINCT FROM r.imdb_rating OR m.imdb_votes IS DISTINCT FROM COALESCE(r.imdb_votes,0) OR m.alt_titles IS DISTINCT FROM COALESCE(a.titles,'{}') OR m.tmdb_rating IS DISTINCT FROM t.tmdb_rating OR m.tmdb_votes IS DISTINCT FROM COALESCE(t.tmdb_votes,0) OR m.tmdb_popularity IS DISTINCT FROM COALESCE(t.popularity,0))`, w.kind, w.id)
		if updateErr != nil {
			return updateErr
		}
	}
	profileQ := url.Values{"language": {"en-US"}, "append_to_response": {"external_ids,images"}}
	scope, ok := tmdbAuthorityRequestScope(path, profileQ)
	if !ok {
		return fmt.Errorf("invalid TMDB authoritative worker scope")
	}
	if _, err := storeTMDBAuthoritativeResponse(ctx, tx, scope, res.fetchedAt, body); err != nil {
		return err
	}
	if err := queueTMDBRelatedDetails(ctx, tx, scope, body); err != nil {
		return err
	}
	var afterImage []byte
	if err := tx.QueryRow(ctx, `SELECT jsonb_build_object('imdb_id',imdb_id,'imdb_id_source',imdb_id_source,'imdb_verified',imdb_verified,'tvdb_id',tvdb_id,'tmdb_rating',tmdb_rating,'tmdb_votes',tmdb_votes,'popularity',popularity) FROM catalog.titles WHERE kind=$1 AND tmdb_id=$2`, w.kind, w.id).Scan(&afterImage); err != nil {
		return err
	}
	disposition := "observed"
	if candidateIMDb != "" && imdb == "" {
		disposition = "identity_conflict"
	}
	_, err = tx.Exec(ctx, `INSERT INTO tmdb_catalogue_observations(media_type,tmdb_id,imdb_id,tvdb_id,response_hash,disposition,before_image,after_image) VALUES($1,$2,NULLIF($3,''),NULLIF($4,0),$5,$6,$7::jsonb,$8::jsonb)`, w.kind, w.id, candidateIMDb, details.ExternalIDs.TVDBID, hex.EncodeToString(sum[:]), disposition, beforeImage, afterImage)
	if err != nil {
		return err
	}
	ct, err := tx.Exec(ctx, `UPDATE tmdb_catalogue_queue SET status='done',lease_token=NULL,lease_expires=NULL,last_error=NULL,updated_at=now() WHERE media_type=$1 AND tmdb_id=$2 AND status='processing' AND lease_token=$3 AND lease_expires>now()`, w.kind, w.id, w.token)
	if err != nil || ct.RowsAffected() != 1 {
		return fmt.Errorf("TMDB catalogue completion fence lost")
	}
	return tx.Commit(ctx)
}

func (s *server) deferTMDBCatalogue(ctx context.Context, w tmdbCatalogueWork, cause error) {
	if errors.Is(cause, errTMDBCatalogueReview) || isTMDBAuthenticationFailure(cause) {
		_, err := s.pool.Exec(ctx, `UPDATE tmdb_catalogue_queue SET status='review',lease_token=NULL,lease_expires=NULL,last_error=left($4,240),updated_at=now() WHERE media_type=$1 AND tmdb_id=$2 AND status='processing' AND lease_token=$3`, w.kind, w.id, w.token, cause.Error())
		if err != nil {
			s.log.Warn("TMDB catalogue review-state update failed", "err", err)
		}
		return
	}
	_, err := s.pool.Exec(ctx, `UPDATE tmdb_catalogue_queue SET status='pending',lease_token=NULL,lease_expires=NULL,
due_at=now()+LEAST(interval '1 hour',interval '5 seconds'*power(2,LEAST(attempts,9))),last_error=left($4,240),updated_at=now()
WHERE media_type=$1 AND tmdb_id=$2 AND status='processing' AND lease_token=$3`, w.kind, w.id, w.token, cause.Error())
	if err != nil {
		s.log.Warn("tmdb catalogue retry schedule failed", "kind", w.kind, "id", w.id, "err", err)
	}
}
