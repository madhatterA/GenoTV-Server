package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTMDBCatalogueWorkerFetchesFencedAndProjects(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
DROP TABLE IF EXISTS catalog.titles, catalog.ratings, catalog.alt_titles, catalog.reviewed_identity_rejections;
CREATE TABLE catalog.titles(kind text,tmdb_id int,imdb_id text,imdb_id_source text,imdb_verified boolean,tvdb_id int,title text,original_title text,original_language text,release_date date,last_air_date date,year int,runtime int,genres text[],directors text[],cast_names text[],overview text,tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text);
CREATE TABLE catalog.ratings(imdb_id text,imdb_rating real,imdb_votes int);
CREATE TABLE catalog.alt_titles(imdb_id text,title text,ordering int);
CREATE TABLE catalog.reviewed_identity_rejections(kind text,tmdb_id int,rejected_imdb_id text,delta_id text,group_id text,reason text,PRIMARY KEY(kind,tmdb_id,rejected_imdb_id));
CREATE TABLE public.media_search_catalog(media_uid text PRIMARY KEY,media_type text,tmdb_id int,imdb_id text,title text,imdb_rating real,imdb_votes int NOT NULL,alt_titles text[] NOT NULL,tmdb_rating real,tmdb_votes int NOT NULL,tmdb_popularity real NOT NULL,updated_at timestamptz NOT NULL DEFAULT now());
INSERT INTO catalog.titles(kind,tmdb_id,imdb_id,title) VALUES('tv',1668,NULL,'Friends'),('movie',1668,NULL,'Friends'),('tv',1670,'tt0108777','Other');
INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,title,imdb_votes,alt_titles,tmdb_votes,tmdb_popularity) VALUES('tv_1668','tv',1668,'Friends',0,'{}',0,0);
INSERT INTO tmdb_catalogue_queue(media_type,tmdb_id,status,lease_token,lease_expires) VALUES('tv',1668,'processing','worker-1',now()+interval '1 minute');`)
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Query().Get("append_to_response"), "external_ids") || !strings.Contains(r.URL.Query().Get("append_to_response"), "images") {
			t.Errorf("missing complete detail/image profile: %s", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":1668,"name":"Friends","vote_average":8.4,"vote_count":7000,"popularity":40.5,"external_ids":{"imdb_id":"tt0108778","tvdb_id":139}}`))
	}))
	defer upstream.Close()
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")
	s := &server{pool: pool, store: newFakeStore(), tmdb: newTmdbClient("", upstream.URL, discardLogger(), pool), log: discardLogger()}
	if err := s.scheduleTMDBCatalogue(ctx); err != nil {
		t.Fatal(err)
	}
	var queued int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM tmdb_catalogue_queue WHERE tmdb_id=1668`).Scan(&queued); err != nil || queued != 2 {
		t.Fatalf("typed queue rows=%d err=%v", queued, err)
	}
	var tvdbPriority int
	if err := pool.QueryRow(ctx, `SELECT priority FROM tmdb_catalogue_queue WHERE media_type='tv' AND tmdb_id=1670`).Scan(&tvdbPriority); err != nil || tvdbPriority != 25 {
		t.Fatalf("TVDB cohort priority=%d err=%v", tvdbPriority, err)
	}
	if err := s.processTMDBCatalogue(ctx, tmdbCatalogueWork{kind: "tv", id: 1668, token: "worker-1"}); err != nil {
		t.Fatal(err)
	}
	var imdb, source, status string
	var rating float64
	if err := pool.QueryRow(ctx, `SELECT imdb_id,imdb_id_source FROM catalog.titles WHERE kind='tv' AND tmdb_id=1668`).Scan(&imdb, &source); err != nil {
		t.Fatal(err)
	}
	if imdb != "tt0108778" || source != "tmdb_api" {
		t.Fatalf("canonical identity %q/%q", imdb, source)
	}
	if err := pool.QueryRow(ctx, `SELECT tmdb_rating FROM public.media_search_catalog WHERE media_uid='tv_1668'`).Scan(&rating); err != nil {
		t.Fatal(err)
	}
	if math.Abs(rating-8.4) > 0.001 {
		t.Fatalf("projected rating %v", rating)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM tmdb_catalogue_queue WHERE media_type='tv' AND tmdb_id=1668`).Scan(&status); err != nil || status != "done" {
		t.Fatalf("queue status %q err=%v", status, err)
	}
	var durable []byte
	if err := pool.QueryRow(ctx, `SELECT response FROM catalog.tmdb_authoritative_records WHERE entity_kind='tv' AND tmdb_id=1668 AND endpoint='tv' AND scope_key LIKE '%images%'`).Scan(&durable); err != nil {
		t.Fatalf("scheduled worker missed shared authoritative writer: %v", err)
	}
	var document map[string]any
	if err := json.Unmarshal(durable, &document); err != nil || document["external_ids"] == nil || document["name"] != "Friends" {
		t.Fatalf("scheduled durable response=%v err=%v", document, err)
	}
}

func TestTMDBCatalogueScheduleSkipsReviewPage(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
DROP TABLE IF EXISTS catalog.titles, catalog.ratings, catalog.alt_titles, catalog.reviewed_identity_rejections;
CREATE TABLE catalog.titles(kind text,tmdb_id int,imdb_id text,tvdb_id int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
INSERT INTO catalog.titles(kind,tmdb_id,imdb_id,tvdb_id,popularity)
SELECT 'movie',n,NULL,NULL,1000-n FROM generate_series(1,250) AS series(n);
INSERT INTO tmdb_catalogue_queue(media_type,tmdb_id,status)
SELECT 'movie',n,'review' FROM generate_series(1,110) AS series(n);`)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")

	if err := (&server{pool: pool}).scheduleTMDBCatalogue(ctx); err != nil {
		t.Fatal(err)
	}
	var queued, firstID, lastID, review int
	if err := pool.QueryRow(ctx, `SELECT count(*),min(tmdb_id),max(tmdb_id) FROM tmdb_catalogue_queue WHERE status='pending'`).Scan(&queued, &firstID, &lastID); err != nil {
		t.Fatal(err)
	}
	if queued != 100 || firstID != 111 || lastID != 210 {
		t.Fatalf("queued page=%d ids=%d..%d, want 100 ids 111..210 after 110 review rows", queued, firstID, lastID)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM tmdb_catalogue_queue WHERE status='review'`).Scan(&review); err != nil || review != 110 {
		t.Fatalf("review rows=%d err=%v, want all 110 left in review", review, err)
	}
}

func TestTMDBQueueAgesOldLowPriorityWork(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `INSERT INTO tmdb_catalogue_queue(media_type,tmdb_id,priority,due_at) VALUES('movie',1,50,now()-interval '4 hours'),('tv',2,10,now())`)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := (&server{pool: pool}).claimTMDBCatalogue(ctx, 1)
	if err != nil || len(batch) != 1 || batch[0].id != 1 {
		t.Fatalf("aged work selection=%+v err=%v", batch, err)
	}
}

func TestTMDBCooldownIsSharedAcrossClients(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	a := newTmdbClient("", "", discardLogger(), pool)
	b := newTmdbClient("", "", discardLogger(), pool)
	a.coolDown(ctx, time.Second)
	limited, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	if err := b.wait(limited, true); err != context.DeadlineExceeded {
		t.Fatalf("shared cooldown wait error=%v", err)
	}
	var until time.Time
	if err := pool.QueryRow(ctx, `SELECT cooldown_until FROM tmdb_provider_cooldown WHERE singleton=true`).Scan(&until); err != nil || !until.After(time.Now()) {
		t.Fatalf("durable cooldown=%v err=%v", until, err)
	}
}

func TestTMDBPermanentCatalogueFailureMovesToReview(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `INSERT INTO tmdb_catalogue_queue(media_type,tmdb_id,status,lease_token,lease_expires) VALUES('movie',44,'processing','tok',now()+interval '1 minute')`)
	if err != nil {
		t.Fatal(err)
	}
	s := &server{pool: pool, log: discardLogger()}
	s.deferTMDBCatalogue(ctx, tmdbCatalogueWork{kind: "movie", id: 44, token: "tok"}, errTMDBCatalogueReview)
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM tmdb_catalogue_queue WHERE media_type='movie' AND tmdb_id=44`).Scan(&status); err != nil || status != "review" {
		t.Fatalf("status=%q err=%v", status, err)
	}
}

func TestTMDBAttemptWindowIsSharedAcrossClients(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	a := newTmdbClient("", "", discardLogger(), pool)
	b := newTmdbClient("", "", discardLogger(), pool)
	for i := 0; i < 20; i++ {
		client := a
		if i%2 == 1 {
			client = b
		}
		if err := client.reserveSharedAttempt(ctx); err != nil {
			t.Fatalf("attempt %d: %v", i+1, err)
		}
	}
	limited, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	if err := b.reserveSharedAttempt(limited); err != context.DeadlineExceeded {
		t.Fatalf("21st shared attempt error=%v", err)
	}
	var used int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM tmdb_http_attempt_windows WHERE attempted_at>now()-interval '1 second'`).Scan(&used); err != nil || used != 20 {
		t.Fatalf("shared attempts=%d err=%v", used, err)
	}
}

func TestTMDBCombinedCeilingAcrossLiveAndBackground(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var upstreamHits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":1}`))
	}))
	defer upstream.Close()

	live := newTmdbClient("", upstream.URL, discardLogger(), pool)
	worker := newTmdbClient("", upstream.URL, discardLogger(), pool)

	// Run 12 live + 12 background attempts concurrently inside a 900ms window:
	// at most 20 combined actual attempts may pass in any 1s rolling window.
	windowCtx, cancel := context.WithTimeout(ctx, 850*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	var admitted atomic.Int64
	for i := 0; i < 12; i++ {
		wg.Add(2)
		go func(n int) {
			defer wg.Done()
			if err := live.wait(windowCtx, false); err == nil {
				admitted.Add(1)
			}
		}(i)
		go func(n int) {
			defer wg.Done()
			if err := worker.wait(windowCtx, true); err == nil {
				admitted.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if got := admitted.Load(); got > 20 || got < 15 {
		t.Fatalf("combined live+background admissions in 850ms = %d, want <= 20 (and >= 15)", got)
	}
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM tmdb_http_attempt_windows WHERE attempted_at>now()-interval '2 seconds'`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if int64(rows) != admitted.Load() || rows > 20 {
		t.Fatalf("attempt ledger rows=%d admitted=%d (must match and stay <=20)", rows, admitted.Load())
	}
	t.Logf("combined_admitted_in_850ms=%d db_rows=%d", admitted.Load(), rows)
}

func TestTMDBCatalogueReviewPreservationAndGuardedRetry(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
DROP TABLE IF EXISTS catalog.titles, catalog.ratings, catalog.alt_titles, catalog.reviewed_identity_rejections;
CREATE TABLE catalog.titles(kind text,tmdb_id int,imdb_id text,imdb_id_source text,imdb_verified boolean,tvdb_id int,title text,original_title text,original_language text,release_date date,last_air_date date,year int,runtime int,genres text[],directors text[],cast_names text[],overview text,tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text);
CREATE TABLE catalog.ratings(imdb_id text,imdb_rating real,imdb_votes int);
CREATE TABLE catalog.alt_titles(imdb_id text,title text,ordering int);
CREATE TABLE catalog.reviewed_identity_rejections(kind text,tmdb_id int,rejected_imdb_id text,delta_id text,group_id text,reason text,PRIMARY KEY(kind,tmdb_id,rejected_imdb_id));
CREATE TABLE public.media_search_catalog(media_uid text PRIMARY KEY,media_type text,tmdb_id int,imdb_id text,title text,imdb_rating real,imdb_votes int NOT NULL,alt_titles text[] NOT NULL,tmdb_rating real,tmdb_votes int NOT NULL,tmdb_popularity real NOT NULL,updated_at timestamptz NOT NULL DEFAULT now());
INSERT INTO catalog.titles(kind,tmdb_id,title,popularity) VALUES
 ('tv',119161,'Gentlemen Attention Please',100),
 ('movie',101,'Expired 404 A',90),
 ('movie',102,'Expired 404 B',80),
 ('movie',103,'Expired 404 C',70),
 ('movie',104,'Fresh 404 D',60),
 ('movie',105,'Normal Due E',50);
INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,title,imdb_votes,alt_titles,tmdb_votes,tmdb_popularity) VALUES
 ('tv_119161','tv',119161,'Gentlemen Attention Please',0,'{}',0,0),
 ('movie_101','movie',101,'Expired 404 A',0,'{}',0,0),
 ('movie_102','movie',102,'Expired 404 B',0,'{}',0,0),
 ('movie_103','movie',103,'Expired 404 C',0,'{}',0,0),
 ('movie_104','movie',104,'Fresh 404 D',0,'{}',0,0),
 ('movie_105','movie',105,'Normal Due E',0,'{}',0,0);
INSERT INTO responses(key,kind,tmdb_id,status,body,etag,fetched_at,fresh_until) VALUES
 ('tv/119161?append_to_response=external_ids,images&language=en-US','tv',119161,200,decode('1f8b08000000000000ffab56ca4c51b2323434b434b03505003f25870912000000','hex'),'e119161',now()-interval '2 days',now()-interval '1 day'),
 ('movie/101?append_to_response=external_ids,images&language=en-US','movie',101,404,decode('1f8b08000000000000ffabae050043bfa6a302000000','hex'),'e101',now()-interval '2 days',now()-interval '1 hour'),
 ('movie/102?append_to_response=external_ids,images&language=en-US','movie',102,404,decode('1f8b08000000000000ffabae050043bfa6a302000000','hex'),'e102',now()-interval '2 days',now()-interval '2 hours'),
 ('movie/103?append_to_response=external_ids,images&language=en-US','movie',103,404,decode('1f8b08000000000000ffabae050043bfa6a302000000','hex'),'e103',now()-interval '2 days',now()-interval '3 hours'),
 ('movie/104?append_to_response=external_ids,images&language=en-US','movie',104,404,decode('1f8b08000000000000ffabae050043bfa6a302000000','hex'),'e104',now()-interval '1 hour',now()+interval '23 hours');
INSERT INTO tmdb_catalogue_queue(media_type,tmdb_id,status,last_error,updated_at) VALUES
 ('tv',119161,'review','catalogue item requires review: invalid TMDB detail identity',now()-interval '2 days'),
 ('movie',101,'review','catalogue item requires review: cached TMDB detail is not a fresh successful response',now()-interval '2 days'),
 ('movie',102,'review','catalogue item requires review: cached TMDB detail is not a fresh successful response',now()-interval '2 days'),
 ('movie',103,'review','catalogue item requires review: cached TMDB detail is not a fresh successful response',now()-interval '2 days'),
 ('movie',104,'review','catalogue item requires review: cached TMDB detail is not a fresh successful response',now()-interval '1 hour');`)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/movie/101", "/movie/102", "/movie/103":
			w.Header().Set("Content-Type", "application/json")
			id := strings.TrimPrefix(r.URL.Path, "/movie/")
			_, _ = fmt.Fprintf(w, `{"id":%s,"title":"Recovered","vote_average":7.5,"vote_count":120,"popularity":12.3,"external_ids":{"imdb_id":"tt0000%s"}}`, id, id)
		case "/movie/105":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":105,"title":"Due","vote_average":6.0,"vote_count":50,"popularity":5.0,"external_ids":{"imdb_id":"tt0000105"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()

	s := &server{pool: pool, store: newPGStore(pool), tmdb: newTmdbClient("", upstream.URL, discardLogger(), pool), log: discardLogger()}
	// Normal scheduling must leave all 5 review rows untouched and only admit movie 105.
	if err := s.scheduleTMDBCatalogue(ctx); err != nil {
		t.Fatal(err)
	}
	var reviewCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM tmdb_catalogue_queue WHERE status='review'`).Scan(&reviewCount); err != nil || reviewCount != 5 {
		t.Fatalf("review count after schedule=%d err=%v, want 5", reviewCount, err)
	}

	// Bounded (LIMIT 2), timestamp-guarded retry of expired cached-404 review rows only.
	asOf := time.Now().UTC()
	tag, err := pool.Exec(ctx, `WITH cohort AS (
 SELECT q.media_type, q.tmdb_id
 FROM tmdb_catalogue_queue q
 JOIN responses r
   ON r.key = (q.media_type || '/' || q.tmdb_id::text || '?append_to_response=external_ids,images&language=en-US')
 WHERE q.status = 'review'
   AND q.last_error = 'catalogue item requires review: cached TMDB detail is not a fresh successful response'
   AND q.updated_at <= $1
   AND r.status = 404
   AND r.fresh_until <= $1
 ORDER BY r.fresh_until ASC, q.media_type, q.tmdb_id
 LIMIT $2
 FOR UPDATE OF q SKIP LOCKED
)
UPDATE tmdb_catalogue_queue q
SET status='pending', due_at=now(), lease_token=NULL, lease_expires=NULL, last_error=NULL, updated_at=now()
FROM cohort c
WHERE q.media_type=c.media_type AND q.tmdb_id=c.tmdb_id AND q.status='review'`, asOf, 2)
	if err != nil {
		t.Fatal(err)
	}
	if tag.RowsAffected() != 2 {
		t.Fatalf("bounded guarded retry requeued=%d, want 2", tag.RowsAffected())
	}
	// Verify TV 119161, fresh 404 (104), and 1 remaining expired 404 stay in review.
	var tv119161Status, fresh104Status string
	if err := pool.QueryRow(ctx, `SELECT status FROM tmdb_catalogue_queue WHERE media_type='tv' AND tmdb_id=119161`).Scan(&tv119161Status); err != nil || tv119161Status != "review" {
		t.Fatalf("tv/119161 status=%q err=%v, want review preserved", tv119161Status, err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM tmdb_catalogue_queue WHERE media_type='movie' AND tmdb_id=104`).Scan(&fresh104Status); err != nil || fresh104Status != "review" {
		t.Fatalf("fresh 404 movie/104 status=%q err=%v, want review preserved", fresh104Status, err)
	}

	s.processTMDBCatalogueBatch(ctx)
	var doneCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM tmdb_catalogue_queue WHERE status='done'`).Scan(&doneCount); err != nil || doneCount != 3 {
		t.Fatalf("done count after batch=%d err=%v, want 3 (2 retried + 1 due)", doneCount, err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM tmdb_catalogue_queue WHERE media_type='tv' AND tmdb_id=119161`).Scan(&tv119161Status); err != nil || tv119161Status != "review" {
		t.Fatalf("tv/119161 status after batch=%q err=%v, want review preserved", tv119161Status, err)
	}
}

func TestTMDBCatalogueOutOfRangeTVDBIDSafe(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
DROP TABLE IF EXISTS catalog.titles, catalog.ratings, catalog.alt_titles, catalog.reviewed_identity_rejections;
CREATE TABLE catalog.titles(kind text,tmdb_id int,imdb_id text,imdb_id_source text,imdb_verified boolean,tvdb_id int,title text,original_title text,original_language text,release_date date,last_air_date date,year int,runtime int,genres text[],directors text[],cast_names text[],overview text,tmdb_rating real,tmdb_votes int,popularity real,tmdb_api_fetched_at timestamptz,PRIMARY KEY(kind,tmdb_id));
CREATE TABLE catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text);
CREATE TABLE catalog.ratings(imdb_id text,imdb_rating real,imdb_votes int);
CREATE TABLE catalog.alt_titles(imdb_id text,title text,ordering int);
CREATE TABLE catalog.reviewed_identity_rejections(kind text,tmdb_id int,rejected_imdb_id text,delta_id text,group_id text,reason text,PRIMARY KEY(kind,tmdb_id,rejected_imdb_id));
CREATE TABLE public.media_search_catalog(media_uid text PRIMARY KEY,media_type text,tmdb_id int,imdb_id text,title text,imdb_rating real,imdb_votes int NOT NULL,alt_titles text[] NOT NULL,tmdb_rating real,tmdb_votes int NOT NULL,tmdb_popularity real NOT NULL,updated_at timestamptz NOT NULL DEFAULT now());
INSERT INTO catalog.titles(kind,tmdb_id,title) VALUES('tv',247348,'Overflow Show');
INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,title,imdb_votes,alt_titles,tmdb_votes,tmdb_popularity) VALUES('tv_247348','tv',247348,'Overflow Show',0,'{}',0,0);
INSERT INTO tmdb_catalogue_queue(media_type,tmdb_id,status,lease_token,lease_expires) VALUES('tv',247348,'processing','tok-247348',now()+interval '1 minute');`)
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":247348,"name":"Overflow Show","vote_average":7.0,"vote_count":10,"popularity":1.5,"external_ids":{"imdb_id":"tt31000001","tvdb_id":12835200512}}`))
	}))
	defer upstream.Close()
	t.Setenv("TMDB_CATALOGUE_SCHEDULING", "on")
	t.Setenv("TMDB_CATALOGUE_RECONCILIATION", "on")
	t.Setenv("TMDB_CATALOGUE_WRITES", "on")

	s := &server{pool: pool, store: newFakeStore(), tmdb: newTmdbClient("", upstream.URL, discardLogger(), pool), log: discardLogger()}
	if err := s.processTMDBCatalogue(ctx, tmdbCatalogueWork{kind: "tv", id: 247348, token: "tok-247348"}); err != nil {
		t.Fatalf("out-of-range tvdb_id must not fail int4 encode: %v", err)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM tmdb_catalogue_queue WHERE media_type='tv' AND tmdb_id=247348`).Scan(&status); err != nil || status != "done" {
		t.Fatalf("queue status=%q err=%v, want done", status, err)
	}
	var tvdb *int
	var imdb string
	if err := pool.QueryRow(ctx, `SELECT imdb_id, tvdb_id FROM catalog.titles WHERE kind='tv' AND tmdb_id=247348`).Scan(&imdb, &tvdb); err != nil {
		t.Fatal(err)
	}
	if imdb != "tt31000001" || tvdb != nil {
		t.Fatalf("imdb=%q tvdb=%v, want valid imdb claimed and out-of-range tvdb left null", imdb, tvdb)
	}
	var disp string
	if err := pool.QueryRow(ctx, `SELECT disposition FROM catalog.tmdb_identity_claims WHERE entity_kind='tv' AND tmdb_id=247348 AND field_name='tvdb_id'`).Scan(&disp); err != nil || disp != "conflict" {
		t.Fatalf("tvdb_id claim disposition=%q err=%v, want conflict", disp, err)
	}
}
