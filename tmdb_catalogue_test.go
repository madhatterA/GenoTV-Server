package main

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestTMDBCatalogueWorkerFetchesFencedAndProjects(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS catalog.imdb_only_titles(imdb_id text,kind text,imdb_type text);
CREATE TABLE IF NOT EXISTS public.media_search_catalog(media_uid text PRIMARY KEY,media_type text,tmdb_id int,imdb_id text,title text,imdb_rating real,imdb_votes int NOT NULL,alt_titles text[] NOT NULL,tmdb_rating real,tmdb_votes int NOT NULL,tmdb_popularity real NOT NULL,updated_at timestamptz NOT NULL DEFAULT now());
INSERT INTO catalog.titles(kind,tmdb_id,imdb_id,imdb_id_source,imdb_verified,tvdb_id,title,data_source,data_as_of) VALUES('tv',1668,NULL,NULL,false,NULL,'Friends','test',current_date),('movie',1668,NULL,NULL,false,NULL,'Friends','test',current_date),('tv',1670,'tt0108777','test',false,NULL,'Other','test',current_date);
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
