package main

import (
	"context"
	"encoding/json"
	"testing"
)

func TestWithCatalogueIMDbRatingKeepsTMDBAndUsesProjectionValue(t *testing.T) {
	rating := 8.8
	body, etag := withCatalogueIMDbRating(gzipBytes([]byte(`{"id":1668,"vote_average":8.444,"imdb_rating":3}`)), &rating)
	var got map[string]any
	if err := json.Unmarshal(gunzipBytes(body), &got); err != nil {
		t.Fatal(err)
	}
	if got["imdb_rating"] != 8.8 || got["vote_average"] != 8.444 || etag == "" {
		t.Fatalf("merged ratings = %v, ETag=%q", got, etag)
	}

	body, clearedETag := withCatalogueIMDbRating(gzipBytes([]byte(`{"id":1823798,"vote_average":7.1,"imdb_rating":8.8}`)), nil)
	got = nil
	if err := json.Unmarshal(gunzipBytes(body), &got); err != nil {
		t.Fatal(err)
	}
	if _, exists := got["imdb_rating"]; exists || got["vote_average"] != 7.1 || clearedETag == "" || clearedETag == etag {
		t.Fatalf("cleared rating = %v, ETag=%q", got, clearedETag)
	}
}

func TestCurrentCatalogueIMDbRatingRequiresMatchingTypedProjection(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS catalog;
		CREATE TABLE catalog.titles(kind text, tmdb_id integer, imdb_id text);
		CREATE TABLE public.media_search_catalog(media_uid text, media_type text, tmdb_id integer, imdb_id text, imdb_rating real);
		INSERT INTO catalog.titles VALUES ('tv',1668,'tt0108778'),('movie',1823798,NULL),('tv',1670,'tt0108779');
		INSERT INTO public.media_search_catalog VALUES
		('tv_1668','tv',1668,'tt0108778',8.8),('movie_1823798','movie',1823798,NULL,NULL),('tv_1670','tv',1670,'ttWRONG',9.1);`)
	if err != nil {
		t.Fatal(err)
	}
	s := &server{pool: pool}
	if got := s.currentCatalogueIMDbRating(ctx, "tv", 1668); got == nil || *got != 8.8 {
		t.Fatalf("TV projection rating = %v, want 8.8", got)
	}
	if got := s.currentCatalogueIMDbRating(ctx, "movie", 1823798); got != nil {
		t.Fatalf("unrated movie projection = %v, want absent", *got)
	}
	if got := s.currentCatalogueIMDbRating(ctx, "tv", 1670); got != nil {
		t.Fatalf("mismatched IMDb projection = %v, want absent", *got)
	}
}
