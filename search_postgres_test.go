package main

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
)

func TestBoundedSearchLimit(t *testing.T) {
	for _, tc := range []struct{ value, fallback, want int }{
		{0, 12, 12}, {-1, 5, 5}, {1, 5, 1}, {50, 5, 50}, {51, 5, 50},
	} {
		if got := boundedSearchLimit(tc.value, tc.fallback); got != tc.want {
			t.Errorf("boundedSearchLimit(%d, %d) = %d, want %d", tc.value, tc.fallback, got, tc.want)
		}
	}
}

func TestNullableSearchType(t *testing.T) {
	if nullableSearchType("") != nil || nullableSearchType("movie") != "movie" {
		t.Fatal("search type should be nil only for an unfiltered search")
	}
}

func TestScanMediaHitsIncludesTypedIMDbProjectionRating(t *testing.T) {
	imdbRating := float64(8.8)
	tmdbRating := float64(8.403)
	consensus := float64(8.55)
	rtScore := 89
	metaScore := 82
	year := 1994
	imdbID := "tt0108778"
	origLang := "en"
	rows := &fakeMediaSearchRows{records: []fakeMediaSearchRow{
		{
			id: "tv_1668", mediaType: "tv", tmdbID: 1668, imdbID: &imdbID, title: "Friends",
			year: &year, score: 1, imdbRating: &imdbRating, tmdbRating: &tmdbRating,
			genres: []string{"Comedy"}, originalLanguage: &origLang,
			rtScore: &rtScore, metaScore: &metaScore, consensusScore: &consensus,
		},
		{id: "movie_1823798", mediaType: "movie", tmdbID: 1823798, title: "Friends", year: &year, score: 1},
	}}
	hits, err := scanMediaHits(rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || hits[0].IMDBRating != 8.8 || hits[0].TMDBRating != 8.403 || hits[1].IMDBRating != 0 || hits[1].TMDBRating != 0 {
		t.Fatalf("typed ratings = %#v", hits)
	}
	body, err := json.Marshal(hits)
	if err != nil {
		t.Fatal(err)
	}
	var payload []map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	if payload[0]["imdb_rating"] != 8.8 || payload[0]["tmdb_rating"] != 8.403 || payload[0]["original_language"] != "en" || payload[0]["rt_score"] != float64(89) || payload[0]["meta_score"] != float64(82) || payload[0]["consensus_quality_score"] != 8.55 {
		t.Fatalf("TV cold search hit missing projection fields: %s", body)
	}
	if genres, ok := payload[0]["genres"].([]any); !ok || len(genres) != 1 || genres[0] != "Comedy" {
		t.Fatalf("TV cold search hit missing genres: %s", body)
	}
	if _, exists := payload[1]["imdb_rating"]; exists {
		t.Fatalf("unrated movie search hit has IMDb rating: %s", body)
	}
	if _, exists := payload[1]["tmdb_rating"]; exists {
		t.Fatalf("unrated movie search hit has TMDB rating: %s", body)
	}
}

type fakeMediaSearchRow struct {
	id, mediaType, title string
	tmdbID               int64
	imdbID, posterPath   *string
	year                 *int
	score                float64
	imdbRating           *float64
	genres               []string
	originalLanguage     *string
	rtScore, metaScore   *int
	tmdbRating           *float64
	consensusScore       *float64
}

type fakeMediaSearchRows struct {
	records []fakeMediaSearchRow
	index   int
}

func (r *fakeMediaSearchRows) Next() bool {
	if r.index >= len(r.records) {
		return false
	}
	r.index++
	return true
}

func (r *fakeMediaSearchRows) Scan(dest ...any) error {
	if len(dest) != 15 {
		return fmt.Errorf("scan got %d destinations, want 15", len(dest))
	}
	row := r.records[r.index-1]
	*dest[0].(*string) = row.id
	*dest[1].(*string) = row.mediaType
	*dest[2].(*int64) = row.tmdbID
	*dest[3].(**string) = row.imdbID
	*dest[4].(*string) = row.title
	*dest[5].(**int) = row.year
	*dest[6].(**string) = row.posterPath
	*dest[7].(*float64) = row.score
	*dest[8].(**float64) = row.imdbRating
	*dest[9].(*[]string) = row.genres
	*dest[10].(*string) = derefString(row.originalLanguage)
	*dest[11].(**int) = row.rtScore
	*dest[12].(**int) = row.metaScore
	*dest[13].(**float64) = row.tmdbRating
	*dest[14].(**float64) = row.consensusScore
	return nil
}

func derefString(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

func (*fakeMediaSearchRows) Err() error { return nil }

func TestPostgresColdSearchReturnsTMDBRatingGenresAndTypedIDs(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `
	CREATE TABLE public.media_search_catalog (
		media_uid text PRIMARY KEY,
		media_type text NOT NULL,
		tmdb_id integer NOT NULL,
		imdb_id text,
		title text NOT NULL,
		release_year smallint,
		poster_path text,
		genres text[] NOT NULL DEFAULT '{}',
		original_language text,
		imdb_rating real,
		rt_score smallint,
		meta_score smallint,
		tmdb_rating real,
		consensus_quality_score real,
		search_rank_score real NOT NULL DEFAULT 0
	);
	CREATE OR REPLACE FUNCTION public.search_media_catalog_typed(
		p_query text, p_year smallint DEFAULT NULL, p_media_type text DEFAULT NULL, p_limit integer DEFAULT 20
	) RETURNS TABLE (
		media_uid text, media_type text, tmdb_id integer, imdb_id text, title text,
		release_year smallint, poster_path text, search_rank_score real
	) LANGUAGE sql STABLE AS $$
		SELECT m.media_uid, m.media_type, m.tmdb_id, COALESCE(m.imdb_id,''), m.title, COALESCE(m.release_year,0::smallint), COALESCE(m.poster_path,''), m.search_rank_score
		FROM public.media_search_catalog m
		WHERE (p_media_type IS NULL OR m.media_type = p_media_type)
		  AND lower(m.title) LIKE '%' || lower(p_query) || '%'
		ORDER BY m.search_rank_score DESC, m.media_uid
		LIMIT p_limit;
	$$;
	INSERT INTO public.media_search_catalog
		(media_uid, media_type, tmdb_id, imdb_id, title, release_year, poster_path, genres, original_language, imdb_rating, rt_score, meta_score, tmdb_rating, consensus_quality_score, search_rank_score)
	VALUES
		('tv_1668', 'tv', 1668, 'tt0108778', 'Friends', 1994, '/f.jpg', '{Comedy}', 'en', 8.8, NULL, NULL, 8.403, 8.5, 95),
		('movie_1668', 'movie', 1668, NULL, 'Shared ID Film', 2020, '/m.jpg', '{Drama}', 'fr', NULL, 75, 70, 7.25, 7.4, 10);
	`)
	if err != nil {
		t.Fatal(err)
	}
	repo := newPostgresSearchRepository(pool)

	// 1. Cold IMDb ID lookup returns tmdb_rating 8.403 alongside imdb_rating 8.8 and genres.
	byIMDb, err := repo.LookupID(ctx, SearchID{Kind: SearchIDIMDb, IMDb: "tt0108778"})
	if err != nil || len(byIMDb) != 1 || byIMDb[0].TMDBRating != 8.403 || byIMDb[0].IMDBRating != 8.8 || byIMDb[0].OriginalLanguage != "en" || len(byIMDb[0].Genres) != 1 || byIMDb[0].Genres[0] != "Comedy" {
		t.Fatalf("LookupID(tt0108778) = %#v, err=%v", byIMDb, err)
	}

	// 2. Typed TMDB ID lookup isolates tv:1668 without returning movie:1668.
	byTypedTMDB, err := repo.LookupID(ctx, SearchID{Kind: SearchIDTMDB, MediaType: "tv", TMDB: 1668})
	if err != nil || len(byTypedTMDB) != 1 || byTypedTMDB[0].ID != "tv_1668" {
		t.Fatalf("LookupID(tmdb:tv:1668) = %#v, err=%v", byTypedTMDB, err)
	}

	// 3. Cold text search returns tmdb_rating and genres.
	byText, err := repo.SearchMedia(ctx, SearchSpec{Query: "Shared ID Film", Type: SearchTypeMovie, Limit: 10})
	if err != nil || len(byText) != 1 || byText[0].TMDBRating != 7.25 || byText[0].RTScore != 75 || byText[0].MetaScore != 70 || len(byText[0].Genres) != 1 || byText[0].Genres[0] != "Drama" {
		t.Fatalf("SearchMedia = %#v, err=%v", byText, err)
	}

	// 4. A canceled context on first SearchMedia call never poisons alias-column detection.
	freshRepo := newPostgresSearchRepository(pool)
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := freshRepo.SearchMedia(canceledCtx, SearchSpec{Query: "Friends", Type: SearchTypeAll, Limit: 5}); err == nil {
		t.Fatalf("expected canceled SearchMedia to return context error")
	}
	recovered, err := freshRepo.SearchMedia(ctx, SearchSpec{Query: "Friends", Type: SearchTypeTV, Limit: 5})
	if err != nil || len(recovered) != 1 || recovered[0].ID != "tv_1668" {
		t.Fatalf("expected subsequent SearchMedia after canceled call to succeed, got %#v, err=%v", recovered, err)
	}
}
