package main

import (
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
	rating := float64(8.8)
	year := 1994
	imdbID := "tt0108778"
	rows := &fakeMediaSearchRows{records: []fakeMediaSearchRow{
		{id: "tv_1668", mediaType: "tv", tmdbID: 1668, imdbID: &imdbID, title: "Friends", year: &year, score: 1, imdbRating: &rating},
		{id: "movie_1823798", mediaType: "movie", tmdbID: 1823798, title: "Friends", year: &year, score: 1},
	}}
	hits, err := scanMediaHits(rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || hits[0].IMDBRating != 8.8 || hits[1].IMDBRating != 0 {
		t.Fatalf("typed IMDb ratings = %#v", hits)
	}
	body, err := json.Marshal(hits)
	if err != nil {
		t.Fatal(err)
	}
	var payload []map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	if payload[0]["imdb_rating"] != 8.8 {
		t.Fatalf("TV search hit lacks IMDb rating: %s", body)
	}
	if _, exists := payload[1]["imdb_rating"]; exists {
		t.Fatalf("unrated movie search hit has IMDb rating: %s", body)
	}
}

type fakeMediaSearchRow struct {
	id, mediaType, title string
	tmdbID               int64
	imdbID, posterPath   *string
	year                 *int
	score                float64
	imdbRating           *float64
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
	if len(dest) != 9 {
		return fmt.Errorf("scan got %d destinations, want 9", len(dest))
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
	return nil
}

func (*fakeMediaSearchRows) Err() error { return nil }
