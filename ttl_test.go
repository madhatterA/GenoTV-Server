package main

import (
	"testing"
	"time"
)

func TestClassify(t *testing.T) {
	d, h, m := 24*time.Hour, time.Hour, time.Minute
	cases := []struct {
		path string
		kind string
		f    ttl
	}{
		// one case per row of the plan's 7.5 table
		{"trending/movie/week", "list", ttl{12 * h, 10 * m, 60 * time.Second}},
		{"movie/popular", "list", ttl{6 * h, 30 * m, 60 * time.Second}},
		{"tv/top_rated", "list", ttl{6 * h, 30 * m, 60 * time.Second}},
		{"discover/movie", "discover", ttl{6 * h, 30 * m, 60 * time.Second}},
		{"search/multi", "search", ttl{24 * h, 1 * h, 5 * m}},
		{"genre/movie/list", "misc", ttl{7 * d, 24 * h, 1 * h}},
		{"configuration", "misc", ttl{7 * d, 24 * h, 1 * h}},
		{"person/287", "person", ttl{30 * d, 24 * h, 10 * m}},
		{"find/tt0137523", "person", ttl{30 * d, 24 * h, 10 * m}},
		{"movie/550", "movie", ttl{30 * d, 24 * h, 10 * m}}, // db filled from JSON
		{"tv/1399", "tv", ttl{30 * d, 24 * h, 10 * m}},
		{"tv/1399/season/1", "season", ttl{30 * d, 24 * h, 10 * m}},
	}
	for _, c := range cases {
		k, f := classify(c.path)
		if k != c.kind || f != c.f {
			t.Errorf("%s: got (%s, %v), want (%s, %v)", c.path, k, f, c.kind, c.f)
		}
	}
}

func Ago(days int) time.Time { return time.Now().AddDate(0, 0, -days) }

func iso(t time.Time) string { return t.Format("2006-01-02") }

func TestTitleFresh(t *testing.T) {
	d := 24 * time.Hour
	if got := titleFresh("movie", map[string]any{"release_date": iso(Ago(10))}); got != 1*d {
		t.Errorf("movie <60 days: %v", got)
	}
	if got := titleFresh("movie", map[string]any{"release_date": iso(Ago(100))}); got != 7*d {
		t.Errorf("movie <1 year: %v", got)
	}
	if got := titleFresh("movie", map[string]any{"release_date": "1999-10-15"}); got != 30*d {
		t.Errorf("old movie: %v", got)
	}
	if got := titleFresh("tv", map[string]any{"status": "Returning Series"}); got != 1*d {
		t.Errorf("returning series: %v", got)
	}
	if got := titleFresh("tv", map[string]any{"status": "Ended", "in_production": false}); got != 30*d {
		t.Errorf("ended series: %v", got)
	}
	airing := map[string]any{"episodes": []any{map[string]any{"air_date": iso(Ago(2))}}}
	if got := titleFresh("season", airing); got != 12*time.Hour {
		t.Errorf("season airing within 30 days: %v", got)
	}
	old := map[string]any{"episodes": []any{map[string]any{"air_date": "2020-01-01"}}}
	if got := titleFresh("season", old); got != 30*d {
		t.Errorf("old season: %v", got)
	}
}

func TestServeTTLForTitles(t *testing.T) {
	day := 24 * time.Hour
	cases := []struct {
		kind    string
		span    time.Duration
		edge    time.Duration
		browser time.Duration
	}{
		{"movie", 1 * day, 6 * time.Hour, 10 * time.Minute},
		{"movie", 7 * day, 12 * time.Hour, 10 * time.Minute},
		{"movie", 30 * day, day, 10 * time.Minute},
		{"tv", 1 * day, 6 * time.Hour, 10 * time.Minute},
		{"tv", 30 * day, day, 10 * time.Minute},
		{"season", 12 * time.Hour, 3 * time.Hour, 10 * time.Minute},
		{"season", 30 * day, day, 10 * time.Minute},
	}
	for _, c := range cases {
		edge, browser := titleServeTTL(c.kind, c.span)
		if edge != c.edge || browser != c.browser {
			t.Errorf("%s span %v: got (%v, %v)", c.kind, c.span, edge, browser)
		}
	}
}
