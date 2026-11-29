package main

// Plan 7.5: how long a row stays fresh in the database, what the Cloudflare
// edge may keep (s-maxage) and what the app's browser cache may keep
// (max-age). Title freshness comes from the response JSON at write time.

import (
	"encoding/json"
	"strings"
	"time"
)

type ttl struct {
	db, edge, browser time.Duration
}

func classify(path string) (kind string, t ttl) {
	day := 24 * time.Hour
	switch {
	case strings.HasPrefix(path, "trending/"):
		return "list", ttl{12 * time.Hour, 10 * time.Minute, 60 * time.Second}
	case strings.HasPrefix(path, "search/"):
		return "search", ttl{24 * time.Hour, time.Hour, 5 * time.Minute}
	case strings.HasPrefix(path, "discover/"):
		return "discover", ttl{6 * time.Hour, 30 * time.Minute, 60 * time.Second}
	case reListish.MatchString(path):
		return "list", ttl{6 * time.Hour, 30 * time.Minute, 60 * time.Second}
	case reMovie.MatchString(path):
		return "movie", ttl{30 * day, 24 * time.Hour, 10 * time.Minute} // db filled from JSON
	case reTv.MatchString(path):
		return "tv", ttl{30 * day, 24 * time.Hour, 10 * time.Minute} // db filled from JSON
	case reSeason.MatchString(path):
		return "season", ttl{30 * day, 24 * time.Hour, 10 * time.Minute} // db filled from JSON
	case strings.HasPrefix(path, "genre/") || path == "configuration":
		return "misc", ttl{7 * day, 24 * time.Hour, time.Hour}
	case strings.HasPrefix(path, "person/") || strings.HasPrefix(path, "find/"):
		return "person", ttl{30 * day, 24 * time.Hour, 10 * time.Minute}
	}
	return "misc", ttl{30 * day, 24 * time.Hour, 10 * time.Minute}
}

var (
	day = 24 * time.Hour
	// 7.5, title rows by their own dates
	movieFresh = []struct {
		age time.Duration
		f   time.Duration
	}{
		{60 * day, 1 * day},
		{365 * day, 7 * day},
		{1 << 62, 30 * day},
	}
	seasonFreshAiring = 12 * time.Hour
	titleFreshLive    = 1 * day
	titleFreshOld     = 30 * day
)

// titleFresh reads the stored JSON at write time and returns how long the
// row stays fresh (7.5's movie/tv/season rows). j is the decoded response.
func titleFresh(kind string, j map[string]any) time.Duration {
	switch kind {
	case "movie":
		rd := dateValue(j["release_date"])
		if rd.IsZero() {
			return titleFreshLive
		}
		age := time.Since(rd)
		for _, m := range movieFresh {
			if age < m.age {
				return m.f
			}
		}
		return titleFreshOld
	case "tv":
		if j["in_production"] == true || j["status"] == "Returning Series" {
			return titleFreshLive
		}
		return titleFreshOld
	case "season":
		for _, e := range asSlice(j["episodes"]) {
			ad := dateValue(e["air_date"])
			if !ad.IsZero() && absDuration(time.Since(ad)) <= 30*day {
				return seasonFreshAiring
			}
		}
		return titleFreshOld
	}
	return titleFreshOld
}

var notFoundTTL = ttl{24 * time.Hour, time.Hour, 10 * time.Minute}

func dateValue(v any) time.Time {
	s, _ := v.(string)
	if len(s) != 10 {
		return time.Time{}
	}
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return time.Time{}
	}
	return t
}

func asSlice(v any) []map[string]any {
	out := []map[string]any{}
	l, ok := v.([]any)
	if !ok {
		return out
	}
	for _, e := range l {
		if m, ok := e.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

// decodeBody parses a response body once, at write time, for freshness and
// (for title rows) the served-variant logic of 7.11.
func decodeBody(body []byte) map[string]any {
	var j map[string]any
	if err := json.Unmarshal(body, &j); err != nil {
		return nil
	}
	return j
}
