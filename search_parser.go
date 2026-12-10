package main

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const maxSearchQueryRunes = 120

var (
	searchIMDbIDRE      = regexp.MustCompile(`(?i)^tt[0-9]{6,10}$`)
	searchTMDBIDRE      = regexp.MustCompile(`(?i)^tmdb:([0-9]+)$`)
	searchTypedTMDBIDRE = regexp.MustCompile(`(?i)^tmdb:(movie|tv):([0-9]+)$`)
	searchYearRE        = regexp.MustCompile(`^(.{2,}?)\s+\(?((?:18[89][0-9]|19[0-9]{2}|20[0-3][0-9]))\)?$`)
)

type SearchIDKind string

const (
	SearchIDNone SearchIDKind = ""
	SearchIDIMDb SearchIDKind = "imdb"
	SearchIDTMDB SearchIDKind = "tmdb"
)

type SearchID struct {
	Kind      SearchIDKind `json:"kind,omitempty"`
	MediaType string       `json:"media_type,omitempty"`
	IMDb      string       `json:"imdb_id,omitempty"`
	TMDB      int64        `json:"tmdb_id,omitempty"`
}

type ParsedSearchQuery struct {
	Raw   string   `json:"raw_q"`
	Query string   `json:"clean_q"`
	Year  int      `json:"year,omitempty"`
	ID    SearchID `json:"id,omitempty"`
}

// ParseSearchQuery normalizes a user query and extracts only unambiguous IDs
// and plausible trailing release years.
func ParseSearchQuery(input string) (ParsedSearchQuery, error) {
	raw := strings.Join(strings.Fields(input), " ")
	if utf8.RuneCountInString(raw) > maxSearchQueryRunes {
		runes := []rune(raw)
		raw = string(runes[:maxSearchQueryRunes])
	}
	parsed := ParsedSearchQuery{Raw: raw, Query: raw}
	if searchIMDbIDRE.MatchString(raw) {
		parsed.ID = SearchID{Kind: SearchIDIMDb, IMDb: strings.ToLower(raw)}
		parsed.Query = ""
		return parsed, nil
	}
	if match := searchTypedTMDBIDRE.FindStringSubmatch(raw); len(match) == 3 {
		id, err := strconv.ParseInt(match[2], 10, 32)
		if err != nil || id < 1 {
			return ParsedSearchQuery{}, fmt.Errorf("invalid TMDB ID")
		}
		parsed.ID = SearchID{Kind: SearchIDTMDB, MediaType: strings.ToLower(match[1]), TMDB: id}
		parsed.Query = ""
		return parsed, nil
	}
	if match := searchTMDBIDRE.FindStringSubmatch(raw); len(match) == 2 {
		id, err := strconv.ParseInt(match[1], 10, 32)
		if err != nil || id < 1 {
			return ParsedSearchQuery{}, fmt.Errorf("invalid TMDB ID")
		}
		parsed.ID = SearchID{Kind: SearchIDTMDB, TMDB: id}
		parsed.Query = ""
		return parsed, nil
	}
	if match := searchYearRE.FindStringSubmatch(raw); len(match) == 3 {
		parsed.Query = strings.TrimSpace(match[1])
		parsed.Year, _ = strconv.Atoi(match[2])
	}
	return parsed, nil
}
