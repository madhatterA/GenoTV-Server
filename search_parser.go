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

// normalizePersianArabic unifies Arabic/Persian character variants (ي/ى -> ی,
// ك -> ک), strips Arabic diacritics/tatweel, turns ZWNJ into space, and maps
// Persian/Arabic-Indic digits to ASCII digits so Meilisearch and Go queries
// match identically without mutating stored canonical display titles.
func normalizePersianArabic(input string) string {
	if input == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(input))
	for _, r := range input {
		switch {
		case r == '\u064a' || r == '\u0649': // Arabic yeh / alef maksura -> Persian yeh
			b.WriteRune('\u06cc')
		case r == '\u0643': // Arabic kaf -> Persian kaf
			b.WriteRune('\u06a9')
		case r == '\u0640': // Tatweel / kashida
			continue
		case r == '\u200c' || r == '\u200d' || r == '\u200e' || r == '\u200f': // ZWNJ / ZWJ / direction marks
			b.WriteByte(' ')
		case (r >= '\u0610' && r <= '\u061a') || (r >= '\u064b' && r <= '\u065f') || r == '\u0670': // Arabic/Persian diacritics
			continue
		case r >= '\u06f0' && r <= '\u06f9': // Extended Arabic-Indic (Persian) digits
			b.WriteByte(byte('0' + (r - '\u06f0')))
		case r >= '\u0660' && r <= '\u0669': // Arabic-Indic digits
			b.WriteByte(byte('0' + (r - '\u0660')))
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// clampUTF8Runes safely truncates input to at most maxRunes valid Unicode runes
// without ever splitting a multibyte UTF-8 sequence.
func clampUTF8Runes(input string, maxRunes int) string {
	if maxRunes <= 0 || input == "" {
		return ""
	}
	clean := strings.ToValidUTF8(input, "")
	if utf8.RuneCountInString(clean) <= maxRunes {
		return clean
	}
	runes := []rune(clean)
	return strings.TrimSpace(string(runes[:maxRunes]))
}

// ParseSearchQuery normalizes a user query (including Persian/Arabic script
// unification and UTF-8 rune-safe clamping) and extracts only unambiguous IDs
// and plausible trailing release years.
func ParseSearchQuery(input string) (ParsedSearchQuery, error) {
	sanitized := normalizePersianArabic(strings.ToValidUTF8(input, ""))
	raw := strings.Join(strings.Fields(sanitized), " ")
	raw = clampUTF8Runes(raw, maxSearchQueryRunes)
	parsed := ParsedSearchQuery{Raw: raw, Query: raw}
	if raw == "" {
		return parsed, nil
	}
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
