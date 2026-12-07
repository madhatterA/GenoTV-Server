package main

// Plan 7.1-7.3: which requests are allowed at all, which settings they may
// carry, and the one canonical key every request collapses into. The test
// suite reads allowedSettings as the single list and cross-checks it against
// the app's tmdb_client.dart.

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/text/unicode/norm"
)

var errBadPath = errors.New("path not allowed")
var errBadSetting = errors.New("setting not allowed")
var errBadQuery = errors.New("query not allowed")

// 7.1: allow-listed prefixes only; anything else under /3/ is a 404.
var pathOK = regexp.MustCompile(`^(configuration$|movie/|tv/|search/|discover/|trending/|genre/|person/|find/)`)

// 7.2: the settings a request may carry, with each one's allowed shape.
// `query` is handled separately (its cleaned form must be 1-100 characters).
// `api_key` is accepted and ignored so old app builds keep working.
var allowedSettings = map[string]*regexp.Regexp{
	"external_source":          regexp.MustCompile(`^imdb_id$`),
	"language":                 regexp.MustCompile(`^[a-z]{2}-[A-Z]{2}$`),
	"page":                     regexp.MustCompile(`^([1-9]|[1-9][0-9]|[1-4][0-9]{2}|500)$`),
	"include_adult":            regexp.MustCompile(`^false$`),
	"append_to_response":       regexp.MustCompile(`^(external_ids|credits|keywords|images)(,(external_ids|credits|keywords|images)){0,3}$`),
	"include_image_language":   regexp.MustCompile(`^(null|[a-z]{2})(,(null|[a-z]{2}))*$`),
	"with_genres":              regexp.MustCompile(`^\d+([,|]\d+)*$`),
	"with_keywords":            regexp.MustCompile(`^\d+([,|]\d+)*$`),
	"with_origin_country":      regexp.MustCompile(`^[A-Z]{2}$`),
	"with_production_country":  regexp.MustCompile(`^[A-Z]{2}$`),
	"with_cast":                regexp.MustCompile(`^\d+$`),
	"with_crew":                regexp.MustCompile(`^\d+$`),
	"primary_release_date.gte": regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`),
	"primary_release_date.lte": regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`),
	"first_air_date.gte":       regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`),
	"first_air_date.lte":       regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`),
	"release_date.lte":         regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`),
	"with_release_type":        regexp.MustCompile(`^\d+(\|\d+)*$`),
	"sort_by":                  regexp.MustCompile(`^(popularity|vote_average|primary_release_date|first_air_date)\.desc$|^(title|name)\.asc$`),
	"vote_count.gte":           regexp.MustCompile(`^([1-9]\d{0,3}|0|10000)$`),
	"api_key":                  regexp.MustCompile(`.*`),
}

// AllowedSettingNames exists for the app-compatibility test (7.12). `query`
// is allowed too, with its own cleaned 1-100 character shape (7.2).
func AllowedSettingNames() []string {
	names := make([]string, 0, len(allowedSettings)+1)
	for k := range allowedSettings {
		names = append(names, k)
	}
	names = append(names, "query")
	sort.Strings(names)
	return names
}

// CleanQuery is the 7.3 search text clean-up, applied to `query` before the
// key is made AND before TMDB is asked: Unicode NFC, Arabic ي/ك/ة -> Persian
// ی/ک/ه, zero-width joiner and tatweel removed, lowercased, trimmed, spaces
// collapsed.
func CleanQuery(s string) string {
	s = norm.NFC.String(s)
	s = strings.ReplaceAll(s, "ي", "ی")
	s = strings.ReplaceAll(s, "ك", "ک")
	s = strings.ReplaceAll(s, "ة", "ه")
	s = strings.ReplaceAll(s, "‍", "")
	s = strings.ReplaceAll(s, "ـ", "")
	s = strings.ToLower(strings.TrimSpace(s))
	return collapseSpaces.ReplaceAllString(s, " ")
}

var collapseSpaces = regexp.MustCompile(` +`)

// canonicalKey: path + sorted settings, api_key dropped, empty values
// dropped, language defaulting to en-US. Max 512 bytes.
func canonicalKey(path string, q url.Values) (string, error) {
	parts := make([]string, 0, len(q))
	if err := validateFindRoute(path, q); err != nil {
		return "", err
	}
	for k, vs := range q {
		if k == "api_key" || len(vs) == 0 || vs[0] == "" {
			continue
		}
		v := vs[0]
		if k == "query" {
			v = CleanQuery(v)
		}
		parts = append(parts, k+"="+v)
	}
	if q.Get("language") == "" {
		parts = append(parts, "language=en-US")
	}
	sort.Strings(parts)
	key := path + "?" + strings.Join(parts, "&")
	if len(key) > 512 {
		key = key[:512]
	}
	return key, nil
}

// validateSettings refuses anything outside 7.1/7.2 with the kind of error
// the caller turns into 404 / 400 + no-store. Nothing is stored or fetched.
func validateSettings(path string, q url.Values) error {
	if !pathOK.MatchString(path) {
		return errBadPath
	}
	if err := validateFindRoute(path, q); err != nil {
		return err
	}
	for k, vs := range q {
		if k == "query" {
			if len(vs) != 1 {
				return errBadQuery
			}
			n := len([]rune(CleanQuery(vs[0])))
			if n < 1 || n > 100 {
				return errBadQuery
			}
			continue
		}
		r := allowedSettings[k]
		if r == nil || len(vs) != 1 {
			return errBadSetting
		}
		if !r.MatchString(vs[0]) {
			return fmt.Errorf("%w: %s", errBadSetting, k)
		}
	}
	return nil
}

func validateFindRoute(path string, q url.Values) error {
	if id, isFind := strings.CutPrefix(path, "find/"); isFind {
		if !reImdbID.MatchString(id) {
			return errBadPath
		}
		if q.Get("external_source") != "imdb_id" {
			return errBadSetting
		}
	} else if q.Has("external_source") {
		return errBadSetting
	}
	return nil
}

var (
	reMovie   = regexp.MustCompile(`^movie/(\d+)$`)
	reTv      = regexp.MustCompile(`^tv/(\d+)$`)
	reSeason  = regexp.MustCompile(`^tv/(\d+)/season/(\d+)$`)
	rePerson  = regexp.MustCompile(`^person/(\d+)`)
	reListish = regexp.MustCompile(`^(movie|tv)/(popular|top_rated|now_playing|upcoming|on_the_air|airing_today)$`)
)

// titleInfo reports whether this is a 7.11 title row (one stored copy per
// title per language, full shape, keyed without append_to_response).
func titleInfo(path, language string) (kind string, id int, key string, ok bool) {
	if m := reMovie.FindStringSubmatch(path); m != nil {
		id, _ = strconv.Atoi(m[1])
		return "movie", id, fmt.Sprintf("movie/%d?language=%s", id, language), true
	}
	if m := reTv.FindStringSubmatch(path); m != nil {
		id, _ = strconv.Atoi(m[1])
		return "tv", id, fmt.Sprintf("tv/%d?language=%s", id, language), true
	}
	return "", 0, "", false
}

// pathTmdbID picks the id column value for responses (title, season or person rows).
func pathTmdbID(path string) (kind string, id int) {
	if m := reMovie.FindStringSubmatch(path); m != nil {
		id, _ = strconv.Atoi(m[1])
		return "movie", id
	}
	if m := reTv.FindStringSubmatch(path); m != nil {
		id, _ = strconv.Atoi(m[1])
		return "tv", id
	}
	if m := reSeason.FindStringSubmatch(path); m != nil {
		id, _ = strconv.Atoi(m[1])
		return "season", id
	}
	if m := rePerson.FindStringSubmatch(path); m != nil {
		id, _ = strconv.Atoi(m[1])
		return "person", id
	}
	return "misc", 0
}
