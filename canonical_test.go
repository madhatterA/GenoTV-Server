package main

import (
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
)

const dartClientPath = "../../packages/content_sources/lib/src/tmdb/tmdb_client.dart"

// 7.12: every setting the app's TMDB client sends must pass the server's
// allow list; the list lives in one Go table (allowedSettings) and this test
// reads the Dart source, so a new setting the server would refuse fails here.
func TestAppSettingsAllowed(t *testing.T) {
	set := map[string]bool{}
	for _, n := range AllowedSettingNames() {
		set[n] = true
	}
	src, err := os.ReadFile(dartClientPath)
	if err != nil {
		if !os.IsNotExist(err) {
			t.Fatalf("read tmdb_client.dart: %v", err)
		}
		// Standalone clean-checkout fallback: verify the pinned app setting contract
		// when the monorepo Flutter client tree is outside the server repository.
		standaloneSettings := []string{
			"append_to_response", "first_air_date.gte", "first_air_date.lte",
			"include_adult", "language", "page",
			"primary_release_date.gte", "primary_release_date.lte", "release_date.lte",
			"sort_by", "vote_count.gte",
			"with_cast", "with_crew", "with_genres", "with_keywords",
			"with_origin_country", "with_production_country", "with_release_type",
		}
		for _, k := range standaloneSettings {
			if !set[k] {
				t.Errorf("app sends %q; the server would refuse it", k)
			}
		}
		return
	}
	settingKey := regexp.MustCompile(`'([a-z_]+(?:\.(?:gte|lte))?)':`)
	searchSettings := map[string]bool{
		"q": true, "mode": true, "type": true, "limit": true,
		"include_cold": true, "include_adult": true, "include_softcore": true,
	}
	remaining := string(src)
	const searchCall = "_get('/api/search', {"
	searchCount := 0
	for {
		prefix, rest, found := strings.Cut(remaining, searchCall)
		if !found {
			break
		}
		searchArgs, suffix, closed := strings.Cut(rest, "}")
		if !closed {
			t.Fatal("unterminated GenoMeta search arguments block")
		}
		searchCount++
		for _, match := range settingKey.FindAllStringSubmatch(searchArgs, -1) {
			if !searchSettings[match[1]] {
				t.Errorf("app search sends unsupported setting %q", match[1])
			}
		}
		remaining = prefix + suffix
	}
	if searchCount == 0 {
		t.Fatal("could not locate the GenoMeta search arguments")
	}
	// Strip first-party /api/title/{kind}/{id} aggregate calls and validate their params.
	titleCallRe := regexp.MustCompile(`_get\('/api/title/(?:movie|tv)/\$id',\s*\{([^}]*)\}\)`)
	titleAggregateSettings := map[string]bool{"lang": true}
	for _, m := range titleCallRe.FindAllStringSubmatch(remaining, -1) {
		for _, km := range settingKey.FindAllStringSubmatch(m[1], -1) {
			if !titleAggregateSettings[km[1]] {
				t.Errorf("app title aggregate sends unsupported setting %q", km[1])
			}
		}
	}
	catalogueSource := titleCallRe.ReplaceAllString(remaining, "")
	// `'$date.gte': ...` interpolates to primary_release_date/first_air_date.
	dateRe := regexp.MustCompile(`'\$date\.(gte|lte)':`)
	// `crew ? 'with_crew' : 'with_cast':` — the ternary key needs its own scan.
	withRe := regexp.MustCompile(`'(with_[a-z_]+)'`)
	seen := map[string]bool{}
	for _, m := range settingKey.FindAllStringSubmatch(catalogueSource, -1) {
		seen[m[1]] = true
	}
	for _, m := range dateRe.FindAllStringSubmatch(catalogueSource, -1) {
		seen["primary_release_date."+m[1]] = true
		seen["first_air_date."+m[1]] = true
	}
	for _, m := range withRe.FindAllStringSubmatch(catalogueSource, -1) {
		seen[m[1]] = true
	}
	// App-local row field, merged into a local map, never sent to _get.
	delete(seen, "origin_country")
	// These settings belong to the strict catalogue Discover translator (/3/discover/{kind}),
	// not the global /3 TMDB proxy gate; verify the Discover translator accepts each of them.
	discoverOnly := map[string]string{
		"keyword_name":     "greek mythology",
		"content_class":    "short_film",
		"released":         "false",
		"tag":              "time travel",
		"include_softcore": "false",
	}
	for k, sample := range discoverOnly {
		delete(seen, k)
		if _, err := translateCatalogueDiscoverQuery("movie", url.Values{k: {sample}}); err != nil {
			t.Errorf("catalogue Discover translator refused app setting %q=%q: %v", k, sample, err)
		}
	}
	if len(seen) < 10 {
		t.Fatalf("only %d settings extracted from the Dart file; the test is broken", len(seen))
	}
	for k := range seen {
		if !set[k] {
			t.Errorf("app sends %q; the server would refuse it", k)
		}
	}
}

func TestKeywordNameIsDiscoverScoped(t *testing.T) {
	translated, err := translateCatalogueDiscoverQuery("movie", url.Values{"keyword_name": {" Greek Mythology "}})
	if err != nil {
		t.Fatalf("Discover translator refused keyword_name: %v", err)
	}
	if got := translated.Get("keyword_name"); got != "greek mythology" {
		t.Fatalf("Discover translator returned keyword_name %q", got)
	}
	if err := validateSettings("movie/550", url.Values{"keyword_name": {"greek mythology"}}); err == nil {
		t.Fatal("global /3 settings gate accepted Discover-only keyword_name")
	}
}

func TestValidateRefusals(t *testing.T) {
	ok := url.Values{"language": {"en-US"}, "page": {"1"}}
	if err := validateSettings("movie/550", ok); err != nil {
		t.Fatalf("valid request refused: %v", err)
	}
	bad := []url.Values{
		{"x": {"1"}},                           // unknown setting
		{"page": {"501"}},                      // page > 500
		{"page": {"0"}},                        // page < 1
		{"include_adult": {"true"}},            // only false is allowed
		{"query": {string(make([]byte, 101))}}, // 101 characters
		{"language": {"en-us"}},                // bad case
		{"language": {"en-US", "fa-IR"}},       // repeated setting
		{"sort_by": {"popularity.asc"}},        // not in the allowed sort list
		{"vote_count.gte": {"20000"}},          // > 10000
		{"with_origin_country": {"ir"}},        // lowercase country
	}
	if err := validateSettings("movie/550", url.Values{"append_to_response": {"images,credits"}, "include_image_language": {"en,null"}}); err != nil {
		t.Fatalf("valid image profile refused: %v", err)
	}
	for i, q := range bad {
		if err := validateSettings("movie/550", q); err == nil {
			t.Errorf("case %d accepted a bad request", i)
		}
	}
	if err := validateSettings("t/p/w342/foo.jpg", ok); err != errBadPath {
		t.Errorf("image path under /3/: got %v", err)
	}
	if err := validateSettings("movie/550", url.Values{"query": {"  "}}); err == nil {
		t.Error("query cleaning to empty must be refused")
	}
}

func TestFindByIMDbID(t *testing.T) {
	valid := url.Values{"external_source": {"imdb_id"}}
	if err := validateSettings("find/tt0137523", valid); err != nil {
		t.Fatalf("IMDb lookup refused: %v", err)
	}
	cases := []struct {
		path string
		q    url.Values
	}{
		{"find/tt0137523", nil},
		{"find/tt0137523", url.Values{"external_source": {"tvdb_id"}}},
		{"find/tt0137523", url.Values{"external_source": {"imdb_id", "imdb_id"}}},
		{"find/not-an-imdb-id", valid},
		{"movie/550", valid},
	}
	for _, tc := range cases {
		if err := validateSettings(tc.path, tc.q); err == nil {
			t.Errorf("accepted invalid lookup %s %v", tc.path, tc.q)
		}
	}
}

func TestCanonicalKey(t *testing.T) {
	a, err := canonicalKey("movie/550", url.Values{
		"language": {"en-US"}, "page": {"2"}, "api_key": {"secret"}, "query": {" Inception "},
	})
	if err != nil {
		t.Fatal(err)
	}
	b, err := canonicalKey("movie/550", url.Values{
		"api_key": {"other"}, "page": {"2"}, "language": {"en-US"}, "query": {"inception"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Errorf("same request, two keys:\n%s\n%s", a, b)
	}
	want := "movie/550?language=en-US&page=2&query=inception"
	if a != want {
		t.Errorf("key not canonical: %s", a)
	}
	if got, err := canonicalKey("configuration", url.Values{"api_key": {"x"}}); err != nil || got != "configuration?language=en-US" {
		t.Errorf("language must default to en-US: %s", got)
	}
}

func TestCleanQuery(t *testing.T) {
	same := [][2]string{
		{"Inception", " inception "},
		{"INCEPTION", "inception"},
		{"علي", "علی"},     // Arabic yeh vs Persian yeh
		{"كافيه", "کافیه"}, // Arabic kaf + taa marbuta vs the Persian forms
		{"hi x", "hi   x"},
	}
	for _, p := range same {
		if CleanQuery(p[0]) != CleanQuery(p[1]) {
			t.Errorf("cleanups differ: %q vs %q -> %q vs %q", p[0], p[1], CleanQuery(p[0]), CleanQuery(p[1]))
		}
	}
}

func TestTitleInfo(t *testing.T) {
	if k, id, key, ok := titleInfo("movie/550", "en-US"); !ok || k != "movie" || id != 550 || key != "movie/550?language=en-US" {
		t.Errorf("movie title: %v %v %v %v", k, id, key, ok)
	}
	if _, _, _, ok := titleInfo("tv/1399/season/1", "en-US"); ok {
		t.Error("season must not be a title row")
	}
}
