package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const meiliMaxResponseBytes = 2 << 20

// MeiliHTTPClient is the shared typed caller for Meilisearch search endpoints.
// Its key must be a search-only API key; the master key is never accepted from
// an HTTP header or query parameter.
type MeiliHTTPClient struct {
	baseURL string
	apiKey  string
	http    *http.Client
}

// NewMeiliHTTPClient creates a loopback-only Meilisearch client with the API
// deadline used by interactive search. Discover can reuse the same caller.
func NewMeiliHTTPClient(baseURL, searchKey string) (*MeiliHTTPClient, error) {
	return newMeiliHTTPClientFromConfig(baseURL, searchKey)
}

func newMeiliHTTPClientFromConfig(baseURL, searchKey string) (*MeiliHTTPClient, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || parsed.Scheme != "http" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Path != "" {
		return nil, errors.New("MEILI_URL must be an http loopback origin")
	}
	host, _, err := net.SplitHostPort(parsed.Host)
	if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() {
		return nil, errors.New("MEILI_URL must use a loopback IP address")
	}
	if strings.TrimSpace(searchKey) == "" {
		return nil, errors.New("MEILI_SEARCH_KEY is required when MEILI_URL is set")
	}
	return newMeiliHTTPClient(baseURL, searchKey, &http.Client{Timeout: searchMeiliTimeout}), nil
}

func newMeiliHTTPClientFromEnv() (*MeiliHTTPClient, error) {
	baseURL := strings.TrimSpace(os.Getenv("MEILI_URL"))
	if baseURL == "" {
		// Search was not a startup dependency before Phase 3; leave it disabled
		// until a loopback endpoint and a scoped key are configured together.
		return nil, nil
	}
	return newMeiliHTTPClientFromConfig(baseURL, os.Getenv("MEILI_SEARCH_KEY"))
}

func newMeiliHTTPClient(baseURL, apiKey string, client *http.Client) *MeiliHTTPClient {
	if client == nil {
		client = &http.Client{Timeout: searchMeiliTimeout}
	}
	return &MeiliHTTPClient{baseURL: strings.TrimRight(baseURL, "/"), apiKey: apiKey, http: client}
}

type meiliMultiSearchRequest struct {
	Queries []meiliSearchRequest `json:"queries"`
}

type meiliSearchRequest struct {
	IndexUID              string  `json:"indexUid"`
	Q                     string  `json:"q"`
	Limit                 int     `json:"limit"`
	ShowRankingScore      bool    `json:"showRankingScore,omitempty"`
	RankingScoreThreshold float64 `json:"rankingScoreThreshold,omitempty"`
	Filter                string  `json:"filter,omitempty"`
}

type meiliMultiSearchResponse struct {
	Results []meiliSearchResponse `json:"results"`
}

type meiliSearchResponse struct {
	Hits []meiliHit `json:"hits"`
}

type meiliHit struct {
	ID                    string   `json:"id"`
	TMDBID                int64    `json:"tmdb_id"`
	IMDbID                string   `json:"imdb_id"`
	MediaType             string   `json:"media_type"`
	Title                 string   `json:"title"`
	Name                  string   `json:"name"`
	ReleaseYear           int      `json:"release_year"`
	PosterPath            string   `json:"poster_path"`
	Genres                []string `json:"genres"`
	OriginalLanguage      string   `json:"original_language"`
	IMDbRating            *float64 `json:"imdb_rating"`
	RTScore               *int     `json:"rt_score"`
	MetaScore             *int     `json:"meta_score"`
	TMDBRating            *float64 `json:"tmdb_rating"`
	ConsensusQualityScore *float64 `json:"consensus_quality_score"`
	RankingScore          float64  `json:"_rankingScore"`
}

// MultiSearch performs one authenticated /multi-search request and returns
// hits in the same order as their typed index queries.
func (c *MeiliHTTPClient) MultiSearch(ctx context.Context, queries []MeiliQuery) (MeiliResult, error) {
	if c == nil || c.http == nil || c.baseURL == "" || strings.TrimSpace(c.apiKey) == "" {
		return MeiliResult{}, errors.New("meilisearch unavailable")
	}
	body := meiliMultiSearchRequest{Queries: make([]meiliSearchRequest, 0, len(queries))}
	for _, query := range queries {
		encoded, err := encodeMeiliQuery(query)
		if err != nil {
			return MeiliResult{}, err
		}
		body.Queries = append(body.Queries, encoded)
	}
	if len(body.Queries) == 0 {
		return MeiliResult{}, errors.New("meilisearch query is empty")
	}
	encodedBody, err := json.Marshal(body)
	if err != nil {
		return MeiliResult{}, errors.New("meilisearch request could not be encoded")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/multi-search", bytes.NewReader(encodedBody))
	if err != nil {
		return MeiliResult{}, errors.New("meilisearch request could not be created")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	resp, err := c.http.Do(req)
	if err != nil {
		return MeiliResult{}, errors.New("meilisearch request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return MeiliResult{}, fmt.Errorf("meilisearch returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, meiliMaxResponseBytes+1))
	if err != nil {
		return MeiliResult{}, errors.New("meilisearch response could not be read")
	}
	if len(data) > meiliMaxResponseBytes {
		return MeiliResult{}, errors.New("meilisearch response exceeded size limit")
	}
	var decoded meiliMultiSearchResponse
	if err := json.Unmarshal(data, &decoded); err != nil || len(decoded.Results) != len(queries) {
		return MeiliResult{}, errors.New("meilisearch response was invalid")
	}
	result := MeiliResult{}
	for i, response := range decoded.Results {
		switch queries[i].Target {
		case "media":
			result.Media = mapMeiliHits(response.Hits, false)
		case "people":
			result.People = mapMeiliHits(response.Hits, true)
		}
	}
	return result, nil
}

func encodeMeiliQuery(query MeiliQuery) (meiliSearchRequest, error) {
	if query.Target != "media" && query.Target != "people" {
		return meiliSearchRequest{}, errors.New("unsupported meilisearch index")
	}
	if query.Target == "media" && query.Type != "" && query.Type != SearchTypeAll && query.Type != SearchTypeMovie && query.Type != SearchTypeTV {
		return meiliSearchRequest{}, errors.New("unsupported media type filter")
	}
	if query.Target == "people" && query.Type != "" && query.Type != SearchTypePerson {
		return meiliSearchRequest{}, errors.New("unsupported people type filter")
	}
	if len([]rune(query.Query)) > maxSearchQueryRunes || query.Limit < 1 || query.Limit > searchMaxLimit || query.Year < 0 || query.Year > 2039 || (query.Year > 0 && query.Year < 1880) || query.ScoreThreshold < 0 || query.ScoreThreshold > 1 {
		return meiliSearchRequest{}, errors.New("invalid meilisearch query options")
	}
	filter := ""
	if query.Target == "media" {
		parts := make([]string, 0, 2)
		if query.Type != "" {
			parts = append(parts, `media_type = "`+string(query.Type)+`"`)
		}
		if query.Year > 0 {
			parts = append(parts, fmt.Sprintf("release_year = %d", query.Year))
		}
		filter = strings.Join(parts, " AND ")
	}
	return meiliSearchRequest{
		IndexUID: query.Target, Q: query.Query, Limit: query.Limit, ShowRankingScore: query.ShowScore,
		RankingScoreThreshold: query.ScoreThreshold, Filter: filter,
	}, nil
}

func mapMeiliHits(hits []meiliHit, people bool) []SearchHit {
	result := make([]SearchHit, 0, len(hits))
	for _, hit := range hits {
		mapped := SearchHit{ID: hit.ID, Score: hit.RankingScore, Tier: "hot"}
		if people {
			mapped.Kind = "person"
			mapped.Title = hit.Name
			mapped.IMDbID = hit.ID // Phase 2 uses IMDb's nm... person ID as document id.
		} else {
			mapped.Kind = "media"
			mapped.TMDBID = hit.TMDBID
			mapped.IMDbID = hit.IMDbID
			mapped.MediaType = hit.MediaType
			mapped.Title = hit.Title
			mapped.ReleaseYear = hit.ReleaseYear
			mapped.PosterPath = hit.PosterPath
			mapped.Genres = append([]string(nil), hit.Genres...)
			mapped.OriginalLanguage = hit.OriginalLanguage
			mapped.IMDBRating = float64Value(hit.IMDbRating)
			mapped.RTScore = intValue(hit.RTScore)
			mapped.MetaScore = intValue(hit.MetaScore)
			mapped.TMDBRating = float64Value(hit.TMDBRating)
			mapped.ConsensusQualityScore = float64Value(hit.ConsensusQualityScore)
		}
		result = append(result, mapped)
	}
	return result
}

func float64Value(value *float64) float64 {
	if value == nil {
		return 0
	}
	return *value
}

func intValue(value *int) int {
	if value == nil {
		return 0
	}
	return *value
}

// coldSearchRateGate limits Cold-tier work to five requests per client in a
// one-second window and caps its per-client bookkeeping.
type coldSearchRateGate struct {
	mu        sync.Mutex
	clients   map[string]coldSearchClient
	now       func() time.Time
	lastSweep time.Time
}

type coldSearchClient struct {
	window time.Time
	count  int
	seen   time.Time
}

func newColdSearchRateGate() *coldSearchRateGate {
	return &coldSearchRateGate{clients: make(map[string]coldSearchClient), now: time.Now}
}

func (g *coldSearchRateGate) AllowCold(ip string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	if g.lastSweep.IsZero() || now.Sub(g.lastSweep) >= time.Minute {
		for key, client := range g.clients {
			if now.Sub(client.seen) >= 10*time.Minute {
				delete(g.clients, key)
			}
		}
		g.lastSweep = now
	}
	client, ok := g.clients[ip]
	if !ok {
		if len(g.clients) >= 100000 {
			return false
		}
		client = coldSearchClient{window: now, seen: now}
	}
	if now.Sub(client.window) >= time.Second || now.Before(client.window) {
		client.window = now
		client.count = 0
	}
	client.seen = now
	if client.count >= 5 {
		g.clients[ip] = client
		return false
	}
	client.count++
	g.clients[ip] = client
	return true
}
