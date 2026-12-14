package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

func (p *postgresDiscoverRepository) requireCredits(ctx context.Context, id int64) error {
	var ready bool
	if err := p.pool.QueryRow(ctx, `SELECT ready AND EXISTS(SELECT 1 FROM catalog.person_credits WHERE person_id=$1)
 FROM catalog.person_credit_state WHERE singleton`, id).Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("person credits unavailable")
	}
	return nil
}

// Combined credits supply role-specific counts. TV credits also carry the
// metadata needed for the client's local filter, ranking and pagination.
func (p *postgresDiscoverRepository) personCredits(tv bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		id, err := strconv.ParseUint(r.PathValue("id"), 10, 63)
		q, qerr := url.ParseQuery(r.URL.RawQuery)
		if err != nil || id == 0 || qerr != nil || len(q) > 1 || (len(q) == 1 && (len(q["language"]) != 1 || q.Get("language") != "en-US")) {
			writeCatalogueError(w, http.StatusBadRequest, "invalid credit request")
			return
		}
		if p == nil {
			writeCatalogueError(w, http.StatusServiceUnavailable, "credits unavailable")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		result, err := p.readCredits(ctx, int64(id), tv)
		if err != nil {
			writeCatalogueError(w, http.StatusServiceUnavailable, "credits unavailable")
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(result)
	}
}

func (p *postgresDiscoverRepository) readCredits(ctx context.Context, id int64, tv bool) (map[string]any, error) {
	release, err := acquireDBSlot(ctx, p.workSem)
	if err != nil {
		return nil, err
	}
	defer release()
	if err := p.requireCredits(ctx, id); err != nil {
		return nil, err
	}
	rows, err := p.pool.Query(ctx, `SELECT pc.role, m.media_type, m.tmdb_id, m.title,
 COALESCE(m.poster_path,''),m.genres,COALESCE(m.tmdb_popularity,0),
 COALESCE(m.tmdb_rating,0),COALESCE(m.tmdb_votes,0),
 COALESCE(to_char(t.release_date,'YYYY-MM-DD'),''),t.origin_countries
 FROM catalog.person_credits pc
 JOIN public.media_search_catalog m ON m.media_type=pc.media_type AND m.tmdb_id=pc.title_id
 LEFT JOIN catalog.titles t ON $2 AND t.kind=pc.media_type AND t.tmdb_id=pc.title_id
 WHERE pc.person_id=$1 AND (NOT $2 OR pc.media_type='tv')
 ORDER BY pc.role,pc.media_type,pc.title_id`, id, tv)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := map[string][]map[string]any{"cast": {}, "crew": {}}
	for rows.Next() {
		var role, kind, title, poster, date string
		var genres, countries []string
		var tid, votes int64
		var popularity, rating float64
		if err := rows.Scan(&role, &kind, &tid, &title, &poster, &genres, &popularity, &rating, &votes, &date, &countries); err != nil {
			return nil, err
		}
		row := map[string]any{"id": tid, "media_type": kind}
		if tv {
			row["name"], row["poster_path"], row["genre_ids"] = title, poster, catalogueGenreIDs(genres, kind)
			row["popularity"], row["vote_average"], row["vote_count"] = popularity, rating, votes
			row["first_air_date"], row["origin_country"] = date, countries
		}
		groups[role] = append(groups[role], row)
	}
	return map[string]any{"id": id, "cast": groups["cast"], "crew": groups["crew"]}, rows.Err()
}
