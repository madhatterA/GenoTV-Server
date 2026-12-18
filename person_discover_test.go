package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestDiscoverPersonMembership(t *testing.T) {
	pool := discoverFixture(t)
	ctx := context.Background()
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
 INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,title,tmdb_popularity,discover_score,status,content_class,genres)
 SELECT 'm'||id,'movie',id,'Movie',CASE WHEN id=4 THEN 999 ELSE 1 END,CASE WHEN id=4 THEN 20.0 ELSE 1.0 END,'Released','feature_film', ARRAY[CASE WHEN id=1 THEN 'Action' ELSE 'Drama' END] FROM generate_series(1,26) id;
 INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,title,tmdb_popularity,discover_score,status,content_class) VALUES('tv1','tv',1,'Series',500,15.0,'Ended','scripted_series');
 INSERT INTO catalog.tmdb_authoritative_records(entity_kind,tmdb_id,endpoint,fetched_at,response_sha256,response)
 SELECT media_type,tmdb_id,'detail',now(),repeat('a',64),jsonb_build_object('credits',CASE
 WHEN media_type='tv' THEN '{"cast":[{"id":202}],"crew":[]}'::jsonb
 WHEN tmdb_id=1 THEN '{"cast":[{"id":101},{"id":101}],"crew":[{"id":202}]}'::jsonb
 WHEN tmdb_id=2 THEN '{"cast":[{"id":202}],"crew":[{"id":101}]}'::jsonb
 WHEN tmdb_id=3 THEN '{"cast":[{"id":101},{"id":202}],"crew":[]}'::jsonb
 WHEN tmdb_id=4 THEN '{"cast":[{"id":"101"},{"id":-1},{"id":1.1}],"crew":[]}'::jsonb
 ELSE '{"cast":[{"id":303}],"crew":[]}'::jsonb END)
 FROM public.media_search_catalog;
 `)
	hot := &fakeDiscoverMeili{}
	h := NewCatalogueDiscoverHandler(NewDiscoverHandler(hot, newPostgresDiscoverRepository(pool)))
	get := func(raw string, code int) []int {
		t.Helper()
		r := httptest.NewRequest("GET", "/api/catalogue/discover/movie?"+raw, nil)
		r.SetPathValue("kind", "movie")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != code {
			t.Fatalf("%s: %d %s", raw, w.Code, w.Body.String())
		}
		if code != 200 {
			return nil
		}
		var result struct {
			Results []struct{ ID int }
			Total   int `json:"total_results"`
			Filter  struct {
				ID   int
				Role string
			} `json:"person_filter"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		ids := []int{}
		for _, row := range result.Results {
			ids = append(ids, row.ID)
		}
		t.Logf("%s ids=%v total=%d", r.URL, ids, result.Total)
		if raw != "" && result.Filter.ID == 0 {
			t.Fatal("missing filter confirmation")
		}
		expected := len(ids)
		switch raw {
		case "":
			expected = 26
		case "with_cast=303", "with_cast=303&page=2":
			expected = 22
		}
		if result.Total != expected {
			t.Fatal(result.Total)
		}
		return ids
	}
	get("with_cast=%ZZ", 400)
	get("with_cast=101", 503)
	exec("UPDATE catalog.person_credit_state SET ready=true")
	check := func(raw string, want ...int) {
		t.Helper()
		if got := get(raw, 200); !reflect.DeepEqual(got, append([]int{}, want...)) {
			t.Fatalf("%s: %v want %v", raw, got, want)
		}
	}
	if get("", 200)[0] != 4 {
		t.Fatal("unexpected unfiltered ranking")
	}
	check("with_cast=101", 1, 3)
	check("with_cast=202", 2, 3)
	check("with_crew=101", 2)
	check("with_cast=101&with_genres=28", 1)
	check("with_cast=101&sort_by=vote_average.desc", 1, 3)
	check("with_cast=101&sort_by=primary_release_date.desc", 1, 3)
	check("with_crew=303")
	get("with_cast=999", 503)
	check("with_cast=303", 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 5, 6, 7)
	check("with_cast=303&page=2", 8, 9)
	exec(`UPDATE catalog.tmdb_authoritative_records SET response='{"credits":{"cast":[]}}',fetched_at=now() WHERE entity_kind='movie' AND tmdb_id=1`)
	check("with_cast=101", 1, 3)
	exec(`UPDATE catalog.tmdb_authoritative_records SET response='{"credits":{"cast":[],"crew":[]}}',fetched_at=now() WHERE entity_kind='movie' AND tmdb_id=1`)
	check("with_cast=101", 3)
	exec("DELETE FROM catalog.tmdb_authoritative_records WHERE entity_kind='movie' AND tmdb_id=3")
	check("with_cast=101")
	if hot.calls != 0 {
		t.Fatalf("hot calls: %d", hot.calls)
	}
}

func TestCataloguePersonCreditRoutes(t *testing.T) {
	pool := discoverFixture(t)
	h := newMux(&server{pool: pool, store: newPGStore(pool)})
	get := func(path string, code int) map[string]any {
		t.Helper()
		r := httptest.NewRequest("GET", "/api/catalogue/person/"+path, nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != code {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
		if code != 200 {
			return nil
		}
		var result map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	get("101/combined_credits", 503)
	if _, err := pool.Exec(context.Background(), `
 UPDATE catalog.person_credit_state SET ready=true;
 INSERT INTO public.media_search_catalog(media_uid,media_type,tmdb_id,title,genres)
 VALUES('m1','movie',1,'Movie','{Action}'),('tv1','tv',1,'Series','{Drama}');
 INSERT INTO catalog.tmdb_authoritative_records(entity_kind,tmdb_id,endpoint,fetched_at,response_sha256,response)
 VALUES ('movie',1,'detail',now(),repeat('a',64),'{"credits":{"cast":[{"id":101},{"id":202}],"crew":[]}}'),
 ('tv',1,'detail',now(),repeat('b',64),'{"credits":{"cast":[{"id":101},{"id":303}],"crew":[{"id":202}]}}');
 `); err != nil {
		t.Fatal(err)
	}
	get("0/tv_credits", 400)
	get("101/tv_credits?extra=1", 400)
	get("999/tv_credits", 503)
	for person, count := range map[string]int{"101": 2, "202": 1, "303": 1} {
		result := get(person+"/combined_credits?language=en-US", 200)
		if len(result["cast"].([]any)) != count {
			t.Fatal(result)
		}
	}
	result := get("202/tv_credits", 200)
	if result["id"] != float64(202) || len(result["cast"].([]any)) != 0 || result["crew"].([]any)[0].(map[string]any)["name"] != "Series" {
		t.Fatal(result)
	}
}
