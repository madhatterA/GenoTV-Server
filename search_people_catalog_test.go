package main

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSearchPeopleCatalogExactNameFastPath(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE EXTENSION pg_trgm;
 CREATE SCHEMA IF NOT EXISTS catalog;
 CREATE FUNCTION public.immutable_unaccent(text) RETURNS text
   LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$ SELECT lower($1) $$;
 CREATE TABLE catalog.people (person_id text PRIMARY KEY, name text NOT NULL);
 INSERT INTO catalog.people VALUES
   ('nm-z','Alex Smith'), ('nm-c','Alex Smith'), ('nm-a','Alex Smith'),
   ('nm-b','Alex Smith'), ('nm-prefix','Alex Smith II'),
   ('nm-leo','Leonardo DiCaprio');`)
	if err != nil {
		t.Fatal(err)
	}
	sqlBytes, err := os.ReadFile("../search/phase-3/001_postgres_search.sql")
	sql := string(sqlBytes)
	if err != nil {
		if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		sql = standalonePeopleSearchSQL
	}
	installPeopleSearchSQL(t, pool, sql)

	if got, want := searchPeopleIDs(t, pool, "Alex Smith", 3), []string{"nm-a", "nm-b", "nm-c"}; !equalStrings(got, want) {
		t.Fatalf("limited exact matches = %v, want %v", got, want)
	}
	if got, want := searchPeopleIDs(t, pool, "Alex Smith", 10), []string{"nm-a", "nm-b", "nm-c", "nm-z"}; !equalStrings(got, want) {
		t.Fatalf("exact collisions = %v, want only %v", got, want)
	}
	if got := searchPeopleIDs(t, pool, "Leonardo DiCaprioo", 5); !containsString(got, "nm-leo") {
		t.Fatalf("typo fallback omitted Leonardo DiCaprio: %v", got)
	}
}

func installPeopleSearchSQL(t *testing.T, pool *pgxpool.Pool, source string) {
	t.Helper()
	const marker = "-- Full-catalog IMDb name lookup paths"
	_, section, ok := strings.Cut(source, marker)
	if !ok {
		t.Fatal("phase 3 search SQL is missing the people lookup section")
	}
	execStatement := func(prefix string) {
		t.Helper()
		start := strings.Index(section, prefix)
		if start < 0 {
			t.Fatalf("phase 3 search SQL is missing %q", prefix)
		}
		end := strings.Index(section[start:], ";")
		if end < 0 {
			t.Fatalf("phase 3 search SQL statement %q is unterminated", prefix)
		}
		if _, err := pool.Exec(context.Background(), section[start:start+end+1]); err != nil {
			t.Fatalf("apply %s: %v", prefix, err)
		}
	}
	execStatement("CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_people_name_prefix")
	execStatement("CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_people_name_trgm")
	start := strings.Index(section, "CREATE OR REPLACE FUNCTION public.search_people_catalog")
	if start < 0 {
		t.Fatal("phase 3 search SQL is missing search_people_catalog")
	}
	end := strings.Index(section[start:], "END $$;")
	if end < 0 {
		t.Fatal("search_people_catalog function is unterminated")
	}
	if _, err := pool.Exec(context.Background(), section[start:start+end+len("END $$;")]); err != nil {
		t.Fatalf("apply search_people_catalog: %v", err)
	}
}

func searchPeopleIDs(t *testing.T, pool *pgxpool.Pool, query string, limit int) []string {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT person_id FROM public.search_people_catalog($1,$2)`, query, limit)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

// Standalone clean-checkout fallback matching server/search/phase-3/001_postgres_search.sql.
const standalonePeopleSearchSQL = `-- Full-catalog IMDb name lookup paths; the source does not contain person aliases.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_people_name_prefix
  ON catalog.people (lower(public.immutable_unaccent(name)) text_pattern_ops);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_people_name_trgm
  ON catalog.people USING GIN (lower(public.immutable_unaccent(name)) gin_trgm_ops);

CREATE OR REPLACE FUNCTION public.search_people_catalog(p_query text, p_limit integer DEFAULT 5)
RETURNS TABLE (person_id text, name text)
LANGUAGE plpgsql STABLE SET pg_trgm.similarity_threshold = '0.35' AS $$
DECLARE
  v_q text := lower(public.immutable_unaccent(btrim(COALESCE(p_query,''))));
  v_prefix text;
  v_limit integer := least(greatest(COALESCE(p_limit,5),1),20);
  v_exact_count integer;
BEGIN
  IF v_q = '' THEN RETURN; END IF;
  v_prefix := replace(replace(replace(v_q, E'\\', E'\\\\'), '%', E'\\%'), '_', E'\\_');

  -- Resolve all exact-name matches through the equality index before sorting the small result set.
  RETURN QUERY WITH exact_matches AS MATERIALIZED (
    SELECT p.person_id, p.name FROM catalog.people p
    WHERE lower(public.immutable_unaccent(p.name))=v_q
  )
  SELECT candidate.person_id, candidate.name FROM exact_matches candidate
  ORDER BY candidate.person_id
  LIMIT v_limit;
  GET DIAGNOSTICS v_exact_count = ROW_COUNT;
  IF v_exact_count > 0 THEN RETURN; END IF;

  RETURN QUERY SELECT p.person_id, p.name FROM catalog.people p
  WHERE lower(public.immutable_unaccent(p.name)) LIKE v_prefix || '%' ESCAPE E'\\'
     OR lower(public.immutable_unaccent(p.name)) % v_q
  ORDER BY similarity(lower(public.immutable_unaccent(p.name)),v_q) DESC, p.person_id
  LIMIT v_limit;
END $$;`
