package main

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The serving cache (plan 7.6) beside the imported catalog in schema "catalog".

//go:embed migrations/*.sql
var migrationsFS embed.FS

var migrationVersion = regexp.MustCompile(`(\d+)_`)

type storedResponse struct {
	status    int
	body      []byte // gzip JSON
	etag      string
	fresh     time.Time
	fetchedAt time.Time
	kind      string
}

type putRequest struct {
	key    string
	kind   string
	tmdbID int // 0 = none
	status int
	body   []byte
	etag   string
	fresh  time.Time
}

type respStore interface {
	get(ctx context.Context, key string) (*storedResponse, error)
	put(ctx context.Context, r *putRequest) error
	flushHits(ctx context.Context, hits map[string]int) error
	staleWithHits(ctx context.Context, limit int) ([]string, error)
	hotKeys(ctx context.Context, limit int, window string) ([]string, error)
	prune(ctx context.Context) error
	countTitles(ctx context.Context) (int, error)
}

type pgStore struct{ pool *pgxpool.Pool }

func newPGStore(pool *pgxpool.Pool) *pgStore { return &pgStore{pool: pool} }

func openDB(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	// Keep headroom above concurrent Cold search (6) + Discover (6) semaphores
	// so health, catalogue, ID lookups, and lifecycle writes do not starve.
	cfg.MaxConns = 20
	return pgxpool.NewWithConfig(ctx, cfg)
}

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_version (
		version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	var cur int
	if err := pool.QueryRow(ctx, `SELECT coalesce(max(version),0) FROM schema_version`).Scan(&cur); err != nil {
		return err
	}
	names, err := fs.Glob(migrationsFS, "migrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, name := range names {
		m := migrationVersion.FindStringSubmatch(name)
		if m == nil {
			return fmt.Errorf("migration %q has no version", name)
		}
		v, _ := strconv.Atoi(m[1])
		if v <= cur {
			continue
		}
		sql, err := migrationsFS.ReadFile(name)
		if err != nil {
			return err
		}
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			tx.Rollback(ctx)
			return fmt.Errorf("%s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_version(version) VALUES ($1)`, v); err != nil {
			tx.Rollback(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (s *pgStore) get(ctx context.Context, key string) (*storedResponse, error) {
	row := s.pool.QueryRow(ctx,
		`SELECT status, body, etag, fresh_until, fetched_at, kind FROM responses WHERE key=$1`, key)
	var r storedResponse
	err := row.Scan(&r.status, &r.body, &r.etag, &r.fresh, &r.fetchedAt, &r.kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (s *pgStore) put(ctx context.Context, r *putRequest) error {
	var id *int
	if r.tmdbID != 0 {
		v := r.tmdbID
		id = &v
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO responses
		(key, kind, tmdb_id, status, body, etag, fetched_at, fresh_until)
		VALUES ($1,$2,$3,$4,$5,$6,now(),$7)
		ON CONFLICT (key) DO UPDATE SET
		  kind=EXCLUDED.kind, tmdb_id=EXCLUDED.tmdb_id, status=EXCLUDED.status,
		  body=EXCLUDED.body, etag=EXCLUDED.etag, fetched_at=now(),
		  fresh_until=EXCLUDED.fresh_until`,
		r.key, r.kind, id, r.status, r.body, r.etag, r.fresh)
	return err
}

func (s *pgStore) flushHits(ctx context.Context, hits map[string]int) error {
	if len(hits) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	day := time.Now().UTC().Format("2006-01-02")
	for k, n := range hits {
		batch.Queue(`INSERT INTO daily_hits (key,day,hits) VALUES ($1,$2,$3)
			ON CONFLICT (key,day) DO UPDATE SET hits = daily_hits.hits + EXCLUDED.hits`,
			k, day, n)
	}
	return s.pool.SendBatch(ctx, batch).Close()
}

// 7.8 refresh job: up to `limit` stale rows that had at least one hit in the
// last 30 days, ordered by last-7-day hits then fresh_until.
func (s *pgStore) staleWithHits(ctx context.Context, limit int) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT r.key FROM responses r
		JOIN (SELECT key, sum(hits) AS h7 FROM daily_hits
		      WHERE day > current_date - 7 GROUP BY key) a ON a.key = r.key
		WHERE r.fresh_until <= now()
		  AND r.key IN (SELECT key FROM daily_hits WHERE day > current_date - 30)
		ORDER BY a.h7 DESC, r.fresh_until
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// 7.8 hot keys: the keys with the most hits in the last 7 days whose row goes
// stale within `window`, refreshed early so what users ask for is never stale.
// Already-stale rows are the refresh job's, not this one's.
func (s *pgStore) hotKeys(ctx context.Context, limit int, window string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT r.key FROM responses r
		JOIN (SELECT key, sum(hits) AS h FROM daily_hits
		      WHERE day > current_date - 7 GROUP BY key) a ON a.key = r.key
		WHERE r.fresh_until >= now() AND r.fresh_until < now() + $2::interval
		ORDER BY a.h DESC LIMIT $1`, limit, window)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// 7.8 prune: bounded retention for ephemeral responses, negative 404s,
// hit counters, and completed authoritative/ingestion queue rows.
func (s *pgStore) prune(ctx context.Context) error {
	for _, sql := range []string{
		`DELETE FROM responses WHERE status = 404 AND fetched_at < now() - interval '2 days'`,
		`DELETE FROM responses WHERE kind IN ('search','discover','list','trending')
		   AND (fetched_at < now() - interval '14 days'
		        OR key NOT IN (SELECT key FROM daily_hits WHERE day > current_date - 14))`,
		`DELETE FROM daily_hits WHERE day < current_date - 90`,
		`DELETE FROM responses WHERE fetched_at < now() - interval '180 days'`,
		`DELETE FROM upstream_negative_cache WHERE expires_at < now() - interval '7 days'`,
		`DELETE FROM ingestion_queue WHERE status IN ('done','failed') AND updated_at < now() - interval '90 days'`,
	} {
		if _, err := s.pool.Exec(ctx, sql); err != nil {
			return err
		}
	}
	for _, q := range []struct {
		table string
		sql   string
	}{
		{"catalog.tmdb_authoritative_fetch_queue", `DELETE FROM catalog.tmdb_authoritative_fetch_queue WHERE status = 'done'`},
		{"catalog.tmdb_authoritative_response_queue", `DELETE FROM catalog.tmdb_authoritative_response_queue WHERE status IN ('done','review') AND created_at < now() - interval '7 days'`},
		{"catalog.tmdb_identity_resolution_queue", `DELETE FROM catalog.tmdb_identity_resolution_queue WHERE status = 'done'`},
	} {
		var exists bool
		if err := s.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, q.table).Scan(&exists); err != nil {
			return err
		}
		if exists {
			if _, err := s.pool.Exec(ctx, q.sql); err != nil {
				return err
			}
		}
	}
	_, err := s.pool.Exec(ctx, `VACUUM (ANALYZE) responses`)
	return err
}

func (s *pgStore) countTitles(ctx context.Context) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx,
		`SELECT count(*) FROM responses WHERE kind IN ('movie','tv')`).Scan(&n)
	return n, err
}
