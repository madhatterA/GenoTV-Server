package main

import (
	"context"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// A throwaway PostgreSQL per test (initdb into a temp dir, plan 7.12), so the
// SQL is proven without touching any real database.

func findPostgresBin(t *testing.T) string {
	t.Helper()
	for _, dir := range []string{
		os.Getenv("PG_BIN"),
		"/opt/homebrew/opt/postgresql@17/bin",
		"/opt/homebrew/opt/postgresql@16/bin",
		"/usr/local/opt/postgresql@17/bin",
		"/usr/lib/postgresql/17/bin",
		"/usr/lib/postgresql/16/bin",
	} {
		if dir == "" {
			continue
		}
		if _, err := os.Stat(filepath.Join(dir, "initdb")); err == nil {
			return dir
		}
	}
	if p, err := exec.LookPath("initdb"); err == nil {
		return filepath.Dir(p)
	}
	t.Fatal("initdb not found; set PG_BIN to a PostgreSQL bin directory")
	return ""
}

func startTempPG(t *testing.T) *pgxpool.Pool {
	t.Helper()
	bin := findPostgresBin(t)
	base := t.TempDir()
	data := filepath.Join(base, "data")
	// TMPDIR paths under /var/folders exceed the 103-byte Unix socket limit;
	// PostgreSQL needs a short socket directory.
	sock := filepath.Join("/tmp", fmt.Sprintf("genometa-test-%d", os.Getpid()))
	if err := os.MkdirAll(sock, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(sock) })
	if out, err := exec.Command(filepath.Join(bin, "initdb"), "-D", data, "-U", "postgres",
		"--auth=trust", "--encoding=UTF8", "--locale=C").CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v\n%s", err, out)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	startCmd := exec.Command(filepath.Join(bin, "pg_ctl"), "-D", data,
		"-l", filepath.Join(base, "pg.log"),
		"-o", fmt.Sprintf("-p %d -k %s -c fsync=off -c full_page_writes=off -c listen_addresses=", port, sock),
		"start")
	env := []string{"LC_ALL=C"} // first in the list: macOS libc reads the first match
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "LC_ALL=") && !strings.HasPrefix(kv, "LANG=") {
			env = append(env, kv)
		}
	}
	startCmd.Env = env
	if out, err := startCmd.CombinedOutput(); err != nil {
		logBytes, _ := os.ReadFile(filepath.Join(base, "pg.log"))
		t.Fatalf("pg_ctl start: %v\n%s\n--- pg.log:\n%s", err, out, logBytes)
	}
	t.Cleanup(func() {
		if err := exec.Command(filepath.Join(bin, "pg_ctl"), "-D", data, "-m", "fast", "stop").Run(); err != nil {
			_ = exec.Command(filepath.Join(bin, "pg_ctl"), "-D", data, "-m", "immediate", "stop").Run()
		}
	})

	dbURL := fmt.Sprintf("postgres://postgres@/postgres?host=%s&port=%d", sock, port)
	var pool *pgxpool.Pool
	deadline := time.Now().Add(20 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		pool, err = openDB(ctx, dbURL)
		if err == nil {
			if err := pool.Ping(ctx); err == nil {
				cancel()
				break
			}
			pool.Close()
		}
		cancel()
		if time.Now().After(deadline) {
			t.Fatalf("temp postgres never became ready: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestMigrate(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool); err != nil {
		t.Fatalf("second migrate must be a no-op: %v", err)
	}
	names, err := fs.Glob(migrationsFS, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	wantVersion := 0
	for _, name := range names {
		if m := migrationVersion.FindStringSubmatch(name); m != nil {
			if mv, _ := strconv.Atoi(m[1]); mv > wantVersion {
				wantVersion = mv
			}
		}
	}
	var v int
	if err := pool.QueryRow(ctx, `SELECT max(version) FROM schema_version`).Scan(&v); err != nil || wantVersion < 7 || v != wantVersion {
		t.Fatalf("schema_version: %v (v=%d want=%d)", err, v, wantVersion)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM responses`).Scan(&n); err != nil {
		t.Fatalf("responses table missing: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO upstream_negative_cache
		(provider, external_id, reason, expires_at) VALUES
		('omdb','tt0000010','omdb_false',now() - interval '8 days'),
		('omdb','tt0000011','omdb_false',now() + interval '8 days')`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO ingestion_queue
		(provider, media_type, external_id, status, updated_at) VALUES
		('omdb','unknown','tt0000012','done',now() - interval '91 days'),
		('omdb','unknown','tt0000013','pending',now() - interval '91 days')`); err != nil {
		t.Fatal(err)
	}
	if err := newPGStore(pool).prune(ctx); err != nil {
		t.Fatal(err)
	}
	var negatives, queue int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM upstream_negative_cache`).Scan(&negatives); err != nil || negatives != 1 {
		t.Fatalf("negative cache retained %d rows; err=%v", negatives, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM ingestion_queue`).Scan(&queue); err != nil || queue != 1 {
		t.Fatalf("queue retained %d rows; err=%v", queue, err)
	}
}

func TestStoreRoundtripAndJobs(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	if err := migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	st := newPGStore(pool)

	now := time.Now()
	for _, r := range []*putRequest{
		{key: "movie/1?language=en-US", kind: "movie", tmdbID: 1, status: 200, body: []byte("x"), etag: "e1", fresh: now.Add(-time.Hour)},    // stale, will get hits
		{key: "movie/2?language=en-US", kind: "movie", tmdbID: 2, status: 200, body: []byte("y"), etag: "e2", fresh: now.Add(-time.Hour)},    // stale, never hit
		{key: "movie/3?language=en-US", kind: "movie", tmdbID: 3, status: 200, body: []byte("z"), etag: "e3", fresh: now.Add(3 * time.Hour)}, // fresh, expires within 6 h, will get hits
	} {
		if err := st.put(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	got, err := st.get(ctx, "movie/1?language=en-US")
	if err != nil || got == nil || got.etag != "e1" || got.fresh.After(now) {
		t.Fatalf("get: %v %+v", err, got)
	}
	if got.fetchedAt.IsZero() {
		t.Fatal("fetchedAt must be stored for the serve-time TTL")
	}

	// flush twice: hits accumulate per (key, day)
	if err := st.flushHits(ctx, map[string]int{"movie/1?language=en-US": 5, "movie/3?language=en-US": 2}); err != nil {
		t.Fatal(err)
	}
	if err := st.flushHits(ctx, map[string]int{"movie/1?language=en-US": 3}); err != nil {
		t.Fatal(err)
	}

	// 7.8 refresh job: stale + hit in the last 30 days; the never-hit row stays stale
	keys, err := st.staleWithHits(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0] != "movie/1?language=en-US" {
		t.Fatalf("staleWithHits: %v", keys)
	}
	// 7.8 hot keys: fresh rows expiring within the window that have hits
	hot, err := st.hotKeys(ctx, 10, "6 hours")
	if err != nil {
		t.Fatal(err)
	}
	if len(hot) != 1 || hot[0] != "movie/3?language=en-US" {
		t.Fatalf("hotKeys: %v", hot)
	}
	n, err := st.countTitles(ctx)
	if err != nil || n != 3 {
		t.Fatalf("countTitles: %v %d", err, n)
	}
}

func TestPrune(t *testing.T) {
	pool := startTempPG(t)
	ctx := context.Background()
	migrate(ctx, pool)
	st := newPGStore(pool)

	rows := []*putRequest{
		{key: "search/a?language=en-US", kind: "search", status: 200, body: []byte("k"), etag: "e", fresh: time.Now()},
		{key: "search/b?language=en-US", kind: "search", status: 200, body: []byte("d"), etag: "e", fresh: time.Now()},
		{key: "movie/9?language=en-US", kind: "movie", status: 200, body: []byte("o"), etag: "e", fresh: time.Now()},
	}
	for _, r := range rows {
		if err := st.put(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	st.flushHits(ctx, map[string]int{"search/a?language=en-US": 1})
	// daily_hits older than 90 days goes; 20 days stays (the prune rule is 90)
	if _, err := pool.Exec(ctx, `INSERT INTO daily_hits VALUES ('search/b', current_date - 100, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO daily_hits VALUES ('search/hits20d', current_date - 20, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE responses SET fetched_at = now() - interval '200 days'
		WHERE key = 'movie/9?language=en-US'`); err != nil {
		t.Fatal(err)
	}
	if err := st.prune(ctx); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"search/a?language=en-US"} {
		if got, err := st.get(ctx, key); err != nil || got == nil {
			t.Fatalf("%s must survive prune: %v %v", key, got, err)
		}
	}
	for _, key := range []string{"search/b?language=en-US", "movie/9?language=en-US"} {
		if got, _ := st.get(ctx, key); got != nil {
			t.Fatalf("%s must be pruned", key)
		}
	}
	var hits int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM daily_hits`).Scan(&hits); err != nil || hits != 2 {
		// search/a (today) + search/hits20d (20 days old, under the 90-day rule)
		t.Fatalf("daily_hits after prune: %v %d", err, hits)
	}
}

func TestOpenDBPoolHeadroomAboveSearchAndDiscoverConcurrency(t *testing.T) {
	pool := startTempPG(t)
	minWant := int32(defaultColdDBConcurrency*2 + 4)
	if got := pool.Config().MaxConns; got < minWant {
		t.Fatalf("pool MaxConns = %d, want >= %d (2x cold concurrency %d + headroom)", got, minWant, defaultColdDBConcurrency)
	}
	// Hold 6 search-like + 6 discover-like connections concurrently and verify Ping does not block.
	const held = defaultColdDBConcurrency * 2
	conns := make([]*pgxpool.Conn, 0, held)
	defer func() {
		for _, c := range conns {
			c.Release()
		}
	}()
	acquireCtx, cancelAcquire := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelAcquire()
	for i := 0; i < held; i++ {
		c, err := pool.Acquire(acquireCtx)
		if err != nil {
			t.Fatalf("failed to acquire slot %d/%d: %v", i+1, held, err)
		}
		conns = append(conns, c)
	}
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancelPing()
	if err := pool.Ping(pingCtx); err != nil {
		t.Fatalf("pool.Ping failed while %d search/discover slots held: %v", held, err)
	}
}
