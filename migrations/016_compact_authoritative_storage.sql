-- Drop redundant secondary indexes on catalog.tmdb_artwork_paths.
-- The primary key already covers (entity_kind, tmdb_id, season_number, episode_number, role, ...).
-- Executes without table rewrites or disk spikes.
DROP INDEX IF EXISTS catalog.tmdb_artwork_paths_lookup;
DROP INDEX IF EXISTS catalog.tmdb_artwork_one_preferred_per_scope;
