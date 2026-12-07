-- Keep empty provider observations distinct from destructive identity changes.
ALTER TABLE catalog.tmdb_identity_claims
  DROP CONSTRAINT IF EXISTS tmdb_identity_claims_disposition_check;
ALTER TABLE catalog.tmdb_identity_claims
  ADD CONSTRAINT tmdb_identity_claims_disposition_check
  CHECK (disposition IN ('applied','cleared','conflict','stale','preserved_empty','transferred'));
