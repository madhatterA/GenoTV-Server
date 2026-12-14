-- Keep strict reads closed until the operator verifies backfill coverage.
CREATE TABLE catalog.person_credit_state (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  ready boolean NOT NULL DEFAULT false
);
INSERT INTO catalog.person_credit_state DEFAULT VALUES;

CREATE TABLE catalog.person_credit_snapshots (
  media_type text NOT NULL CHECK (media_type IN ('movie','tv')),
  title_id bigint NOT NULL CHECK (title_id > 0),
  fetched_at timestamptz NOT NULL,
  source_hash text NOT NULL,
  PRIMARY KEY (media_type,title_id)
);
CREATE TABLE catalog.person_credits (
  person_id bigint NOT NULL CHECK (person_id > 0),
  role text NOT NULL CHECK (role IN ('cast','crew')),
  media_type text NOT NULL,
  title_id bigint NOT NULL,
  PRIMARY KEY (person_id,role,media_type,title_id),
  FOREIGN KEY (media_type,title_id)
    REFERENCES catalog.person_credit_snapshots ON DELETE CASCADE
);
CREATE INDEX person_credits_title ON catalog.person_credits(media_type,title_id);

-- Serialize the backfill and live writes for one TMDB title only. IMDb
-- identity transfers do not change TMDB credit ownership.
CREATE FUNCTION catalog.refresh_person_credits(kind text, tid bigint, removed boolean DEFAULT false)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  doc jsonb;
  observed timestamptz;
  digest text;
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended('credits:'||kind||':'||tid,0));
  IF removed THEN
    DELETE FROM catalog.person_credit_snapshots WHERE media_type=kind AND title_id=tid;
  END IF;
  SELECT response->'credits', fetched_at, response_sha256 INTO doc, observed, digest
  FROM catalog.tmdb_authoritative_records
  WHERE entity_kind=kind AND tmdb_id=tid
    AND jsonb_typeof(response#>'{credits,cast}')='array'
    AND jsonb_typeof(response#>'{credits,crew}')='array'
  ORDER BY fetched_at DESC, response_sha256 DESC LIMIT 1;
  IF NOT FOUND THEN RETURN; END IF;

  INSERT INTO catalog.person_credit_snapshots AS s VALUES(kind,tid,observed,digest)
  ON CONFLICT (media_type,title_id) DO UPDATE
    SET fetched_at=observed, source_hash=digest
    WHERE (s.fetched_at,s.source_hash)<(observed,digest);
  IF NOT FOUND THEN RETURN; END IF;
  DELETE FROM catalog.person_credits WHERE media_type=kind AND title_id=tid;
  INSERT INTO catalog.person_credits
  SELECT DISTINCT (entry->>'id')::bigint, r, kind, tid
  FROM unnest(ARRAY['cast','crew']) r
  CROSS JOIN LATERAL jsonb_array_elements(doc->r) entry
  WHERE CASE WHEN jsonb_typeof(entry->'id')='number'
      AND entry->>'id' ~ '^[1-9][0-9]{0,18}$'
    THEN (entry->>'id')::numeric <= 9223372036854775807 ELSE false END;
END $$;

CREATE FUNCTION catalog.sync_person_credits() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP <> 'INSERT' AND OLD.entity_kind IN ('movie','tv') AND
     (TG_OP='DELETE' OR (OLD.entity_kind,OLD.tmdb_id)<>(NEW.entity_kind,NEW.tmdb_id)) THEN
    PERFORM catalog.refresh_person_credits(OLD.entity_kind,OLD.tmdb_id,true);
  END IF;
  IF TG_OP <> 'DELETE' AND NEW.entity_kind IN ('movie','tv')
     AND jsonb_typeof(NEW.response#>'{credits,cast}')='array'
     AND jsonb_typeof(NEW.response#>'{credits,crew}')='array' THEN
    PERFORM catalog.refresh_person_credits(NEW.entity_kind,NEW.tmdb_id);
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER sync_person_credits AFTER INSERT OR UPDATE OR DELETE
ON catalog.tmdb_authoritative_records FOR EACH ROW EXECUTE FUNCTION catalog.sync_person_credits();

-- Run in separate transactions per batch and kind, starting at zero.
-- Resume with the returned ID until NULL. A second pass reconciles writes.
CREATE FUNCTION catalog.backfill_person_credits(kind text, after_id bigint)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
  tid bigint;
  cursor_id bigint;
BEGIN
  IF kind NOT IN ('movie','tv') OR after_id<0 OR after_id IS NULL OR kind IS NULL THEN
    RAISE EXCEPTION 'invalid person credit cursor';
  END IF;
  FOR tid IN SELECT DISTINCT tmdb_id FROM catalog.tmdb_authoritative_records
    WHERE entity_kind=kind AND tmdb_id>after_id ORDER BY tmdb_id LIMIT 250 LOOP
    PERFORM catalog.refresh_person_credits(kind,tid);
    cursor_id:=tid;
  END LOOP;
  RETURN cursor_id;
END $$;
