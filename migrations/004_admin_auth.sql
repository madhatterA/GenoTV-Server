CREATE TABLE IF NOT EXISTS admin_sessions (
  token_hash bytea PRIMARY KEY,
  username text NOT NULL,
  ip_address inet NOT NULL,
  user_agent text,
  created_at timestamptz NOT NULL DEFAULT now(),
  last_seen_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_admin_sessions_exp ON admin_sessions (expires_at);

CREATE TABLE IF NOT EXISTS admin_audit_log (
  id bigserial PRIMARY KEY,
  event_type text NOT NULL,
  username text,
  ip_address inet NOT NULL,
  user_agent text,
  detail text,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_admin_audit_ts ON admin_audit_log (created_at DESC);
