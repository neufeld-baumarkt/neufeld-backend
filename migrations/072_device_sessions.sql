CREATE TABLE IF NOT EXISTS core.auth_devices (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  installation_digest text NOT NULL UNIQUE,
  name text CHECK (name IS NULL OR char_length(name) BETWEEN 1 AND 80),
  auto_logout_enabled boolean NOT NULL DEFAULT true
);

CREATE TABLE IF NOT EXISTS core.auth_device_sessions (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  device_id uuid NOT NULL REFERENCES core.auth_devices(id),
  user_id integer NOT NULL REFERENCES public.users(id) ON DELETE CASCADE,
  token_version integer NOT NULL,
  session_epoch bigint NOT NULL,
  device_type text NOT NULL CHECK (device_type IN ('desktop','tablet','mobile','unknown')),
  browser text NOT NULL,
  is_pwa boolean NOT NULL,
  signed_in_at timestamptz NOT NULL,
  last_activity_at timestamptz NOT NULL,
  idle_expires_at timestamptz,
  expires_at timestamptz NOT NULL,
  revision integer NOT NULL DEFAULT 1,
  ended_at timestamptz,
  end_reason text CHECK (end_reason IN ('logout','revoked','idle')),
  CHECK ((ended_at IS NULL) = (end_reason IS NULL))
);

CREATE INDEX IF NOT EXISTS idx_auth_device_sessions_device ON core.auth_device_sessions (device_id)
  WHERE ended_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_auth_device_sessions_user ON core.auth_device_sessions (user_id);

-- Production runs these statements as the service database role, which owns both tables.
REVOKE ALL ON core.auth_devices, core.auth_device_sessions FROM PUBLIC;
