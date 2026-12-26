CREATE TABLE users (
  id         UUID PRIMARY KEY,
  email      TEXT NOT NULL,
  role       TEXT NOT NULL CHECK (role IN ('developer','operator')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT users_email UNIQUE (email)
);
CREATE TABLE api_keys (
  id         UUID PRIMARY KEY,
  user_id    UUID NOT NULL REFERENCES users(id),
  key_hash   BYTEA NOT NULL UNIQUE,
  prefix     TEXT NOT NULL,
  revoked_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX api_keys_user ON api_keys (user_id);
CREATE TABLE quotas (
  user_id        UUID PRIMARY KEY REFERENCES users(id),
  max_containers INT NOT NULL CHECK (max_containers >= 0),
  max_cpu_millis INT NOT NULL CHECK (max_cpu_millis >= 0),
  max_memory_mib INT NOT NULL CHECK (max_memory_mib >= 0)
);
CREATE TABLE reservations (
  saga_id    UUID PRIMARY KEY,
  user_id    UUID NOT NULL REFERENCES users(id),
  cpu_millis INT NOT NULL,
  memory_mib INT NOT NULL,
  status     TEXT NOT NULL CHECK (status IN ('held','released')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX reservations_held ON reservations (user_id) WHERE status = 'held';
