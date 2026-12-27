CREATE TABLE containers (
  id               UUID PRIMARY KEY,
  owner_id         UUID NOT NULL,
  name             TEXT NOT NULL,
  image            TEXT NOT NULL,
  docker_id        TEXT UNIQUE,
  state            TEXT NOT NULL CHECK (state IN
                     ('PENDING','CREATING','RUNNING','STOPPED','DELETING','DELETED','FAILED')),
  -- State to go back to if the delete saga in deleting_saga_id is undone.
  previous_state   TEXT,
  deleting_saga_id UUID,
  health           TEXT NOT NULL DEFAULT 'none',
  cpu_millis       INT NOT NULL,
  memory_mib       INT NOT NULL,
  ports            JSONB NOT NULL DEFAULT '[]',
  env              JSONB NOT NULL DEFAULT '{}',
  health_path      TEXT,
  restart_policy   TEXT NOT NULL DEFAULT 'unless-stopped',
  sla_target       NUMERIC(6,3) NOT NULL DEFAULT 99.5,
  created_saga_id  UUID,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- A name is unique among a user's live containers and free again afterwards.
CREATE UNIQUE INDEX containers_owner_name ON containers (owner_id, name)
  WHERE state NOT IN ('DELETED','FAILED') AND NOT (state = 'DELETING' AND previous_state = 'FAILED');
CREATE INDEX containers_page ON containers (created_at DESC, id DESC);

CREATE TABLE container_events (
  id           BIGSERIAL PRIMARY KEY,
  container_id UUID NOT NULL REFERENCES containers(id),
  type         TEXT NOT NULL,
  detail       JSONB,
  occurred_at  TIMESTAMPTZ NOT NULL,
  -- Docker replays events after a reconnect; the same event is stored once.
  UNIQUE (container_id, type, occurred_at)
);
