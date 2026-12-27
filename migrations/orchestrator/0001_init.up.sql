CREATE TABLE sagas (
  id             UUID PRIMARY KEY,
  type           TEXT NOT NULL,
  status         TEXT NOT NULL,
  current_step   INT NOT NULL DEFAULT 0,
  attempt        INT NOT NULL DEFAULT 1,
  -- The command whose reply is awaited. NULL while waiting to retry.
  outstanding_id UUID,
  payload        JSONB NOT NULL,
  error          TEXT,
  container_id   UUID,
  user_id        UUID NOT NULL,
  request_id     TEXT NOT NULL DEFAULT '',
  -- When to act without a reply: time out the step, or send the retry.
  deadline_at    TIMESTAMPTZ,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX sagas_status_deadline ON sagas (status, deadline_at);  -- timeout scanner

CREATE TABLE saga_steps (
  id          BIGSERIAL PRIMARY KEY,
  saga_id     UUID NOT NULL REFERENCES sagas(id),
  step        INT NOT NULL,
  name        TEXT NOT NULL,
  direction   TEXT NOT NULL CHECK (direction IN ('forward','compensate')),
  status      TEXT NOT NULL,
  command     JSONB,
  reply       JSONB,
  error       TEXT,
  attempt     INT NOT NULL DEFAULT 1,
  started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at TIMESTAMPTZ
);
CREATE INDEX saga_steps_saga ON saga_steps (saga_id, id);

CREATE TABLE idempotency_keys (
  user_id      UUID NOT NULL,
  key          TEXT NOT NULL,
  request_hash BYTEA NOT NULL,
  saga_id      UUID NOT NULL REFERENCES sagas(id),
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, key)
);
