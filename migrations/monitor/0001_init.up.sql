-- The monitor's own view of containers, built from container.events.
CREATE TABLE targets (
  container_id UUID PRIMARY KEY,
  owner_id     UUID NOT NULL,
  -- pending: never started; running: should be up; stopped: down on purpose.
  expected     TEXT NOT NULL CHECK (expected IN ('pending','running','stopped','removed')),
  -- What Docker last reported.
  running      BOOLEAN NOT NULL,
  health       TEXT NOT NULL,
  probe_url    TEXT NOT NULL,
  sla_target   DOUBLE PRECISION NOT NULL,
  -- Time of the newest event applied; older ones are ignored.
  event_at     TIMESTAMPTZ NOT NULL
);

CREATE TABLE probes (
  container_id UUID NOT NULL,
  probed_at    TIMESTAMPTZ NOT NULL,
  result       TEXT NOT NULL CHECK (result IN ('up','down','excluded')),
  latency_ms   INT,
  reason       TEXT,
  PRIMARY KEY (container_id, probed_at)
);
CREATE INDEX probes_time ON probes USING brin (probed_at);

CREATE TABLE uptime_daily (  -- rolled up nightly, kept 400 days
  container_id UUID NOT NULL,
  day          DATE NOT NULL,
  up           INT NOT NULL,
  down         INT NOT NULL,
  excluded     INT NOT NULL,
  PRIMARY KEY (container_id, day)
);
-- Days up to and including this one are complete in uptime_daily.
CREATE TABLE rollup_progress (
  only_row     BOOLEAN PRIMARY KEY DEFAULT true CHECK (only_row),
  rolled_until DATE NOT NULL
);
