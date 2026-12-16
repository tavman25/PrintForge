CREATE TABLE sim_snapshots (
    taken_at TIMESTAMPTZ PRIMARY KEY DEFAULT now(),
    jobs_total INT NOT NULL DEFAULT 0,
    jobs_completed INT NOT NULL DEFAULT 0,
    jobs_failed INT NOT NULL DEFAULT 0,
    jobs_held INT NOT NULL DEFAULT 0,
    jobs_active INT NOT NULL DEFAULT 0,
    jobs_minute INT NOT NULL DEFAULT 0,
    ai_recovered INT NOT NULL DEFAULT 0,
    ai_failed INT NOT NULL DEFAULT 0,
    ai_predicted INT NOT NULL DEFAULT 0,
    ai_isolated INT NOT NULL DEFAULT 0,
    ai_document INT NOT NULL DEFAULT 0,
    notices INT NOT NULL DEFAULT 0,
    tickets INT NOT NULL DEFAULT 0,
    mttr_sec DOUBLE PRECISION NOT NULL DEFAULT 0,
    capability DOUBLE PRECISION NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS jobs_created_idx ON jobs (created_at);
CREATE INDEX IF NOT EXISTS ai_events_created_idx ON ai_events (created_at);
