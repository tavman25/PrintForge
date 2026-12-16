CREATE TABLE ai_events (
    id TEXT PRIMARY KEY,
    location_id TEXT NOT NULL REFERENCES locations(id),
    node_id TEXT NOT NULL DEFAULT '',
    printer_id TEXT NOT NULL REFERENCES printers(id),
    job_id TEXT,
    fault TEXT NOT NULL,
    diagnosis TEXT NOT NULL DEFAULT '',
    actions TEXT[] NOT NULL DEFAULT '{}',
    steps TEXT[] NOT NULL DEFAULT '{}',
    recovered BOOLEAN NOT NULL DEFAULT false,
    unrecoverable_confidence DOUBLE PRECISION NOT NULL DEFAULT 0,
    breaker_isolated BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX ai_events_location_created_idx ON ai_events (location_id, created_at DESC);
CREATE INDEX ai_events_printer_created_idx ON ai_events (printer_id, created_at DESC);

CREATE TABLE associate_notices (
    id TEXT PRIMARY KEY,
    location_id TEXT NOT NULL REFERENCES locations(id),
    job_id TEXT,
    printer_id TEXT NOT NULL,
    printer_name TEXT NOT NULL DEFAULT '',
    submitter_sub TEXT NOT NULL,
    title TEXT NOT NULL,
    message TEXT NOT NULL,
    alternative_printer_id TEXT,
    alternative_printer_name TEXT,
    ai_event_id TEXT REFERENCES ai_events(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX associate_notices_location_created_idx ON associate_notices (location_id, created_at DESC);
