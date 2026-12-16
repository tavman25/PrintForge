CREATE TYPE location_type AS ENUM ('store', 'club', 'dc', 'home_office', 'branch');
CREATE TYPE enrollment_status AS ENUM ('unenrolled', 'enrolled');
CREATE TYPE circuit_breaker_state AS ENUM ('closed', 'half-open', 'open');
CREATE TYPE printer_status AS ENUM ('idle', 'printing', 'paper-out', 'error', 'offline');
CREATE TYPE job_state AS ENUM ('queued', 'dispatched', 'printing', 'completed', 'failed');

CREATE TABLE locations (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    location_type location_type NOT NULL,
    banner TEXT NOT NULL,
    country TEXT NOT NULL,
    region TEXT NOT NULL,
    city TEXT NOT NULL,
    timezone TEXT NOT NULL,
    unit_number TEXT,
    store_format TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE nodes (
    id TEXT PRIMARY KEY,
    location_id TEXT NOT NULL REFERENCES locations(id),
    status enrollment_status NOT NULL DEFAULT 'unenrolled',
    agent_version TEXT NOT NULL DEFAULT '',
    last_seen TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE printers (
    id TEXT PRIMARY KEY,
    location_id TEXT NOT NULL REFERENCES locations(id),
    node_id TEXT REFERENCES nodes(id),
    name TEXT NOT NULL,
    model TEXT NOT NULL,
    vendor TEXT NOT NULL DEFAULT '',
    device_class TEXT NOT NULL DEFAULT 'laser_mfp',
    channel TEXT NOT NULL DEFAULT 'ipps',
    weblink_url TEXT,
    queue_name TEXT NOT NULL,
    status printer_status NOT NULL DEFAULT 'offline',
    circuit_breaker circuit_breaker_state NOT NULL DEFAULT 'closed',
    capabilities TEXT[] NOT NULL DEFAULT '{}',
    queue_depth INT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    location_id TEXT NOT NULL REFERENCES locations(id),
    printer_id TEXT NOT NULL REFERENCES printers(id),
    node_id TEXT REFERENCES nodes(id),
    state job_state NOT NULL DEFAULT 'queued',
    object_key TEXT NOT NULL,
    content_type TEXT NOT NULL DEFAULT 'application/pdf',
    submitter_sub TEXT NOT NULL,
    duplex BOOLEAN NOT NULL DEFAULT true,
    color BOOLEAN NOT NULL DEFAULT false,
    copies INT NOT NULL DEFAULT 1,
    paper_size TEXT NOT NULL DEFAULT 'A4',
    staple BOOLEAN NOT NULL DEFAULT false,
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX jobs_state_idx ON jobs (state);
CREATE INDEX jobs_node_state_idx ON jobs (node_id, state);
CREATE INDEX printers_location_idx ON printers (location_id);
CREATE INDEX nodes_location_idx ON nodes (location_id);
CREATE INDEX locations_type_idx ON locations (location_type);
CREATE INDEX locations_search_idx ON locations (id, name, city);
