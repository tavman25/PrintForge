ALTER TABLE printers
    ADD COLUMN IF NOT EXISTS hostname TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS driver_version TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS device_config JSONB NOT NULL DEFAULT '{}',
    ADD COLUMN IF NOT EXISTS mgmt_hold_until TIMESTAMPTZ;

UPDATE printers SET hostname = id WHERE hostname = '';
UPDATE printers SET driver_version = '1.0.0' WHERE driver_version = '';

CREATE TABLE IF NOT EXISTS device_commands (
    id TEXT PRIMARY KEY,
    location_id TEXT NOT NULL REFERENCES locations(id),
    printer_id TEXT NOT NULL REFERENCES printers(id),
    node_id TEXT,
    action TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'pending',
    requested_by TEXT NOT NULL DEFAULT '',
    result TEXT NOT NULL DEFAULT '',
    edge_acked BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS device_commands_created_idx ON device_commands (created_at DESC);
CREATE INDEX IF NOT EXISTS device_commands_node_idx ON device_commands (node_id, edge_acked);
