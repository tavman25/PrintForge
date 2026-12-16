ALTER TABLE jobs ADD COLUMN IF NOT EXISTS title TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS jobs_location_created_idx ON jobs (location_id, created_at DESC);
CREATE INDEX IF NOT EXISTS jobs_printer_created_idx ON jobs (printer_id, created_at DESC);
