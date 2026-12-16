ALTER TABLE jobs ADD COLUMN IF NOT EXISTS ai_phase TEXT NOT NULL DEFAULT '';
ALTER TABLE ai_events ADD COLUMN IF NOT EXISTS phase TEXT NOT NULL DEFAULT '';
UPDATE ai_events
SET phase = CASE
    WHEN recovered THEN 'recovered'
    WHEN breaker_isolated THEN 'failed'
    ELSE 'failed'
END
WHERE phase = '';
CREATE INDEX IF NOT EXISTS jobs_ai_phase_idx ON jobs (location_id, ai_phase);
CREATE INDEX IF NOT EXISTS ai_events_phase_idx ON ai_events (location_id, phase, created_at DESC);
