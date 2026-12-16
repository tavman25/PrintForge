CREATE TABLE repair_tickets (
    id TEXT PRIMARY KEY,
    location_id TEXT NOT NULL REFERENCES locations(id),
    printer_id TEXT NOT NULL REFERENCES printers(id),
    printer_name TEXT NOT NULL DEFAULT '',
    ai_event_id TEXT,
    fault TEXT NOT NULL DEFAULT '',
    diagnosis TEXT NOT NULL DEFAULT '',
    confidence DOUBLE PRECISION NOT NULL,
    action TEXT NOT NULL DEFAULT 'repair',
    status TEXT NOT NULL DEFAULT 'pending',
    note TEXT NOT NULL DEFAULT '',
    decided_by TEXT NOT NULL DEFAULT '',
    decided_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX repair_tickets_pending_printer_idx
    ON repair_tickets (printer_id)
    WHERE status = 'pending';

CREATE INDEX repair_tickets_status_created_idx
    ON repair_tickets (status, created_at DESC);

INSERT INTO repair_tickets (
    id, location_id, printer_id, printer_name, ai_event_id, fault, diagnosis,
    confidence, action, status, created_at, updated_at
)
SELECT DISTINCT ON (e.printer_id)
    'rt-' || e.printer_id,
    e.location_id,
    e.printer_id,
    p.name,
    e.id,
    e.fault,
    e.diagnosis,
    e.unrecoverable_confidence,
    CASE WHEN e.breaker_isolated THEN 'replace' ELSE 'repair' END,
    'pending',
    e.created_at,
    e.created_at
FROM ai_events e
JOIN printers p ON p.id = e.printer_id
WHERE e.recovered = false
  AND e.unrecoverable_confidence >= 0.97
  AND (
    e.fault ILIKE '%not responding%'
    OR e.fault ILIKE '%offline%'
    OR e.fault ILIKE '%hardware%'
    OR e.fault ILIKE '%controller%'
    OR e.diagnosis ILIKE '%not responding%'
    OR e.diagnosis ILIKE '%controller%'
  )
ORDER BY e.printer_id, e.created_at DESC;
