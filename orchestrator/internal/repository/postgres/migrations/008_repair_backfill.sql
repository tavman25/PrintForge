INSERT INTO repair_tickets (
    id, location_id, printer_id, printer_name, ai_event_id, fault, diagnosis,
    confidence, action, status, created_at, updated_at
)
SELECT
    'rt-' || latest.printer_id,
    latest.location_id,
    latest.printer_id,
    p.name,
    latest.id,
    latest.fault,
    latest.diagnosis,
    0.98,
    CASE WHEN latest.breaker_isolated THEN 'replace' ELSE 'repair' END,
    'pending',
    latest.created_at,
    latest.created_at
FROM (
    SELECT DISTINCT ON (printer_id)
        id, location_id, printer_id, fault, diagnosis, breaker_isolated, created_at
    FROM ai_events
    WHERE recovered = false
      AND (
        fault ILIKE '%not responding%'
        OR fault ILIKE '%offline%'
        OR fault ILIKE '%hardware%'
        OR fault ILIKE '%controller%'
      )
    ORDER BY printer_id, created_at DESC
) latest
JOIN printers p ON p.id = latest.printer_id
WHERE (
    SELECT count(*)
    FROM ai_events e
    WHERE e.printer_id = latest.printer_id
      AND e.recovered = false
      AND (
        e.fault ILIKE '%not responding%'
        OR e.fault ILIKE '%offline%'
        OR e.fault ILIKE '%hardware%'
        OR e.fault ILIKE '%controller%'
      )
) >= 3
ON CONFLICT DO NOTHING;
