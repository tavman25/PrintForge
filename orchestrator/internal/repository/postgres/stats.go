package postgres

import (
	"context"
	"time"

	"printforge/orchestrator/internal/aiops"
	"printforge/orchestrator/internal/domain"
)

type StatsRepo struct {
	db *DB
}

func NewStatsRepo(db *DB) *StatsRepo {
	return &StatsRepo{db: db}
}

func (r *StatsRepo) Capture(ctx context.Context) error {
	totals, err := r.totals(ctx, time.Time{})
	if err != nil {
		return err
	}
	aiops.FillRates(&totals)
	_, err = r.db.Pool.Exec(ctx, `
		INSERT INTO sim_snapshots (
			taken_at, jobs_total, jobs_completed, jobs_failed, jobs_held, jobs_active, jobs_minute,
			ai_recovered, ai_failed, ai_predicted, ai_isolated, ai_document,
			notices, tickets, mttr_sec, capability
		) VALUES (now(), $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
		ON CONFLICT (taken_at) DO NOTHING`,
		totals.JobsSent, totals.Completed, totals.Failed, totals.Held, totals.Active, totals.JobsMinute,
		totals.AiRecovered, totals.AiFailed, totals.AiPredicted, totals.AiIsolated, totals.AiDocument,
		totals.Notices, totals.Tickets, totals.MTTRSec, totals.Capability,
	)
	if err != nil {
		return err
	}
	_, err = r.db.Pool.Exec(ctx, `DELETE FROM sim_snapshots WHERE taken_at < now() - interval '7 days'`)
	return err
}

func (r *StatsRepo) Dashboard(ctx context.Context, since time.Time, bucket time.Duration) (domain.SimDashboard, error) {
	if bucket < time.Minute {
		bucket = time.Minute
	}
	until := time.Now().UTC()
	since = since.UTC()
	life, err := r.totals(ctx, time.Time{})
	if err != nil {
		return domain.SimDashboard{}, err
	}
	aiops.FillRates(&life)
	window, err := r.totals(ctx, since)
	if err != nil {
		return domain.SimDashboard{}, err
	}
	if window.JobsMinute == 0 && !since.IsZero() {
		mins := until.Sub(since).Minutes()
		if mins > 0 {
			window.ThroughputMin = float64(window.JobsSent) / mins
		}
	} else {
		window.ThroughputMin = float64(window.JobsMinute)
	}
	aiops.FillRates(&window)
	life.ThroughputMin = window.ThroughputMin

	series, snaps, err := r.series(ctx, since, until, bucket)
	if err != nil {
		return domain.SimDashboard{}, err
	}
	mix, err := r.mix(ctx, since)
	if err != nil {
		return domain.SimDashboard{}, err
	}

	var first, last domain.SimTotals
	if len(series) > 0 {
		first = totalsFromPoint(series[0])
		last = totalsFromPoint(series[len(series)-1])
		first.CompleteRate = ratioSafe(first.Completed, first.Completed+first.Failed)
		last.CompleteRate = ratioSafe(last.Completed, last.Completed+last.Failed)
		first.Capability = series[0].Capability
		last.Capability = series[len(series)-1].Capability
		first.ThroughputMin = float64(series[0].JobsMinute)
		last.ThroughputMin = float64(series[len(series)-1].JobsMinute)
	}

	return domain.SimDashboard{
		Since:        since,
		Until:        until,
		Window:       windowLabel(until.Sub(since)),
		Bucket:       bucketLabel(bucket),
		Keeping:      true,
		Snapshots:    snaps,
		Lifetime:     life,
		WindowTotals: window,
		Series:       series,
		Mix:          mix,
		Growth:       aiops.Growth(first, last, snaps),
	}, nil
}

func (r *StatsRepo) totals(ctx context.Context, since time.Time) (domain.SimTotals, error) {
	var t domain.SimTotals
	jobSQL := `
		SELECT
			count(*),
			count(*) FILTER (WHERE state = 'completed'),
			count(*) FILTER (WHERE state = 'failed'),
			count(*) FILTER (WHERE state = 'held'),
			count(*) FILTER (WHERE state IN ('held','queued','dispatched','printing')),
			count(*) FILTER (WHERE created_at >= now() - interval '1 minute')
		FROM jobs`
	args := []any{}
	if !since.IsZero() {
		jobSQL += ` WHERE created_at >= $1`
		args = append(args, since)
	}
	if err := r.db.Pool.QueryRow(ctx, jobSQL, args...).Scan(
		&t.JobsSent, &t.Completed, &t.Failed, &t.Held, &t.Active, &t.JobsMinute,
	); err != nil {
		return t, err
	}

	aiSQL := `
		SELECT
			count(*) FILTER (WHERE phase = 'recovered' OR (recovered AND phase IN ('','recovered'))),
			count(*) FILTER (WHERE (phase = 'failed' OR (NOT recovered AND phase IN ('','failed')))
				AND fault NOT ILIKE '%malformed%' AND fault NOT ILIKE '%pdf%' AND fault NOT ILIKE '%RIP%'),
			count(*) FILTER (WHERE phase = 'predicted'),
			count(*) FILTER (WHERE breaker_isolated),
			count(*) FILTER (WHERE phase = 'cleared' OR fault ILIKE '%malformed%' OR fault ILIKE '%pdf%' OR fault ILIKE '%RIP%')
		FROM ai_events
		WHERE phase IN ('', 'recovered', 'failed', 'cleared', 'predicted')`
	aiArgs := []any{}
	if !since.IsZero() {
		aiSQL += ` AND created_at >= $1`
		aiArgs = append(aiArgs, since)
	}
	if err := r.db.Pool.QueryRow(ctx, aiSQL, aiArgs...).Scan(
		&t.AiRecovered, &t.AiFailed, &t.AiPredicted, &t.AiIsolated, &t.AiDocument,
	); err != nil {
		return t, err
	}

	noticeSQL := `SELECT count(*) FROM associate_notices`
	ticketSQL := `SELECT count(*) FROM repair_tickets`
	noticeArgs := []any{}
	ticketArgs := []any{}
	if !since.IsZero() {
		noticeSQL += ` WHERE created_at >= $1`
		ticketSQL += ` WHERE created_at >= $1`
		noticeArgs = append(noticeArgs, since)
		ticketArgs = append(ticketArgs, since)
	}
	if err := r.db.Pool.QueryRow(ctx, noticeSQL, noticeArgs...).Scan(&t.Notices); err != nil {
		return t, err
	}
	if err := r.db.Pool.QueryRow(ctx, ticketSQL, ticketArgs...).Scan(&t.Tickets); err != nil {
		return t, err
	}

	mttrSince := since
	if mttrSince.IsZero() {
		mttrSince = time.Now().UTC().Add(-2 * time.Hour)
	}
	_ = r.db.Pool.QueryRow(ctx, `
		WITH starts AS (
			SELECT job_id, min(created_at) AS noticed_at
			FROM ai_events
			WHERE created_at >= $1::timestamptz - interval '10 minutes'
			  AND phase IN ('noticed', 'remediating')
			  AND coalesce(job_id, '') <> ''
			GROUP BY job_id
		)
		SELECT COALESCE(avg(extract(epoch FROM (e.created_at - s.noticed_at))) FILTER (
			WHERE e.phase = 'recovered' AND s.noticed_at IS NOT NULL AND e.created_at >= s.noticed_at
		), 0)
		FROM ai_events e
		LEFT JOIN starts s ON s.job_id = e.job_id
		WHERE e.created_at >= $1::timestamptz AND e.phase = 'recovered'`, mttrSince).Scan(&t.MTTRSec)
	return t, nil
}

func (r *StatsRepo) series(ctx context.Context, since, until time.Time, bucket time.Duration) ([]domain.SimPoint, int, error) {
	var snaps int
	if err := r.db.Pool.QueryRow(ctx, `SELECT count(*) FROM sim_snapshots WHERE taken_at >= $1`, since).Scan(&snaps); err != nil {
		return nil, 0, err
	}
	if snaps >= 2 {
		rows, err := r.db.Pool.Query(ctx, `
			SELECT
				to_timestamp(floor(extract(epoch FROM taken_at) / $1) * $1) AS bucket,
				max(jobs_total), max(jobs_completed), max(jobs_failed),
				max(ai_recovered), max(ai_predicted), max(ai_isolated),
				avg(capability), max(jobs_minute)
			FROM sim_snapshots
			WHERE taken_at >= $2
			GROUP BY 1
			ORDER BY 1`, int64(bucket.Seconds()), since)
		if err != nil {
			return nil, snaps, err
		}
		defer rows.Close()
		var out []domain.SimPoint
		for rows.Next() {
			var p domain.SimPoint
			if err := rows.Scan(&p.At, &p.JobsSent, &p.Completed, &p.Failed, &p.Recovered, &p.Predicted, &p.Isolated, &p.Capability, &p.JobsMinute); err != nil {
				return nil, snaps, err
			}
			p.At = p.At.UTC()
			out = append(out, p)
		}
		return out, snaps, rows.Err()
	}

	sec := int64(bucket.Seconds())
	jobRows, err := r.db.Pool.Query(ctx, `
		SELECT to_timestamp(floor(extract(epoch FROM created_at) / $1) * $1),
			count(*),
			count(*) FILTER (WHERE state = 'completed'),
			count(*) FILTER (WHERE state = 'failed')
		FROM jobs
		WHERE created_at >= $2
		GROUP BY 1
		ORDER BY 1`, sec, since)
	if err != nil {
		return nil, snaps, err
	}
	defer jobRows.Close()
	index := map[int64]*domain.SimPoint{}
	var order []int64
	for jobRows.Next() {
		var p domain.SimPoint
		if err := jobRows.Scan(&p.At, &p.JobsSent, &p.Completed, &p.Failed); err != nil {
			return nil, snaps, err
		}
		p.At = p.At.UTC()
		key := p.At.Unix()
		index[key] = &p
		order = append(order, key)
	}
	if err := jobRows.Err(); err != nil {
		return nil, snaps, err
	}
	aiRows, err := r.db.Pool.Query(ctx, `
		SELECT to_timestamp(floor(extract(epoch FROM created_at) / $1) * $1),
			count(*) FILTER (WHERE phase = 'recovered' OR (recovered AND phase IN ('','recovered'))),
			count(*) FILTER (WHERE phase = 'predicted'),
			count(*) FILTER (WHERE breaker_isolated)
		FROM ai_events
		WHERE created_at >= $2
		  AND phase IN ('', 'recovered', 'failed', 'cleared', 'predicted')
		GROUP BY 1`, sec, since)
	if err != nil {
		return nil, snaps, err
	}
	defer aiRows.Close()
	for aiRows.Next() {
		var at time.Time
		var recovered, predicted, isolated int
		if err := aiRows.Scan(&at, &recovered, &predicted, &isolated); err != nil {
			return nil, snaps, err
		}
		key := at.UTC().Unix()
		p := index[key]
		if p == nil {
			pt := domain.SimPoint{At: at.UTC()}
			index[key] = &pt
			order = append(order, key)
			p = index[key]
		}
		p.Recovered = recovered
		p.Predicted = predicted
		p.Isolated = isolated
	}
	if err := aiRows.Err(); err != nil {
		return nil, snaps, err
	}
	out := make([]domain.SimPoint, 0, len(order))
	for _, key := range order {
		p := *index[key]
		p.Capability = aiops.CapabilityScore(domain.SimTotals{
			Completed: p.Completed, Failed: p.Failed,
			AiRecovered: p.Recovered, AiPredicted: p.Predicted, AiIsolated: p.Isolated,
		})
		p.JobsMinute = p.JobsSent
		out = append(out, p)
	}
	_ = until
	return out, snaps, nil
}

func (r *StatsRepo) mix(ctx context.Context, since time.Time) ([]domain.SimMix, error) {
	where := ""
	args := []any{}
	if !since.IsZero() {
		where = "WHERE j.created_at >= $1"
		args = append(args, since)
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT kind, label, group_kind, jobs, failed FROM (
			SELECT
				CASE
					WHEN j.title ILIKE '%label%' OR j.paper_size IN ('4x6', '2x1') THEN 'labels'
					WHEN j.title ILIKE '%planner%' OR j.title ILIKE '%schedule%' THEN 'planners'
					WHEN j.title ILIKE '%report%' OR j.title ILIKE '%briefing%' OR j.title ILIKE '%list%'
						OR j.title ILIKE '%slip%' OR j.title ILIKE '%sheet%' THEN 'reports'
					ELSE 'other'
				END AS kind,
				CASE
					WHEN j.title ILIKE '%label%' OR j.paper_size IN ('4x6', '2x1') THEN 'Labels'
					WHEN j.title ILIKE '%planner%' OR j.title ILIKE '%schedule%' THEN 'Planners'
					WHEN j.title ILIKE '%report%' OR j.title ILIKE '%briefing%' OR j.title ILIKE '%list%'
						OR j.title ILIKE '%slip%' OR j.title ILIKE '%sheet%' THEN 'Reports'
					ELSE 'Other'
				END AS label,
				'work' AS group_kind,
				count(*) AS jobs,
				count(*) FILTER (WHERE j.state = 'failed') AS failed
			FROM jobs j `+where+`
			GROUP BY 1, 2
			UNION ALL
			SELECT
				COALESCE(p.device_class, 'unknown'),
				CASE COALESCE(p.device_class, 'unknown')
					WHEN 'laser_mfp' THEN 'Lasers'
					WHEN 'mobile' THEN 'Mobiles'
					WHEN 'industrial' THEN 'Industrial'
					ELSE COALESCE(p.device_class, 'Unknown')
				END,
				'class',
				count(*),
				count(*) FILTER (WHERE j.state = 'failed')
			FROM jobs j
			LEFT JOIN printers p ON p.id = j.printer_id
			`+where+`
			GROUP BY 1, 2
			UNION ALL
			SELECT
				CASE
					WHEN l.location_type = 'dc' THEN 'dc'
					WHEN l.location_type = 'home_office' THEN 'home_office'
					WHEN l.store_format IN ('convenience', 'neighborhood', 'supercenter') THEN l.store_format
					ELSE 'other'
				END,
				CASE
					WHEN l.location_type = 'dc' THEN 'Distribution Center'
					WHEN l.location_type = 'home_office' THEN 'Home Office'
					WHEN l.store_format = 'convenience' THEN 'Convenience'
					WHEN l.store_format = 'neighborhood' THEN 'Neighborhood'
					WHEN l.store_format = 'supercenter' THEN 'Supercenter'
					ELSE 'Other'
				END,
				'env',
				count(*),
				count(*) FILTER (WHERE j.state = 'failed')
			FROM jobs j
			JOIN locations l ON l.id = j.location_id
			`+where+`
			GROUP BY 1, 2
			UNION ALL
			SELECT
				CASE
					WHEN j.submitter_sub LIKE 'admin.%' OR j.submitter_sub LIKE 'lead.%' THEN 'ad'
					WHEN j.submitter_sub LIKE 'coord.%' THEN 'pin'
					ELSE 'badge'
				END,
				CASE
					WHEN j.submitter_sub LIKE 'admin.%' OR j.submitter_sub LIKE 'lead.%' THEN 'AD / OAuth'
					WHEN j.submitter_sub LIKE 'coord.%' THEN 'PIN'
					ELSE 'Badge'
				END,
				'auth',
				count(*),
				count(*) FILTER (WHERE j.state = 'failed')
			FROM jobs j
			`+where+`
			GROUP BY 1, 2
		) t
		ORDER BY group_kind, jobs DESC`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.SimMix
	for rows.Next() {
		var m domain.SimMix
		if err := rows.Scan(&m.ID, &m.Label, &m.Kind, &m.Jobs, &m.Failed); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func totalsFromPoint(p domain.SimPoint) domain.SimTotals {
	return domain.SimTotals{
		JobsSent: p.JobsSent, Completed: p.Completed, Failed: p.Failed,
		AiRecovered: p.Recovered, AiPredicted: p.Predicted, AiIsolated: p.Isolated,
		JobsMinute: p.JobsMinute,
	}
}

func ratioSafe(n, d int) float64 {
	if d <= 0 {
		return 0
	}
	return float64(n) / float64(d)
}
