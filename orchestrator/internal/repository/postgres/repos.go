package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"printforge/orchestrator/internal/domain"
)

type LocationRepo struct{ db *DB }
type NodeRepo struct{ db *DB }
type PrinterRepo struct{ db *DB }
type JobRepo struct{ db *DB }
type AiEventRepo struct{ db *DB }

func NewLocationRepo(db *DB) *LocationRepo { return &LocationRepo{db: db} }
func NewNodeRepo(db *DB) *NodeRepo         { return &NodeRepo{db: db} }
func NewPrinterRepo(db *DB) *PrinterRepo   { return &PrinterRepo{db: db} }
func NewJobRepo(db *DB) *JobRepo           { return &JobRepo{db: db} }
func NewAiEventRepo(db *DB) *AiEventRepo   { return &AiEventRepo{db: db} }

func (r *LocationRepo) List(ctx context.Context) ([]domain.Location, error) {
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, name, location_type, banner, country, region, city, timezone, unit_number, store_format
		FROM locations ORDER BY location_type, name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Location
	for rows.Next() {
		loc, err := scanLocation(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, loc)
	}
	return out, rows.Err()
}

func (r *LocationRepo) Get(ctx context.Context, id string) (domain.Location, error) {
	row := r.db.Pool.QueryRow(ctx, `
		SELECT id, name, location_type, banner, country, region, city, timezone, unit_number, store_format
		FROM locations WHERE id=$1`, id)
	loc, err := scanLocation(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Location{}, fmt.Errorf("location %s not found", id)
	}
	return loc, err
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanLocation(row rowScanner) (domain.Location, error) {
	var loc domain.Location
	var unit sql.NullString
	var format sql.NullString
	err := row.Scan(&loc.ID, &loc.Name, &loc.Type, &loc.Banner, &loc.Country, &loc.Region, &loc.City, &loc.Timezone, &unit, &format)
	loc.UnitNumber = scanNullString(unit)
	loc.StoreFormat = scanNullString(format)
	return loc, err
}

func (r *LocationRepo) Summary(ctx context.Context) (domain.FleetSummary, error) {
	var s domain.FleetSummary
	err := r.db.Pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM nodes),
			(SELECT count(*) FROM nodes WHERE status='enrolled'),
			(SELECT count(*) FROM jobs WHERE state IN ('held','queued','dispatched','printing')),
			(SELECT count(*) FROM printers WHERE circuit_breaker='open'),
			(SELECT count(*) FROM locations),
			(SELECT count(*) FROM printers),
			(SELECT count(*) FROM printers WHERE status <> 'offline' AND circuit_breaker <> 'open'),
			(SELECT count(*) FROM printers WHERE device_class='laser_mfp'),
			(SELECT count(*) FROM printers WHERE device_class='mobile'),
			(SELECT count(*) FROM printers WHERE device_class='industrial')`).Scan(
		&s.TotalNodes, &s.EnrolledNodes, &s.ActiveJobs, &s.OpenCircuitBreakers, &s.LocationCount,
		&s.PrinterTotal, &s.PrinterOnline, &s.LaserCount, &s.MobileCount, &s.IndustrialCount)
	return s, err
}

func (r *LocationRepo) ListPage(ctx context.Context, filter domain.LocationFilter) (domain.LocationPage, error) {
	if filter.Page < 1 {
		filter.Page = 1
	}
	if filter.PageSize < 1 || filter.PageSize > 100 {
		filter.PageSize = 25
	}
	offset := (filter.Page - 1) * filter.PageSize
	typeFilter := string(filter.Type)
	format := filter.Format
	q := filter.Query
	health := string(filter.Health)
	breaker := string(filter.Breaker)
	queue := filter.Queue
	if queue != "active" && queue != "idle" {
		queue = ""
	}
	const siteFrom = `
		FROM locations l
		LEFT JOIN LATERAL (
			SELECT count(*) AS total, count(*) FILTER (WHERE status='enrolled') AS enrolled
			FROM nodes WHERE location_id = l.id
		) n ON true
		LEFT JOIN LATERAL (
			SELECT count(*) AS total,
				count(*) FILTER (WHERE status <> 'offline' AND circuit_breaker <> 'open') AS online,
				count(*) FILTER (WHERE circuit_breaker='open') AS open_breakers,
				count(*) FILTER (WHERE device_class='laser_mfp') AS lasers,
				count(*) FILTER (WHERE device_class='mobile') AS mobiles,
				count(*) FILTER (WHERE device_class='industrial') AS industrial
			FROM printers WHERE location_id = l.id
		) p ON true
		LEFT JOIN LATERAL (
			SELECT count(*) AS active FROM jobs
			WHERE location_id = l.id AND state IN ('held','queued','dispatched','printing')
		) j ON true
		WHERE ($1 = '' OR l.location_type::text = $1)
		  AND ($2 = '' OR l.store_format = $2)
		  AND ($3 = '' OR l.id ILIKE '%'||$3||'%' OR l.name ILIKE '%'||$3||'%' OR l.city ILIKE '%'||$3||'%')
		  AND (
			$4 = '' OR
			($4 = 'offline' AND COALESCE(n.enrolled,0) = 0) OR
			($4 = 'critical' AND COALESCE(n.enrolled,0) > 0 AND COALESCE(p.open_breakers,0) > 0 AND COALESCE(p.online,0) = 0) OR
			($4 = 'degraded' AND COALESCE(n.enrolled,0) > 0 AND COALESCE(p.open_breakers,0) > 0 AND COALESCE(p.online,0) > 0) OR
			($4 = 'healthy' AND COALESCE(n.enrolled,0) > 0 AND COALESCE(p.open_breakers,0) = 0)
		  )
		  AND (
			$5 = '' OR
			($5 = 'open' AND COALESCE(p.open_breakers,0) > 0) OR
			($5 = 'closed' AND COALESCE(p.open_breakers,0) = 0)
		  )
		  AND (
			$6 = '' OR
			($6 = 'active' AND COALESCE(j.active,0) > 0) OR
			($6 = 'idle' AND COALESCE(j.active,0) = 0)
		  )`
	var total int
	if err := r.db.Pool.QueryRow(ctx, `SELECT count(*) `+siteFrom, typeFilter, format, q, health, breaker, queue).Scan(&total); err != nil {
		return domain.LocationPage{}, err
	}
	order := `ORDER BY COALESCE(j.active,0) DESC, l.id`
	if queue == "idle" {
		order = `ORDER BY l.id`
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT l.id, l.name, l.location_type, l.banner, l.country, l.region, l.city, l.timezone, l.unit_number, l.store_format,
			COALESCE(n.total,0), COALESCE(n.enrolled,0),
			COALESCE(p.total,0), COALESCE(p.online,0), COALESCE(p.open_breakers,0),
			COALESCE(p.lasers,0), COALESCE(p.mobiles,0), COALESCE(p.industrial,0),
			COALESCE(j.active,0)
		`+siteFrom+`
		`+order+`
		LIMIT $7 OFFSET $8`, typeFilter, format, q, health, breaker, queue, filter.PageSize, offset)
	if err != nil {
		return domain.LocationPage{}, err
	}
	defer rows.Close()
	page := domain.LocationPage{Total: total, Page: filter.Page, PageSize: filter.PageSize}
	for rows.Next() {
		view, err := scanLocationCard(rows)
		if err != nil {
			return domain.LocationPage{}, err
		}
		page.Items = append(page.Items, view)
	}
	return page, rows.Err()
}

func (r *LocationRepo) ListViews(ctx context.Context, ids []string) ([]domain.LocationView, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT l.id, l.name, l.location_type, l.banner, l.country, l.region, l.city, l.timezone, l.unit_number, l.store_format,
			COALESCE(n.total,0), COALESCE(n.enrolled,0),
			COALESCE(p.total,0), COALESCE(p.online,0), COALESCE(p.open_breakers,0),
			COALESCE(p.lasers,0), COALESCE(p.mobiles,0), COALESCE(p.industrial,0),
			COALESCE(j.active,0)
		FROM locations l
		LEFT JOIN LATERAL (
			SELECT count(*) AS total, count(*) FILTER (WHERE status='enrolled') AS enrolled
			FROM nodes WHERE location_id = l.id
		) n ON true
		LEFT JOIN LATERAL (
			SELECT count(*) AS total,
				count(*) FILTER (WHERE status <> 'offline' AND circuit_breaker <> 'open') AS online,
				count(*) FILTER (WHERE circuit_breaker='open') AS open_breakers,
				count(*) FILTER (WHERE device_class='laser_mfp') AS lasers,
				count(*) FILTER (WHERE device_class='mobile') AS mobiles,
				count(*) FILTER (WHERE device_class='industrial') AS industrial
			FROM printers WHERE location_id = l.id
		) p ON true
		LEFT JOIN LATERAL (
			SELECT count(*) AS active FROM jobs
			WHERE location_id = l.id AND state IN ('held','queued','dispatched','printing')
		) j ON true
		WHERE l.id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.LocationView
	for rows.Next() {
		view, err := scanLocationCard(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, view)
	}
	return out, rows.Err()
}

func scanLocationCard(row rowScanner) (domain.LocationView, error) {
	var loc domain.Location
	var unit, format sql.NullString
	view := domain.LocationView{Enrollment: domain.EnrollmentUnenrolled}
	err := row.Scan(
		&loc.ID, &loc.Name, &loc.Type, &loc.Banner, &loc.Country, &loc.Region, &loc.City, &loc.Timezone, &unit, &format,
		&view.NodeCount, &view.EnrolledNodeCount, &view.PrinterTotal, &view.PrinterOnline, &view.OpenBreakers,
		&view.LaserCount, &view.MobileCount, &view.IndustrialCount, &view.ActiveJobs,
	)
	if err != nil {
		return domain.LocationView{}, err
	}
	loc.UnitNumber = scanNullString(unit)
	loc.StoreFormat = scanNullString(format)
	view.Location = loc
	if view.EnrolledNodeCount > 0 {
		view.Enrollment = domain.EnrollmentEnrolled
	}
	view.Health = domain.DeriveHealth(view)
	return view, nil
}

func (r *NodeRepo) Get(ctx context.Context, id string) (domain.Node, error) {
	row := r.db.Pool.QueryRow(ctx, `
		SELECT id, location_id, status, agent_version, last_seen FROM nodes WHERE id=$1`, id)
	n, err := scanNode(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Node{}, fmt.Errorf("node %s not found", id)
	}
	return n, err
}

func (r *NodeRepo) ListByLocation(ctx context.Context, locationID string) ([]domain.Node, error) {
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, status, agent_version, last_seen FROM nodes WHERE location_id=$1`, locationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectNodes(rows)
}

func (r *NodeRepo) ListAll(ctx context.Context) ([]domain.Node, error) {
	rows, err := r.db.Pool.Query(ctx, `SELECT id, location_id, status, agent_version, last_seen FROM nodes`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectNodes(rows)
}

func (r *NodeRepo) ListSimPage(ctx context.Context, after string, limit int, locType domain.LocationType) ([]domain.SimNode, error) {
	rows, err := r.db.Pool.Query(ctx, `
		SELECT n.id, n.location_id, l.location_type
		FROM nodes n
		JOIN locations l ON l.id = n.location_id
		WHERE ($1 = '' OR n.id > $1)
		  AND ($2 = '' OR l.location_type::text = $2)
		ORDER BY n.id
		LIMIT $3`, after, string(locType), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.SimNode
	for rows.Next() {
		var node domain.SimNode
		if err := rows.Scan(&node.NodeID, &node.LocationID, &node.LocationType); err != nil {
			return nil, err
		}
		out = append(out, node)
	}
	return out, rows.Err()
}

func collectNodes(rows pgx.Rows) ([]domain.Node, error) {
	var out []domain.Node
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func scanNode(row rowScanner) (domain.Node, error) {
	var n domain.Node
	var lastSeen sql.NullTime
	err := row.Scan(&n.ID, &n.LocationID, &n.Status, &n.AgentVersion, &lastSeen)
	if lastSeen.Valid {
		t := lastSeen.Time
		n.LastSeen = &t
	}
	return n, err
}

func (r *NodeRepo) UpsertEnrolled(ctx context.Context, node domain.Node) error {
	_, err := r.db.Pool.Exec(ctx, `
		INSERT INTO nodes (id, location_id, status, agent_version, last_seen)
		VALUES ($1,$2,'enrolled',$3, now())
		ON CONFLICT (id) DO UPDATE SET
			location_id = EXCLUDED.location_id,
			status = 'enrolled',
			agent_version = EXCLUDED.agent_version,
			last_seen = now()`,
		node.ID, node.LocationID, node.AgentVersion)
	return err
}

func (r *NodeRepo) Touch(ctx context.Context, id, agentVersion string) error {
	_, err := r.db.Pool.Exec(ctx, `
		UPDATE nodes SET last_seen=now(), agent_version=COALESCE(NULLIF($2,''), agent_version), status='enrolled'
		WHERE id=$1`, id, agentVersion)
	return err
}

func (r *PrinterRepo) MixByLocation(ctx context.Context, locationID string) (domain.PrinterPage, error) {
	var page domain.PrinterPage
	err := r.db.Pool.QueryRow(ctx, `
		SELECT count(*),
			count(*) FILTER (WHERE status <> 'offline' AND circuit_breaker <> 'open'),
			count(*) FILTER (WHERE circuit_breaker='open'),
			count(*) FILTER (WHERE device_class='laser_mfp'),
			count(*) FILTER (WHERE device_class='mobile'),
			count(*) FILTER (WHERE device_class='industrial')
		FROM printers WHERE location_id=$1`, locationID).Scan(
		&page.Total, &page.Online, &page.OpenBreakers, &page.LaserCount, &page.MobileCount, &page.IndustrialCount)
	return page, err
}

func (r *PrinterRepo) ListPage(ctx context.Context, filter domain.PrinterFilter) (domain.PrinterPage, error) {
	if filter.Page < 1 {
		filter.Page = 1
	}
	if filter.PageSize < 1 || filter.PageSize > 100 {
		filter.PageSize = 25
	}
	mix, err := r.MixByLocation(ctx, filter.LocationID)
	if err != nil {
		return domain.PrinterPage{}, err
	}
	var total int
	if err := r.db.Pool.QueryRow(ctx, `
		SELECT count(*) FROM printers
		WHERE location_id=$1
		  AND ($2 = '' OR device_class=$2)
		  AND ($3 = '' OR id ILIKE '%'||$3||'%' OR name ILIKE '%'||$3||'%' OR model ILIKE '%'||$3||'%' OR vendor ILIKE '%'||$3||'%')
		  AND ($4 = '' OR status::text = $4)
		  AND ($5 = '' OR circuit_breaker::text = $5)`,
		filter.LocationID, filter.DeviceClass, filter.Query, string(filter.Status), string(filter.Breaker)).Scan(&total); err != nil {
		return domain.PrinterPage{}, err
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth
		FROM printers
		WHERE location_id=$1
		  AND ($2 = '' OR device_class=$2)
		  AND ($3 = '' OR id ILIKE '%'||$3||'%' OR name ILIKE '%'||$3||'%' OR model ILIKE '%'||$3||'%' OR vendor ILIKE '%'||$3||'%')
		  AND ($4 = '' OR status::text = $4)
		  AND ($5 = '' OR circuit_breaker::text = $5)
		ORDER BY device_class, id
		LIMIT $6 OFFSET $7`,
		filter.LocationID, filter.DeviceClass, filter.Query, string(filter.Status), string(filter.Breaker), filter.PageSize, (filter.Page-1)*filter.PageSize)
	if err != nil {
		return domain.PrinterPage{}, err
	}
	defer rows.Close()
	items, err := collectPrinters(rows)
	if err != nil {
		return domain.PrinterPage{}, err
	}
	return domain.PrinterPage{
		Items:           items,
		Total:           total,
		Page:            filter.Page,
		PageSize:        filter.PageSize,
		Online:          mix.Online,
		OpenBreakers:    mix.OpenBreakers,
		LaserCount:      mix.LaserCount,
		MobileCount:     mix.MobileCount,
		IndustrialCount: mix.IndustrialCount,
	}, nil
}

func (r *PrinterRepo) ListByLocation(ctx context.Context, locationID string) ([]domain.Printer, error) {
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth
		FROM printers WHERE location_id=$1 ORDER BY name`, locationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectPrinters(rows)
}

func (r *PrinterRepo) ListByNodeIDs(ctx context.Context, nodeIDs []string) ([]domain.Printer, error) {
	if len(nodeIDs) == 0 {
		return nil, nil
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth
		FROM printers WHERE node_id = ANY($1) ORDER BY id`, nodeIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectPrinters(rows)
}

func (r *PrinterRepo) ListAll(ctx context.Context) ([]domain.Printer, error) {
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth
		FROM printers ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectPrinters(rows)
}

func (r *PrinterRepo) SampleOnline(ctx context.Context, locationID string, locType domain.LocationType, n int) ([]domain.Printer, error) {
	if n < 1 {
		n = 1
	}
	if n > 500 {
		n = 500
	}
	if locationID != "" || locType != "" {
		rows, err := r.db.Pool.Query(ctx, `
			SELECT id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth
			FROM printers
			WHERE status <> 'offline'
			  AND ($1 = '' OR location_id = $1)
			  AND ($2 = '' OR location_id IN (SELECT id FROM locations WHERE location_type::text = $2))
			ORDER BY random()
			LIMIT $3`, locationID, string(locType), n)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return collectPrinters(rows)
	}
	return r.sampleEstate(ctx, n)
}

func (r *PrinterRepo) sampleEstate(ctx context.Context, n int) ([]domain.Printer, error) {
	type bucket struct {
		locType string
		format  string
		share   int
	}
	buckets := []bucket{
		{"store", "convenience", 18},
		{"store", "neighborhood", 18},
		{"store", "supercenter", 18},
		{"dc", "", 34},
		{"home_office", "", 12},
	}
	var out []domain.Printer
	for _, b := range buckets {
		want := n * b.share / 100
		if want < 8 {
			want = 8
		}
		const perSite = 2
		sites := (want + perSite - 1) / perSite
		if sites < 4 {
			sites = 4
		}
		rows, err := r.db.Pool.Query(ctx, `
			WITH sites AS (
				SELECT id FROM locations
				WHERE location_type::text = $1
				  AND ($2 = '' OR store_format = $2)
				ORDER BY random()
				LIMIT $3
			)
			SELECT p.id, p.location_id, p.node_id, p.name, p.model, p.vendor, p.device_class, p.channel, p.weblink_url, p.queue_name, p.status, p.circuit_breaker, p.capabilities, p.queue_depth
			FROM sites s
			JOIN LATERAL (
				SELECT id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth
				FROM printers
				WHERE location_id = s.id AND status <> 'offline'
				ORDER BY random()
				LIMIT 2
			) p ON true`, b.locType, b.format, sites)
		if err != nil {
			return nil, err
		}
		part, err := collectPrinters(rows)
		rows.Close()
		if err != nil {
			return nil, err
		}
		if len(part) > want {
			part = part[:want]
		}
		out = append(out, part...)
	}
	if len(out) > 0 {
		return out, nil
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth
		FROM printers
		WHERE status <> 'offline'
		ORDER BY random()
		LIMIT $1`, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectPrinters(rows)
}

func (r *PrinterRepo) Get(ctx context.Context, id string) (domain.Printer, error) {
	row := r.db.Pool.QueryRow(ctx, `
		SELECT id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth
		FROM printers WHERE id=$1`, id)
	p, err := scanPrinter(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Printer{}, fmt.Errorf("printer %s not found", id)
	}
	if err != nil {
		return domain.Printer{}, err
	}
	_ = r.attachMgmt(ctx, &p)
	return p, nil
}

func collectPrinters(rows pgx.Rows) ([]domain.Printer, error) {
	var out []domain.Printer
	for rows.Next() {
		p, err := scanPrinter(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func scanPrinter(row rowScanner) (domain.Printer, error) {
	var p domain.Printer
	var nodeID, weblink sql.NullString
	err := row.Scan(&p.ID, &p.LocationID, &nodeID, &p.Name, &p.Model, &p.Vendor, &p.DeviceClass, &p.Channel, &weblink, &p.QueueName, &p.Status, &p.CircuitBreaker, &p.Capabilities, &p.QueueDepth)
	p.NodeID = scanNullString(nodeID)
	p.WeblinkURL = scanNullString(weblink)
	return p, err
}

func scanPrinterWaiting(row rowScanner, waiting *int) (domain.Printer, error) {
	var p domain.Printer
	var nodeID, weblink sql.NullString
	err := row.Scan(&p.ID, &p.LocationID, &nodeID, &p.Name, &p.Model, &p.Vendor, &p.DeviceClass, &p.Channel, &weblink, &p.QueueName, &p.Status, &p.CircuitBreaker, &p.Capabilities, &p.QueueDepth, waiting)
	p.NodeID = scanNullString(nodeID)
	p.WeblinkURL = scanNullString(weblink)
	return p, err
}

const printerUpsertSQL = `
	INSERT INTO printers (id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth, updated_at)
	VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14, now())
	ON CONFLICT (id) DO UPDATE SET
		node_id=EXCLUDED.node_id,
		name=EXCLUDED.name,
		model=EXCLUDED.model,
		vendor=COALESCE(NULLIF(EXCLUDED.vendor,''), printers.vendor),
		device_class=COALESCE(NULLIF(EXCLUDED.device_class,''), printers.device_class),
		channel=COALESCE(NULLIF(EXCLUDED.channel,''), printers.channel),
		weblink_url=COALESCE(EXCLUDED.weblink_url, printers.weblink_url),
		queue_name=EXCLUDED.queue_name,
		status=EXCLUDED.status,
		circuit_breaker=EXCLUDED.circuit_breaker,
		capabilities=EXCLUDED.capabilities,
		queue_depth=EXCLUDED.queue_depth,
		updated_at=now()`

func (r *PrinterRepo) UpsertInventory(ctx context.Context, printers []domain.Printer) error {
	if len(printers) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, p := range printers {
		batch.Queue(printerUpsertSQL,
			p.ID, p.LocationID, p.NodeID, p.Name, p.Model, p.Vendor, p.DeviceClass, p.Channel, p.WeblinkURL, p.QueueName, p.Status, p.CircuitBreaker, p.Capabilities, p.QueueDepth)
	}
	br := r.db.Pool.SendBatch(ctx, batch)
	defer br.Close()
	for range printers {
		if _, err := br.Exec(); err != nil {
			return err
		}
	}
	return nil
}

func (r *PrinterRepo) ApplyHeartbeat(ctx context.Context, printers []domain.Printer) error {
	if len(printers) == 0 {
		return nil
	}
	ids := make([]string, len(printers))
	statuses := make([]string, len(printers))
	breakers := make([]string, len(printers))
	depths := make([]int32, len(printers))
	for i, p := range printers {
		ids[i] = p.ID
		statuses[i] = string(p.Status)
		if statuses[i] == "" {
			statuses[i] = string(domain.PrinterIdle)
		}
		breakers[i] = string(p.CircuitBreaker)
		if breakers[i] == "" {
			breakers[i] = string(domain.BreakerClosed)
		}
		depths[i] = int32(p.QueueDepth)
	}
	_, err := r.db.Pool.Exec(ctx, `
		UPDATE printers AS p
		SET status = v.status::printer_status,
			circuit_breaker = v.breaker::circuit_breaker_state,
			queue_depth = v.depth,
			updated_at = now()
		FROM unnest($1::text[], $2::text[], $3::text[], $4::int[]) AS v(id, status, breaker, depth)
		WHERE p.id = v.id
		  AND (p.mgmt_hold_until IS NULL OR p.mgmt_hold_until < now())`, ids, statuses, breakers, depths)
	return err
}

func (r *PrinterRepo) MarkNodeOnline(ctx context.Context, nodeID string) error {
	_, err := r.db.Pool.Exec(ctx, `
		UPDATE printers
		SET status = CASE WHEN status = 'offline' THEN 'idle' ELSE status END,
			updated_at = now()
		WHERE node_id = $1`, nodeID)
	return err
}

func (r *PrinterRepo) UpdateBreaker(ctx context.Context, printerID string, state domain.CircuitBreakerState) error {
	_, err := r.db.Pool.Exec(ctx, `UPDATE printers SET circuit_breaker=$2, updated_at=now() WHERE id=$1`, printerID, state)
	return err
}

func (r *PrinterRepo) UpdateStatus(ctx context.Context, printerID string, status domain.PrinterStatus, queueDepth int) error {
	_, err := r.db.Pool.Exec(ctx, `UPDATE printers SET status=$2, queue_depth=$3, updated_at=now() WHERE id=$1`, printerID, status, queueDepth)
	return err
}

func (r *JobRepo) Create(ctx context.Context, job domain.Job) error {
	_, err := r.db.Pool.Exec(ctx, `
		INSERT INTO jobs (id, location_id, printer_id, node_id, state, object_key, content_type, submitter_sub, duplex, color, copies, paper_size, staple, title)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
		job.ID, job.LocationID, job.PrinterID, job.NodeID, job.State, job.ObjectKey, job.ContentType, job.SubmitterSub,
		job.Options.Duplex, job.Options.Color, job.Options.Copies, job.Options.PaperSize, job.Options.Staple, job.Title)
	return err
}

func (r *JobRepo) Get(ctx context.Context, id string) (domain.Job, error) {
	row := r.db.Pool.QueryRow(ctx, `
		SELECT id, location_id, printer_id, node_id, state, object_key, content_type, submitter_sub, duplex, color, copies, paper_size, staple, title, error_message, ai_phase, created_at, updated_at
		FROM jobs WHERE id=$1`, id)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Job{}, fmt.Errorf("job %s not found", id)
	}
	return j, err
}

func (r *JobRepo) UpdateState(ctx context.Context, id string, state domain.JobState, errMsg string) error {
	_, err := r.db.Pool.Exec(ctx, `UPDATE jobs SET state=$2, error_message=$3, updated_at=now() WHERE id=$1`, id, state, errMsg)
	return err
}

func (r *JobRepo) Requeue(ctx context.Context, id string) (domain.Job, error) {
	row := r.db.Pool.QueryRow(ctx, `
		UPDATE jobs
		SET state='queued', error_message='', ai_phase='', attempts=attempts+1, updated_at=now()
		WHERE id=$1
		RETURNING id, location_id, printer_id, node_id, state, object_key, content_type, submitter_sub, duplex, color, copies, paper_size, staple, title, error_message, ai_phase, created_at, updated_at`, id)
	job, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Job{}, fmt.Errorf("job %s not found", id)
	}
	return job, err
}

func (r *JobRepo) CancelActive(ctx context.Context, printerID, note string) (int, error) {
	if note == "" {
		note = "canceled by operator"
	}
	tag, err := r.db.Pool.Exec(ctx, `
		UPDATE jobs
		SET state='canceled', error_message=$2, updated_at=now()
		WHERE printer_id=$1 AND state IN ('held','queued','dispatched','printing')`, printerID, note)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

func (r *JobRepo) ListActive(ctx context.Context) ([]domain.Job, error) {
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, printer_id, node_id, state, object_key, content_type, submitter_sub, duplex, color, copies, paper_size, staple, title, error_message, ai_phase, created_at, updated_at
		FROM jobs WHERE state IN ('queued','dispatched','printing')`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectJobs(rows)
}

func (r *JobRepo) ListQueuedForNode(ctx context.Context, nodeID string) ([]domain.Job, error) {
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, printer_id, node_id, state, object_key, content_type, submitter_sub, duplex, color, copies, paper_size, staple, title, error_message, ai_phase, created_at, updated_at
		FROM jobs
		WHERE state='queued' AND (node_id=$1 OR node_id IS NULL AND printer_id IN (SELECT id FROM printers WHERE node_id=$1))
		ORDER BY created_at
		LIMIT 40`, nodeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectJobs(rows)
}

func (r *JobRepo) ListRecent(ctx context.Context, limit int) ([]domain.Job, error) {
	page, err := r.ListPage(ctx, domain.JobFilter{Page: 1, PageSize: limit})
	if err != nil {
		return nil, err
	}
	return page.Items, nil
}

func (r *JobRepo) ListPage(ctx context.Context, filter domain.JobFilter) (domain.JobPage, error) {
	if filter.Page < 1 {
		filter.Page = 1
	}
	if filter.PageSize < 1 || filter.PageSize > 100 {
		filter.PageSize = 25
	}
	state := filter.State
	switch state {
	case "", "waiting", "printing", "failed", "completed", "canceled", "stuck",
		"queued", "dispatched", "held", "awaiting", "active", "recent":
	default:
		state = ""
	}
	if state == "awaiting" {
		state = "held"
	}
	work := filter.Work
	switch work {
	case "labels", "planners", "reports", "other":
	default:
		work = ""
	}
	deviceClass := filter.DeviceClass
	switch deviceClass {
	case "laser_mfp", "mobile", "industrial":
	default:
		deviceClass = ""
	}
	auth := filter.Auth
	switch auth {
	case "badge", "pin", "ad":
	default:
		auth = ""
	}
	env := filter.Env
	switch env {
	case "convenience", "neighborhood", "supercenter", "dc", "home_office", "other":
	default:
		env = ""
	}
	const jobFrom = `
		FROM jobs j
		LEFT JOIN printers p ON p.id = j.printer_id
		LEFT JOIN locations l ON l.id = j.location_id
		WHERE ($1 = '' OR j.location_id = $1)
		  AND ($2 = '' OR j.printer_id = $2)
		  AND (
			$3 = '' OR
			($3 = 'waiting' AND j.state IN ('queued','dispatched')) OR
			($3 = 'held' AND j.state = 'held') OR
			($3 = 'active' AND j.state IN ('held','queued','dispatched','printing')) OR
			($3 = 'recent' AND j.created_at >= now() - interval '1 minute') OR
			($3 = 'stuck' AND j.state IN ('queued','dispatched','printing') AND j.updated_at < now() - interval '20 seconds') OR
			($3 <> 'waiting' AND $3 <> 'stuck' AND $3 <> 'held' AND $3 <> 'active' AND $3 <> 'recent' AND j.state::text = $3)
		  )
		  AND (
			$4 = '' OR
			($4 = 'labels' AND (j.title ILIKE '%label%' OR j.paper_size IN ('4x6', '2x1'))) OR
			($4 = 'planners' AND (j.title ILIKE '%planner%' OR j.title ILIKE '%schedule%')) OR
			($4 = 'reports' AND (j.title ILIKE '%report%' OR j.title ILIKE '%briefing%' OR j.title ILIKE '%list%' OR j.title ILIKE '%slip%' OR j.title ILIKE '%sheet%')) OR
			($4 = 'other' AND NOT (
				j.title ILIKE '%label%' OR j.paper_size IN ('4x6', '2x1') OR
				j.title ILIKE '%planner%' OR j.title ILIKE '%schedule%' OR
				j.title ILIKE '%report%' OR j.title ILIKE '%briefing%' OR j.title ILIKE '%list%' OR j.title ILIKE '%slip%' OR j.title ILIKE '%sheet%'
			))
		  )
		  AND ($5 = '' OR COALESCE(p.device_class, '') = $5)
		  AND (
			$6 = '' OR
			($6 = 'ad' AND (j.submitter_sub LIKE 'admin.%' OR j.submitter_sub LIKE 'lead.%')) OR
			($6 = 'pin' AND j.submitter_sub LIKE 'coord.%') OR
			($6 = 'badge' AND j.submitter_sub NOT LIKE 'admin.%' AND j.submitter_sub NOT LIKE 'lead.%' AND j.submitter_sub NOT LIKE 'coord.%')
		  )
		  AND (
			$7 = '' OR
			($7 = 'dc' AND l.location_type = 'dc') OR
			($7 = 'home_office' AND l.location_type = 'home_office') OR
			($7 IN ('convenience','neighborhood','supercenter') AND l.store_format = $7) OR
			($7 = 'other' AND COALESCE(l.location_type::text,'') NOT IN ('dc','home_office')
				AND COALESCE(l.store_format,'') NOT IN ('convenience','neighborhood','supercenter'))
		  )`
	page := domain.JobPage{Page: filter.Page, PageSize: filter.PageSize}
	if filter.ItemsOnly {
		rows, err := r.db.Pool.Query(ctx, `
			SELECT j.id, j.location_id, j.printer_id, j.node_id, j.state, j.object_key, j.content_type, j.submitter_sub, j.duplex, j.color, j.copies, j.paper_size, j.staple, j.title, j.error_message, j.ai_phase, j.created_at, j.updated_at
			`+jobFrom+`
			ORDER BY j.created_at DESC
			LIMIT $8 OFFSET $9`,
			filter.LocationID, filter.PrinterID, state, work, deviceClass, auth, env, filter.PageSize, (filter.Page-1)*filter.PageSize)
		if err != nil {
			return domain.JobPage{}, err
		}
		defer rows.Close()
		items, err := collectJobs(rows)
		if err != nil {
			return domain.JobPage{}, err
		}
		page.Items = items
		return page, nil
	}
	if err := r.db.Pool.QueryRow(ctx, `
		SELECT
			count(*) FILTER (
				WHERE ($1 = '' OR location_id = $1) AND ($2 = '' OR printer_id = $2)
			),
			count(*) FILTER (
				WHERE ($1 = '' OR location_id = $1) AND ($2 = '' OR printer_id = $2)
				  AND state = 'held'
			),
			count(*) FILTER (
				WHERE ($1 = '' OR location_id = $1) AND ($2 = '' OR printer_id = $2)
				  AND state IN ('queued','dispatched')
			),
			count(*) FILTER (
				WHERE ($1 = '' OR location_id = $1) AND ($2 = '' OR printer_id = $2)
				  AND state = 'printing'
			),
			count(*) FILTER (
				WHERE ($1 = '' OR location_id = $1) AND ($2 = '' OR printer_id = $2)
				  AND state = 'failed'
			),
			count(*) FILTER (
				WHERE ($1 = '' OR location_id = $1) AND ($2 = '' OR printer_id = $2)
				  AND state = 'completed'
			),
			count(*) FILTER (
				WHERE ($1 = '' OR location_id = $1) AND ($2 = '' OR printer_id = $2)
				  AND state = 'canceled'
			),
			count(*) FILTER (
				WHERE ($1 = '' OR location_id = $1) AND ($2 = '' OR printer_id = $2)
				  AND state IN ('queued','dispatched','printing')
				  AND updated_at < now() - interval '20 seconds'
			)
		FROM jobs`, filter.LocationID, filter.PrinterID).Scan(
		&page.Total, &page.Held, &page.Waiting, &page.Printing, &page.Failed, &page.Completed, &page.Canceled, &page.Stuck,
	); err != nil {
		return domain.JobPage{}, err
	}
	var filtered int
	if err := r.db.Pool.QueryRow(ctx, `SELECT count(*) `+jobFrom, filter.LocationID, filter.PrinterID, state, work, deviceClass, auth, env).Scan(&filtered); err != nil {
		return domain.JobPage{}, err
	}
	if state != "" || work != "" || deviceClass != "" || auth != "" || env != "" {
		page.Total = filtered
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT j.id, j.location_id, j.printer_id, j.node_id, j.state, j.object_key, j.content_type, j.submitter_sub, j.duplex, j.color, j.copies, j.paper_size, j.staple, j.title, j.error_message, j.ai_phase, j.created_at, j.updated_at
		`+jobFrom+`
		ORDER BY j.created_at DESC
		LIMIT $8 OFFSET $9`,
		filter.LocationID, filter.PrinterID, state, work, deviceClass, auth, env, filter.PageSize, (filter.Page-1)*filter.PageSize)
	if err != nil {
		return domain.JobPage{}, err
	}
	defer rows.Close()
	items, err := collectJobs(rows)
	if err != nil {
		return domain.JobPage{}, err
	}
	page.Items = items
	return page, nil
}

func (r *JobRepo) AssignNode(ctx context.Context, jobID, nodeID string) error {
	_, err := r.db.Pool.Exec(ctx, `UPDATE jobs SET node_id=$2, state='dispatched', updated_at=now() WHERE id=$1`, jobID, nodeID)
	return err
}

func (r *JobRepo) SetAiPhase(ctx context.Context, jobID, printerID, phase string) error {
	if phase == "" {
		return nil
	}
	if jobID != "" {
		if _, err := r.db.Pool.Exec(ctx, `UPDATE jobs SET ai_phase=$2, updated_at=now() WHERE id=$1`, jobID, phase); err != nil {
			return err
		}
	}
	if printerID == "" {
		return nil
	}
	_, err := r.db.Pool.Exec(ctx, `
		UPDATE jobs
		SET ai_phase=$2, updated_at=now()
		WHERE printer_id=$1
		  AND state IN ('queued','dispatched','printing')
		  AND ($3 = '' OR id <> $3)`, printerID, phase, jobID)
	return err
}

func (r *JobRepo) ListHealable(ctx context.Context, limit int) ([]domain.Job, error) {
	if limit < 1 || limit > 200 {
		limit = 80
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, printer_id, node_id, state, object_key, content_type, submitter_sub, duplex, color, copies, paper_size, staple, title, error_message, ai_phase, created_at, updated_at
		FROM jobs
		WHERE state IN ('queued','dispatched','printing')
		  AND (state = 'queued' OR updated_at < now() - interval '20 seconds')
		ORDER BY updated_at
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

func (r *JobRepo) ListHeldForUser(ctx context.Context, locationID, subject string) ([]domain.Job, error) {
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, printer_id, node_id, state, object_key, content_type, submitter_sub, duplex, color, copies, paper_size, staple, title, error_message, ai_phase, created_at, updated_at
		FROM jobs
		WHERE location_id=$1 AND submitter_sub=$2 AND state='held'
		ORDER BY created_at`, locationID, subject)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectJobs(rows)
}

func (r *JobRepo) ListOverflowable(ctx context.Context, minWaiting, limit int) ([]domain.OverflowQueue, error) {
	if minWaiting < 3 {
		minWaiting = 6
	}
	if limit < 1 || limit > 80 {
		limit = 40
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT printer_id, location_id, count(*)
		FROM jobs
		WHERE state IN ('held','queued','dispatched')
		GROUP BY printer_id, location_id
		HAVING count(*) >= $1
		ORDER BY count(*) DESC
		LIMIT $2`, minWaiting, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.OverflowQueue
	for rows.Next() {
		var q domain.OverflowQueue
		if err := rows.Scan(&q.PrinterID, &q.LocationID, &q.Waiting); err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

func (r *JobRepo) Overflow(ctx context.Context, fromPrinterID, toPrinterID, toNodeID, note string, keep int) ([]domain.Job, error) {
	if keep < 1 {
		keep = 2
	}
	rows, err := r.db.Pool.Query(ctx, `
		WITH ranked AS (
			SELECT id, row_number() OVER (ORDER BY created_at) AS rn
			FROM jobs
			WHERE printer_id=$1 AND state IN ('held','queued','dispatched')
		)
		UPDATE jobs j
		SET printer_id=$2, node_id=$3, error_message=$4, updated_at=now()
		FROM ranked
		WHERE j.id = ranked.id AND ranked.rn > $5
		RETURNING j.id, j.location_id, j.printer_id, j.node_id, j.state, j.object_key, j.content_type, j.submitter_sub, j.duplex, j.color, j.copies, j.paper_size, j.staple, j.title, j.error_message, j.ai_phase, j.created_at, j.updated_at`,
		fromPrinterID, toPrinterID, toNodeID, note, keep)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectJobs(rows)
}

func (r *JobRepo) Rebind(ctx context.Context, jobID, printerID, nodeID string) error {
	_, err := r.db.Pool.Exec(ctx, `
		UPDATE jobs SET printer_id=$2, node_id=$3, updated_at=now() WHERE id=$1`, jobID, printerID, nodeID)
	return err
}

func (r *JobRepo) BumpAttempt(ctx context.Context, jobID string) (int, error) {
	var n int
	err := r.db.Pool.QueryRow(ctx, `
		UPDATE jobs SET attempts=attempts+1, updated_at=now() WHERE id=$1 RETURNING attempts`, jobID).Scan(&n)
	return n, err
}

func (r *JobRepo) ExpireHeld(ctx context.Context, olderThan time.Duration) (int64, error) {
	if olderThan < time.Minute {
		olderThan = 20 * time.Minute
	}
	tag, err := r.db.Pool.Exec(ctx, `
		UPDATE jobs
		SET state='failed', error_message='secure release timed out', updated_at=now()
		WHERE state='held' AND created_at < now() - make_interval(secs => $1)`, int(olderThan.Seconds()))
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func collectJobs(rows pgx.Rows) ([]domain.Job, error) {
	var out []domain.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

func scanJob(row rowScanner) (domain.Job, error) {
	var j domain.Job
	var nodeID sql.NullString
	err := row.Scan(
		&j.ID, &j.LocationID, &j.PrinterID, &nodeID, &j.State, &j.ObjectKey, &j.ContentType, &j.SubmitterSub,
		&j.Options.Duplex, &j.Options.Color, &j.Options.Copies, &j.Options.PaperSize, &j.Options.Staple,
		&j.Title, &j.ErrorMessage, &j.AiPhase, &j.CreatedAt, &j.UpdatedAt,
	)
	j.NodeID = scanNullString(nodeID)
	return j, err
}

func (r *PrinterRepo) NearestAvailable(ctx context.Context, locationID, printerID, deviceClass string) (domain.Printer, error) {
	row := r.db.Pool.QueryRow(ctx, `
		SELECT id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth
		FROM printers
		WHERE location_id = $1
		  AND id <> $2
		  AND circuit_breaker = 'closed'
		  AND status <> 'offline'
		ORDER BY
		  CASE WHEN device_class = $3 THEN 0 ELSE 1 END,
		  queue_depth ASC,
		  id ASC
		LIMIT 1`, locationID, printerID, deviceClass)
	p, err := scanPrinter(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Printer{}, fmt.Errorf("no available alternative at %s", locationID)
	}
	return p, err
}

func (r *PrinterRepo) SpillTarget(ctx context.Context, locationID, printerID, deviceClass string, maxWaiting int) (domain.Printer, int, error) {
	if maxWaiting < 1 {
		maxWaiting = 8
	}
	row := r.db.Pool.QueryRow(ctx, `
		SELECT p.id, p.location_id, p.node_id, p.name, p.model, p.vendor, p.device_class, p.channel,
		       p.weblink_url, p.queue_name, p.status, p.circuit_breaker, p.capabilities, p.queue_depth,
		       COALESCE(w.waiting, 0)
		FROM printers p
		LEFT JOIN (
			SELECT printer_id, count(*) AS waiting
			FROM jobs
			WHERE state IN ('held', 'queued', 'dispatched')
			GROUP BY printer_id
		) w ON w.printer_id = p.id
		WHERE p.location_id = $1
		  AND p.id <> $2
		  AND p.device_class = $3
		  AND p.circuit_breaker = 'closed'
		  AND p.status <> 'offline'
		  AND COALESCE(w.waiting, 0) < $4
		ORDER BY COALESCE(w.waiting, 0) ASC, p.id ASC
		LIMIT 1`, locationID, printerID, deviceClass, maxWaiting)
	var waiting int
	p, err := scanPrinterWaiting(row, &waiting)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Printer{}, 0, fmt.Errorf("no quiet alternative at %s", locationID)
	}
	return p, waiting, err
}

func (r *AiEventRepo) CreateEvent(ctx context.Context, event domain.AiEvent) error {
	_, err := r.db.Pool.Exec(ctx, `
		INSERT INTO ai_events (
			id, location_id, node_id, printer_id, job_id, fault, diagnosis, actions, steps,
			recovered, unrecoverable_confidence, breaker_isolated, phase
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
		event.ID, event.LocationID, event.NodeID, event.PrinterID, nullIfEmpty(event.JobID),
		event.Fault, event.Diagnosis, event.Actions, event.Steps,
		event.Recovered, event.UnrecoverableConfidence, event.BreakerIsolated, event.Phase)
	return err
}

func (r *AiEventRepo) CreateNotice(ctx context.Context, notice domain.AssociateNotice) error {
	_, err := r.db.Pool.Exec(ctx, `
		INSERT INTO associate_notices (
			id, location_id, job_id, printer_id, printer_name, submitter_sub, title, message,
			alternative_printer_id, alternative_printer_name, ai_event_id
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		notice.ID, notice.LocationID, nullIfEmpty(notice.JobID), notice.PrinterID, notice.PrinterName,
		notice.SubmitterSub, notice.Title, notice.Message,
		nullIfEmpty(notice.AlternativePrinterID), nullIfEmpty(notice.AlternativePrinterName),
		nullIfEmpty(notice.AiEventID))
	return err
}

func (r *AiEventRepo) HasRecentNotice(ctx context.Context, printerID string, within time.Duration) (bool, error) {
	if within < time.Minute {
		within = 3 * time.Minute
	}
	var exists bool
	err := r.db.Pool.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM associate_notices
			WHERE printer_id=$1 AND created_at > now() - make_interval(secs => $2)
		)`, printerID, int(within.Seconds())).Scan(&exists)
	return exists, err
}

func (r *AiEventRepo) ListByLocation(ctx context.Context, locationID string, limit int) (domain.AiEventPage, error) {
	if limit < 1 || limit > 100 {
		limit = 40
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT e.id, e.location_id, e.node_id, e.printer_id, COALESCE(e.job_id,''), e.fault, e.diagnosis,
		       e.actions, e.steps, e.recovered, e.unrecoverable_confidence, e.breaker_isolated, COALESCE(NULLIF(e.phase,''), CASE WHEN e.recovered THEN 'recovered' WHEN e.breaker_isolated THEN 'failed' ELSE 'failed' END), e.created_at,
		       COALESCE(j.submitter_sub,''), COALESCE(n.alternative_printer_id,''), COALESCE(n.alternative_printer_name,'')
		FROM ai_events e
		LEFT JOIN jobs j ON j.id = e.job_id
		LEFT JOIN LATERAL (
			SELECT alternative_printer_id, alternative_printer_name
			FROM associate_notices
			WHERE ai_event_id = e.id
			ORDER BY created_at DESC
			LIMIT 1
		) n ON true
		WHERE e.location_id = $1
		ORDER BY e.created_at DESC
		LIMIT $2`, locationID, limit)
	if err != nil {
		return domain.AiEventPage{}, err
	}
	defer rows.Close()
	var events []domain.AiEvent
	for rows.Next() {
		var ev domain.AiEvent
		if err := rows.Scan(
			&ev.ID, &ev.LocationID, &ev.NodeID, &ev.PrinterID, &ev.JobID, &ev.Fault, &ev.Diagnosis,
			&ev.Actions, &ev.Steps, &ev.Recovered, &ev.UnrecoverableConfidence, &ev.BreakerIsolated, &ev.Phase, &ev.CreatedAt,
			&ev.SubmitterSub, &ev.AlternativePrinterID, &ev.AlternativePrinterName,
		); err != nil {
			return domain.AiEventPage{}, err
		}
		events = append(events, ev)
	}
	if err := rows.Err(); err != nil {
		return domain.AiEventPage{}, err
	}

	nRows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, COALESCE(job_id,''), printer_id, printer_name, submitter_sub, title, message,
		       COALESCE(alternative_printer_id,''), COALESCE(alternative_printer_name,''), COALESCE(ai_event_id,''), created_at
		FROM associate_notices
		WHERE location_id = $1
		ORDER BY created_at DESC
		LIMIT $2`, locationID, limit)
	if err != nil {
		return domain.AiEventPage{}, err
	}
	defer nRows.Close()
	var notices []domain.AssociateNotice
	for nRows.Next() {
		var n domain.AssociateNotice
		if err := nRows.Scan(
			&n.ID, &n.LocationID, &n.JobID, &n.PrinterID, &n.PrinterName, &n.SubmitterSub, &n.Title, &n.Message,
			&n.AlternativePrinterID, &n.AlternativePrinterName, &n.AiEventID, &n.CreatedAt,
		); err != nil {
			return domain.AiEventPage{}, err
		}
		notices = append(notices, n)
	}
	return domain.AiEventPage{Events: events, Notices: notices}, nRows.Err()
}

func (r *AiEventRepo) ListPage(ctx context.Context, filter domain.AiEventFilter) (domain.AiEventList, error) {
	kind := strings.ToLower(strings.TrimSpace(filter.Kind))
	if kind == "" {
		kind = "failed"
	}
	page := filter.Page
	if page < 1 {
		page = 1
	}
	size := filter.PageSize
	if size < 1 || size > 50 {
		size = 25
	}
	since := filter.Since
	if since.IsZero() {
		since = time.Now().UTC().Add(-2 * time.Hour)
	}
	switch kind {
	case "notices":
		return r.listNotices(ctx, since, page, size)
	case "tickets":
		return r.listTickets(ctx, since, page, size)
	}

	where := eventKindWhere(kind)
	out := domain.AiEventList{Kind: kind, Events: []domain.AiEvent{}}
	if err := r.db.Pool.QueryRow(ctx, `SELECT count(*) FROM ai_events e WHERE e.created_at >= $1 AND `+where, since).Scan(&out.Total); err != nil {
		return domain.AiEventList{}, err
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT e.id, e.location_id, e.node_id, e.printer_id, COALESCE(e.job_id,''), e.fault, e.diagnosis,
		       e.actions, e.steps, e.recovered, e.unrecoverable_confidence, e.breaker_isolated,
		       COALESCE(NULLIF(e.phase,''), CASE WHEN e.recovered THEN 'recovered' WHEN e.breaker_isolated THEN 'failed' ELSE 'failed' END),
		       e.created_at,
		       COALESCE(j.submitter_sub,''),
		       COALESCE(EXTRACT(EPOCH FROM (e.created_at - s.noticed_at)), 0)
		FROM ai_events e
		LEFT JOIN jobs j ON j.id = e.job_id
		LEFT JOIN LATERAL (
			SELECT min(created_at) AS noticed_at
			FROM ai_events
			WHERE job_id IS NOT NULL AND job_id = e.job_id AND phase IN ('noticed','remediating')
		) s ON true
		WHERE e.created_at >= $1 AND `+where+`
		ORDER BY e.created_at DESC
		LIMIT $2 OFFSET $3`, since, size, (page-1)*size)
	if err != nil {
		return domain.AiEventList{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var ev domain.AiEvent
		if err := rows.Scan(
			&ev.ID, &ev.LocationID, &ev.NodeID, &ev.PrinterID, &ev.JobID, &ev.Fault, &ev.Diagnosis,
			&ev.Actions, &ev.Steps, &ev.Recovered, &ev.UnrecoverableConfidence, &ev.BreakerIsolated, &ev.Phase, &ev.CreatedAt,
			&ev.SubmitterSub, &ev.DurationSec,
		); err != nil {
			return domain.AiEventList{}, err
		}
		out.Events = append(out.Events, ev)
	}
	return out, rows.Err()
}

func (r *AiEventRepo) listNotices(ctx context.Context, since time.Time, page, size int) (domain.AiEventList, error) {
	out := domain.AiEventList{Kind: "notices", Notices: []domain.AssociateNotice{}}
	if err := r.db.Pool.QueryRow(ctx, `SELECT count(*) FROM associate_notices WHERE created_at >= $1`, since).Scan(&out.Total); err != nil {
		return domain.AiEventList{}, err
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, COALESCE(job_id,''), printer_id, printer_name, submitter_sub, title, message,
		       COALESCE(alternative_printer_id,''), COALESCE(alternative_printer_name,''), COALESCE(ai_event_id,''), created_at
		FROM associate_notices
		WHERE created_at >= $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3`, since, size, (page-1)*size)
	if err != nil {
		return domain.AiEventList{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var n domain.AssociateNotice
		if err := rows.Scan(
			&n.ID, &n.LocationID, &n.JobID, &n.PrinterID, &n.PrinterName, &n.SubmitterSub, &n.Title, &n.Message,
			&n.AlternativePrinterID, &n.AlternativePrinterName, &n.AiEventID, &n.CreatedAt,
		); err != nil {
			return domain.AiEventList{}, err
		}
		out.Notices = append(out.Notices, n)
	}
	return out, rows.Err()
}

func (r *AiEventRepo) listTickets(ctx context.Context, since time.Time, page, size int) (domain.AiEventList, error) {
	out := domain.AiEventList{Kind: "tickets", Tickets: []domain.RepairTicket{}}
	if err := r.db.Pool.QueryRow(ctx, `SELECT count(*) FROM repair_tickets WHERE created_at >= $1`, since).Scan(&out.Total); err != nil {
		return domain.AiEventList{}, err
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT t.id, t.location_id, COALESCE(l.name,''), t.printer_id, t.printer_name, COALESCE(t.ai_event_id,''),
			t.fault, t.diagnosis, t.confidence, t.action, t.status, t.note, t.decided_by, t.decided_at, t.created_at, t.updated_at
		FROM repair_tickets t
		JOIN locations l ON l.id = t.location_id
		WHERE t.created_at >= $1
		ORDER BY CASE t.status WHEN 'pending' THEN 0 ELSE 1 END, t.created_at DESC
		LIMIT $2 OFFSET $3`, since, size, (page-1)*size)
	if err != nil {
		return domain.AiEventList{}, err
	}
	defer rows.Close()
	for rows.Next() {
		ticket, err := scanRepairJoined(rows)
		if err != nil {
			return domain.AiEventList{}, err
		}
		out.Tickets = append(out.Tickets, ticket)
	}
	return out, rows.Err()
}

func eventKindWhere(kind string) string {
	doc := `(e.fault ILIKE '%malformed%' OR e.fault ILIKE '%pdf%' OR e.fault ILIKE '%RIP%')`
	failed := `((e.phase = 'failed' OR (NOT e.recovered AND e.phase IN ('','failed'))) AND NOT ` + doc + `)`
	recovered := `(e.phase = 'recovered' OR (e.recovered AND e.phase IN ('','recovered')))`
	predicted := `(e.phase = 'predicted')`
	isolated := `(e.breaker_isolated)`
	cleared := `(e.phase = 'cleared' OR ` + doc + `)`
	switch kind {
	case "recovered", "mttr":
		return recovered
	case "predicted":
		return predicted
	case "isolated":
		return isolated
	case "cleared":
		return cleared
	case "outcomes":
		return "(" + recovered + " OR " + failed + " OR " + predicted + " OR " + isolated + ")"
	default:
		return failed
	}
}

func (r *AiEventRepo) SiteSnapshot(ctx context.Context, locationID string, limit int) (domain.AiSiteStats, []domain.AiFaultSample, error) {
	if limit < 1 || limit > 400 {
		limit = 200
	}
	var stats domain.AiSiteStats
	if err := r.db.Pool.QueryRow(ctx, `
		SELECT
			count(*) FILTER (WHERE phase = 'noticed'),
			count(*) FILTER (WHERE phase = 'remediating'),
			count(*) FILTER (WHERE phase = 'recovered' OR (recovered AND phase IN ('','recovered'))),
			count(*) FILTER (WHERE (phase = 'failed' OR (NOT recovered AND breaker_isolated AND phase IN ('','failed'))) AND fault NOT ILIKE '%malformed%' AND fault NOT ILIKE '%pdf%' AND fault NOT ILIKE '%RIP%'),
			count(*) FILTER (WHERE breaker_isolated),
			count(*) FILTER (WHERE phase IN ('recovered','failed','cleared','') AND fault NOT ILIKE '%malformed%' AND fault NOT ILIKE '%pdf%' AND fault NOT ILIKE '%RIP%'),
			count(*) FILTER (WHERE phase IN ('recovered','failed','cleared','') AND (fault ILIKE '%malformed%' OR fault ILIKE '%pdf%' OR fault ILIKE '%RIP%')),
			count(*) FILTER (WHERE phase = 'predicted')
		FROM ai_events
		WHERE location_id = $1`, locationID).Scan(
		&stats.Noticed, &stats.Remediating, &stats.Recovered, &stats.Failed, &stats.Isolated, &stats.Printer, &stats.Document, &stats.Predicted,
	); err != nil {
		return domain.AiSiteStats{}, nil, err
	}
	if stats.Printer > 0 {
		stats.SuccessRate = float64(stats.Recovered) / float64(stats.Printer)
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT printer_id, fault, recovered, breaker_isolated, COALESCE(NULLIF(phase,''), CASE WHEN recovered THEN 'recovered' ELSE 'failed' END)
		FROM ai_events
		WHERE location_id = $1
		  AND phase IN ('', 'recovered', 'failed', 'cleared')
		ORDER BY created_at DESC
		LIMIT $2`, locationID, limit)
	if err != nil {
		return stats, nil, err
	}
	defer rows.Close()
	var samples []domain.AiFaultSample
	for rows.Next() {
		var s domain.AiFaultSample
		if err := rows.Scan(&s.PrinterID, &s.Fault, &s.Recovered, &s.Isolated, &s.Phase); err != nil {
			return stats, nil, err
		}
		samples = append(samples, s)
	}
	return stats, samples, rows.Err()
}

func (r *AiEventRepo) History(ctx context.Context, since time.Time, bucket time.Duration) (domain.AiHistory, error) {
	if bucket < time.Minute {
		bucket = time.Minute
	}
	until := time.Now().UTC()
	since = since.UTC().Truncate(bucket)
	sec := int64(bucket.Seconds())
	rows, err := r.db.Pool.Query(ctx, `
		SELECT
			to_timestamp(floor(extract(epoch FROM e.created_at) / $1) * $1) AS bucket,
			CASE
				WHEN l.location_type = 'store' THEN COALESCE(NULLIF(l.store_format, ''), 'store')
				ELSE l.location_type::text
			END AS env,
			count(*) FILTER (WHERE e.phase = 'recovered' OR (e.recovered AND e.phase IN ('','recovered'))) AS recovered,
			count(*) FILTER (WHERE (e.phase = 'failed' OR (NOT e.recovered AND e.phase IN ('','failed'))) AND e.fault NOT ILIKE '%malformed%' AND e.fault NOT ILIKE '%pdf%' AND e.fault NOT ILIKE '%RIP%') AS failed,
			count(*) FILTER (WHERE e.breaker_isolated) AS isolated,
			count(*) FILTER (WHERE e.fault ILIKE '%malformed%' OR e.fault ILIKE '%pdf%' OR e.fault ILIKE '%RIP%') AS document
		FROM ai_events e
		JOIN locations l ON l.id = e.location_id
		WHERE e.created_at >= $2
		  AND (e.phase IN ('recovered','failed','cleared') OR e.phase = '')
		GROUP BY 1, 2
		ORDER BY 1, 2`, sec, since)
	if err != nil {
		return domain.AiHistory{}, err
	}
	defer rows.Close()

	type row struct {
		at                              time.Time
		env                             string
		recovered, failed, isolated, doc int
	}
	var raw []row
	envs := map[string]domain.AiEnvHistory{}
	totals := domain.AiSiteStats{}
	for rows.Next() {
		var rec row
		if err := rows.Scan(&rec.at, &rec.env, &rec.recovered, &rec.failed, &rec.isolated, &rec.doc); err != nil {
			return domain.AiHistory{}, err
		}
		rec.at = rec.at.UTC()
		raw = append(raw, rec)
		env := envs[rec.env]
		env.ID = rec.env
		env.Label = envLabel(rec.env)
		env.Kind = envKind(rec.env)
		env.Recovered += rec.recovered
		env.Failed += rec.failed
		env.Isolated += rec.isolated
		env.Document += rec.doc
		envs[rec.env] = env
		totals.Recovered += rec.recovered
		totals.Failed += rec.failed
		totals.Isolated += rec.isolated
		totals.Document += rec.doc
	}
	if err := rows.Err(); err != nil {
		return domain.AiHistory{}, err
	}
	totals.Printer = totals.Recovered + totals.Failed
	if totals.Printer > 0 {
		totals.SuccessRate = float64(totals.Recovered) / float64(totals.Printer)
	}

	slots := historySlots(since, until, bucket)
	overall := emptySeries(slots)
	byEnv := map[string][]domain.AiHistoryPoint{}
	for id := range envs {
		byEnv[id] = emptySeries(slots)
	}
	index := map[int64]int{}
	for i, t := range slots {
		index[t.Unix()] = i
	}
	for _, rec := range raw {
		i, ok := index[rec.at.Truncate(bucket).Unix()]
		if !ok {
			continue
		}
		overall[i].Recovered += rec.recovered
		overall[i].Failed += rec.failed
		overall[i].Isolated += rec.isolated
		overall[i].Document += rec.doc
		series := byEnv[rec.env]
		series[i].Recovered += rec.recovered
		series[i].Failed += rec.failed
		series[i].Isolated += rec.isolated
		series[i].Document += rec.doc
		byEnv[rec.env] = series
	}

	list := make([]domain.AiEnvHistory, 0, len(envs))
	for id, env := range envs {
		if den := env.Recovered + env.Failed; den > 0 {
			env.SuccessRate = float64(env.Recovered) / float64(den)
		}
		env.Series = byEnv[id]
		list = append(list, env)
	}
	sort.Slice(list, func(i, j int) bool {
		oi, oj := envOrder(list[i].ID), envOrder(list[j].ID)
		if oi != oj {
			return oi < oj
		}
		return list[i].ID < list[j].ID
	})

	return domain.AiHistory{
		Since:        since,
		Until:        until,
		Window:       windowLabel(until.Sub(since)),
		Bucket:       bucketLabel(bucket),
		Totals:       totals,
		Series:       overall,
		Environments: list,
	}, nil
}

func (r *AiEventRepo) Effectiveness(ctx context.Context, since time.Time) (domain.EffectivenessCounts, error) {
	var out domain.EffectivenessCounts
	err := r.db.Pool.QueryRow(ctx, `
		WITH starts AS (
			SELECT job_id, min(created_at) AS noticed_at
			FROM ai_events
			WHERE created_at >= $1::timestamptz - interval '10 minutes'
			  AND phase IN ('noticed', 'remediating')
			  AND coalesce(job_id, '') <> ''
			GROUP BY job_id
		)
		SELECT
			count(*) FILTER (WHERE e.phase = 'recovered' OR (e.recovered AND e.phase IN ('', 'recovered'))),
			count(*) FILTER (WHERE (e.phase = 'failed' OR (NOT e.recovered AND e.phase IN ('', 'failed')))
				AND e.fault NOT ILIKE '%malformed%' AND e.fault NOT ILIKE '%pdf%' AND e.fault NOT ILIKE '%RIP%'),
			count(*) FILTER (WHERE e.breaker_isolated),
			count(*) FILTER (WHERE e.phase = 'predicted'),
			count(*) FILTER (WHERE e.phase = 'cleared' OR e.fault ILIKE '%malformed%' OR e.fault ILIKE '%pdf%' OR e.fault ILIKE '%RIP%'),
			COALESCE((SELECT count(*) FROM associate_notices WHERE created_at >= $1::timestamptz), 0),
			COALESCE((SELECT count(*) FROM repair_tickets WHERE created_at >= $1::timestamptz), 0),
			COALESCE((SELECT count(*) FROM nodes), 0),
			COALESCE(avg(extract(epoch FROM (e.created_at - s.noticed_at))) FILTER (
				WHERE e.phase = 'recovered' AND s.noticed_at IS NOT NULL AND e.created_at >= s.noticed_at
			), 0),
			COALESCE(avg(extract(epoch FROM (e.created_at - s.noticed_at))) FILTER (
				WHERE e.phase = 'failed' AND s.noticed_at IS NOT NULL AND e.created_at >= s.noticed_at
			), 0),
			count(*) FILTER (WHERE e.phase = 'recovered' AND s.noticed_at IS NOT NULL AND e.created_at >= s.noticed_at)
		FROM ai_events e
		LEFT JOIN starts s ON s.job_id = e.job_id
		WHERE e.created_at >= $1::timestamptz
		  AND e.phase IN ('', 'recovered', 'failed', 'cleared', 'predicted')`, since).Scan(
		&out.Recovered, &out.Failed, &out.Isolated, &out.Predicted, &out.Document,
		&out.Notices, &out.Tickets, &out.Nodes, &out.MTTRRecoveredSec, &out.MTTRFailedSec, &out.MTTRSamples,
	)
	return out, err
}

func emptySeries(slots []time.Time) []domain.AiHistoryPoint {
	out := make([]domain.AiHistoryPoint, len(slots))
	for i, t := range slots {
		out[i] = domain.AiHistoryPoint{At: t}
	}
	return out
}

func historySlots(since, until time.Time, bucket time.Duration) []time.Time {
	var out []time.Time
	for t := since.UTC().Truncate(bucket); !t.After(until); t = t.Add(bucket) {
		out = append(out, t)
	}
	if len(out) == 0 {
		out = append(out, since.UTC().Truncate(bucket))
	}
	return out
}

func envLabel(id string) string {
	switch id {
	case "convenience":
		return "Convenience"
	case "neighborhood":
		return "Neighborhood"
	case "supercenter":
		return "Supercenter"
	case "store":
		return "Store"
	case "dc":
		return "Distribution Center"
	case "home_office":
		return "Home Office"
	case "club":
		return "Club"
	case "branch":
		return "Branch"
	default:
		return id
	}
}

func envKind(id string) string {
	switch id {
	case "convenience", "neighborhood", "supercenter", "store":
		return "store_format"
	default:
		return "location_type"
	}
}

func envOrder(id string) int {
	order := []string{"supercenter", "neighborhood", "convenience", "store", "dc", "home_office", "club", "branch"}
	for i, v := range order {
		if v == id {
			return i
		}
	}
	return 99
}

func windowLabel(d time.Duration) string {
	switch {
	case d <= 35*time.Minute:
		return "30m"
	case d <= 3*time.Hour:
		return "2h"
	case d <= 8*time.Hour:
		return "6h"
	case d <= 30*time.Hour:
		return "24h"
	default:
		return "7d"
	}
}

func (r *AiEventRepo) HardwareFailCount(ctx context.Context, printerID string) (int, error) {
	var n int
	err := r.db.Pool.QueryRow(ctx, `
		SELECT count(*)
		FROM ai_events
		WHERE printer_id=$1
		  AND recovered = false
		  AND (
			fault ILIKE '%not responding%'
			OR fault ILIKE '%offline%'
			OR fault ILIKE '%hardware%'
			OR fault ILIKE '%controller%'
		  )`, printerID).Scan(&n)
	return n, err
}

func (r *AiEventRepo) ProblemLocationIDs(ctx context.Context, since time.Time, limit int) ([]string, error) {
	if limit < 1 || limit > 80 {
		limit = 40
	}
	rows, err := r.db.Pool.Query(ctx, `
		WITH candidates AS (
			SELECT location_id,
				max(created_at) AS last_at,
				count(*) FILTER (WHERE breaker_isolated) AS isolated
			FROM ai_events
			WHERE created_at >= $1
			  AND recovered = false
			  AND fault NOT ILIKE '%malformed%'
			  AND fault NOT ILIKE '%pdf%'
			  AND fault NOT ILIKE '%RIP%'
			GROUP BY location_id
			HAVING count(*) >= 3 OR count(*) FILTER (WHERE breaker_isolated) > 0
			UNION ALL
			SELECT location_id, now(), 1
			FROM printers
			WHERE circuit_breaker = 'open'
			UNION ALL
			SELECT location_id, now(), 2
			FROM repair_tickets
			WHERE status = 'pending'
		)
		SELECT location_id
		FROM candidates
		GROUP BY location_id
		ORDER BY max(isolated) DESC, max(last_at) DESC
		LIMIT $2`, since, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

type RepairRepo struct{ db *DB }

func NewRepairRepo(db *DB) *RepairRepo { return &RepairRepo{db: db} }

func (r *RepairRepo) Open(ctx context.Context, ticket domain.RepairTicket) (domain.RepairTicket, bool, error) {
	row := r.db.Pool.QueryRow(ctx, `
		INSERT INTO repair_tickets (
			id, location_id, printer_id, printer_name, ai_event_id, fault, diagnosis,
			confidence, action, status, created_at, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'pending',now(),now())
		ON CONFLICT (printer_id) WHERE status = 'pending' DO NOTHING
		RETURNING id, location_id, printer_id, printer_name, COALESCE(ai_event_id,''), fault, diagnosis,
			confidence, action, status, note, decided_by, decided_at, created_at, updated_at`,
		ticket.ID, ticket.LocationID, ticket.PrinterID, ticket.PrinterName, nullIfEmpty(ticket.AiEventID),
		ticket.Fault, ticket.Diagnosis, ticket.Confidence, ticket.Action)
	opened, err := scanRepair(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.RepairTicket{}, false, nil
	}
	if err != nil {
		return domain.RepairTicket{}, false, err
	}
	return opened, true, nil
}

func (r *RepairRepo) Get(ctx context.Context, id string) (domain.RepairTicket, error) {
	row := r.db.Pool.QueryRow(ctx, `
		SELECT t.id, t.location_id, COALESCE(l.name,''), t.printer_id, t.printer_name, COALESCE(t.ai_event_id,''),
			t.fault, t.diagnosis, t.confidence, t.action, t.status, t.note, t.decided_by, t.decided_at, t.created_at, t.updated_at
		FROM repair_tickets t
		JOIN locations l ON l.id = t.location_id
		WHERE t.id=$1`, id)
	ticket, err := scanRepairJoined(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.RepairTicket{}, fmt.Errorf("repair ticket %s not found", id)
	}
	return ticket, err
}

func (r *RepairRepo) Decide(ctx context.Context, id, status, decidedBy, note string) (domain.RepairTicket, error) {
	row := r.db.Pool.QueryRow(ctx, `
		UPDATE repair_tickets
		SET status=$2, decided_by=$3, note=$4, decided_at=now(), updated_at=now()
		WHERE id=$1 AND status='pending'
		RETURNING id, location_id, printer_id, printer_name, COALESCE(ai_event_id,''), fault, diagnosis,
			confidence, action, status, note, decided_by, decided_at, created_at, updated_at`,
		id, status, decidedBy, note)
	ticket, err := scanRepair(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.RepairTicket{}, fmt.Errorf("repair ticket %s is not pending", id)
	}
	return ticket, err
}

func (r *RepairRepo) List(ctx context.Context, status string, limit int) ([]domain.RepairTicket, error) {
	if limit < 1 || limit > 200 {
		limit = 80
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT t.id, t.location_id, COALESCE(l.name,''), t.printer_id, t.printer_name, COALESCE(t.ai_event_id,''),
			t.fault, t.diagnosis, t.confidence, t.action, t.status, t.note, t.decided_by, t.decided_at, t.created_at, t.updated_at
		FROM repair_tickets t
		JOIN locations l ON l.id = t.location_id
		WHERE ($1 = '' OR t.status = $1)
		ORDER BY CASE t.status WHEN 'pending' THEN 0 ELSE 1 END, t.created_at DESC
		LIMIT $2`, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.RepairTicket
	for rows.Next() {
		ticket, err := scanRepairJoined(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ticket)
	}
	return out, rows.Err()
}

func (r *RepairRepo) Counts(ctx context.Context) (int, int, int, error) {
	var pending, approved, rejected int
	err := r.db.Pool.QueryRow(ctx, `
		SELECT
			count(*) FILTER (WHERE status='pending'),
			count(*) FILTER (WHERE status='approved'),
			count(*) FILTER (WHERE status='rejected')
		FROM repair_tickets`).Scan(&pending, &approved, &rejected)
	return pending, approved, rejected, err
}

func (r *RepairRepo) PendingByLocation(ctx context.Context) (map[string]int, error) {
	rows, err := r.db.Pool.Query(ctx, `
		SELECT location_id, count(*) FROM repair_tickets WHERE status='pending' GROUP BY 1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return nil, err
		}
		out[id] = n
	}
	return out, rows.Err()
}

func scanRepair(row rowScanner) (domain.RepairTicket, error) {
	var t domain.RepairTicket
	err := row.Scan(
		&t.ID, &t.LocationID, &t.PrinterID, &t.PrinterName, &t.AiEventID, &t.Fault, &t.Diagnosis,
		&t.Confidence, &t.Action, &t.Status, &t.Note, &t.DecidedBy, &t.DecidedAt, &t.CreatedAt, &t.UpdatedAt,
	)
	return t, err
}

func scanRepairJoined(row rowScanner) (domain.RepairTicket, error) {
	var t domain.RepairTicket
	err := row.Scan(
		&t.ID, &t.LocationID, &t.LocationName, &t.PrinterID, &t.PrinterName, &t.AiEventID, &t.Fault, &t.Diagnosis,
		&t.Confidence, &t.Action, &t.Status, &t.Note, &t.DecidedBy, &t.DecidedAt, &t.CreatedAt, &t.UpdatedAt,
	)
	return t, err
}

func bucketLabel(d time.Duration) string {
	switch d {
	case time.Minute:
		return "1m"
	case 15 * time.Minute:
		return "15m"
	case time.Hour:
		return "1h"
	default:
		return "5m"
	}
}

func nullIfEmpty(v string) any {
	if v == "" {
		return nil
	}
	return v
}
