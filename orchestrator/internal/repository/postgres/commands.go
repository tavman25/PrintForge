package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"printforge/orchestrator/internal/domain"
)

type CommandRepo struct{ db *DB }

func NewCommandRepo(db *DB) *CommandRepo { return &CommandRepo{db: db} }

func (r *PrinterRepo) attachMgmt(ctx context.Context, p *domain.Printer) error {
	var hostname, driver string
	var raw []byte
	err := r.db.Pool.QueryRow(ctx, `
		SELECT hostname, driver_version, COALESCE(device_config, '{}')
		FROM printers WHERE id=$1`, p.ID).Scan(&hostname, &driver, &raw)
	if err != nil {
		return err
	}
	p.Hostname = hostname
	p.DriverVersion = driver
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &p.DeviceConfig)
	}
	if p.DeviceConfig == nil {
		p.DeviceConfig = map[string]any{}
	}
	return nil
}

func (r *PrinterRepo) Search(ctx context.Context, q string, limit int) ([]domain.Printer, error) {
	if limit < 1 || limit > 40 {
		limit = 12
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT id, location_id, node_id, name, model, vendor, device_class, channel, weblink_url, queue_name, status, circuit_breaker, capabilities, queue_depth
		FROM printers
		WHERE $1 = '' OR id ILIKE '%'||$1||'%' OR name ILIKE '%'||$1||'%' OR hostname ILIKE '%'||$1||'%'
		ORDER BY id
		LIMIT $2`, q, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items, err := collectPrinters(rows)
	if err != nil {
		return nil, err
	}
	for i := range items {
		_ = r.attachMgmt(ctx, &items[i])
	}
	return items, nil
}

func (r *PrinterRepo) ApplyDevice(ctx context.Context, printerID, hostname, driverVersion string, config map[string]any, status domain.PrinterStatus, hold time.Duration) error {
	raw, err := json.Marshal(config)
	if err != nil || len(raw) == 0 {
		raw = []byte("{}")
	}
	var holdUntil any
	if hold > 0 {
		holdUntil = time.Now().Add(hold)
	}
	statusArg := any(nil)
	if status != "" {
		statusArg = string(status)
	}
	_, err = r.db.Pool.Exec(ctx, `
		UPDATE printers
		SET hostname = CASE WHEN $2 = '' THEN hostname ELSE $2 END,
		    name = CASE WHEN $2 = '' THEN name ELSE $2 END,
		    driver_version = CASE WHEN $3 = '' THEN driver_version ELSE $3 END,
		    device_config = CASE WHEN $4::text = '{}' THEN device_config ELSE $4::jsonb END,
		    status = CASE WHEN $5::text IS NULL THEN status ELSE $5::printer_status END,
		    mgmt_hold_until = $6,
		    updated_at = now()
		WHERE id=$1`, printerID, hostname, driverVersion, raw, statusArg, holdUntil)
	return err
}

func (r *CommandRepo) Create(ctx context.Context, cmd domain.DeviceCommand) (domain.DeviceCommand, error) {
	raw, err := json.Marshal(cmd.Payload)
	if err != nil || len(raw) == 0 {
		raw = []byte("{}")
	}
	_, err = r.db.Pool.Exec(ctx, `
		INSERT INTO device_commands (id, location_id, printer_id, node_id, action, payload, status, requested_by, result)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		cmd.ID, cmd.LocationID, cmd.PrinterID, emptyToNil(cmd.NodeID), cmd.Action, raw, cmd.Status, cmd.RequestedBy, cmd.Result)
	if err != nil {
		return domain.DeviceCommand{}, err
	}
	return r.get(ctx, cmd.ID)
}

func (r *CommandRepo) List(ctx context.Context, limit int) ([]domain.DeviceCommand, error) {
	if limit < 1 || limit > 100 {
		limit = 40
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT c.id, c.location_id, c.printer_id, COALESCE(p.name,''), COALESCE(p.hostname,''), COALESCE(c.node_id,''),
		       c.action, c.payload, c.status, c.requested_by, c.result, c.edge_acked, c.created_at, c.updated_at
		FROM device_commands c
		LEFT JOIN printers p ON p.id = c.printer_id
		ORDER BY c.created_at DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectCommands(rows)
}

func (r *CommandRepo) PendingForNode(ctx context.Context, nodeID string, limit int) ([]domain.DeviceCommand, error) {
	if limit < 1 || limit > 20 {
		limit = 8
	}
	rows, err := r.db.Pool.Query(ctx, `
		SELECT c.id, c.location_id, c.printer_id, COALESCE(p.name,''), COALESCE(p.hostname,''), COALESCE(c.node_id,''),
		       c.action, c.payload, c.status, c.requested_by, c.result, c.edge_acked, c.created_at, c.updated_at
		FROM device_commands c
		LEFT JOIN printers p ON p.id = c.printer_id
		WHERE c.node_id=$1 AND NOT c.edge_acked
		ORDER BY c.created_at ASC
		LIMIT $2`, nodeID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return collectCommands(rows)
}

func (r *CommandRepo) Ack(ctx context.Context, id, status, result string) (domain.DeviceCommand, error) {
	if status == "" {
		status = "applied"
	}
	tag, err := r.db.Pool.Exec(ctx, `
		UPDATE device_commands
		SET status=$2, result=$3, edge_acked=true, updated_at=now()
		WHERE id=$1`, id, status, result)
	if err != nil {
		return domain.DeviceCommand{}, err
	}
	if tag.RowsAffected() == 0 {
		return domain.DeviceCommand{}, fmt.Errorf("command %s not found", id)
	}
	return r.get(ctx, id)
}

func (r *CommandRepo) get(ctx context.Context, id string) (domain.DeviceCommand, error) {
	row := r.db.Pool.QueryRow(ctx, `
		SELECT c.id, c.location_id, c.printer_id, COALESCE(p.name,''), COALESCE(p.hostname,''), COALESCE(c.node_id,''),
		       c.action, c.payload, c.status, c.requested_by, c.result, c.edge_acked, c.created_at, c.updated_at
		FROM device_commands c
		LEFT JOIN printers p ON p.id = c.printer_id
		WHERE c.id=$1`, id)
	cmd, err := scanCommand(row)
	if err != nil {
		return domain.DeviceCommand{}, err
	}
	return cmd, nil
}

func collectCommands(rows pgx.Rows) ([]domain.DeviceCommand, error) {
	var out []domain.DeviceCommand
	for rows.Next() {
		cmd, err := scanCommand(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, cmd)
	}
	return out, rows.Err()
}

func scanCommand(row rowScanner) (domain.DeviceCommand, error) {
	var cmd domain.DeviceCommand
	var raw []byte
	err := row.Scan(
		&cmd.ID, &cmd.LocationID, &cmd.PrinterID, &cmd.PrinterName, &cmd.Hostname, &cmd.NodeID,
		&cmd.Action, &raw, &cmd.Status, &cmd.RequestedBy, &cmd.Result, &cmd.EdgeAcked, &cmd.CreatedAt, &cmd.UpdatedAt,
	)
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &cmd.Payload)
	}
	if cmd.Payload == nil {
		cmd.Payload = map[string]any{}
	}
	return cmd, err
}

func emptyToNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}
