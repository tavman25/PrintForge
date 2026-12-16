package usecase

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"printforge/orchestrator/internal/domain"
)

var hostnameRE = regexp.MustCompile(`(?i)^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func (s *Service) IssueDeviceCommand(ctx context.Context, printerID, action, requestedBy string, payload map[string]any) (domain.DeviceCommand, error) {
	if s.Commands == nil {
		return domain.DeviceCommand{}, fmt.Errorf("device commands are not configured")
	}
	printer, err := s.Printers.Get(ctx, printerID)
	if err != nil {
		return domain.DeviceCommand{}, err
	}
	action, payload, result, status, hold, err := planDeviceAction(printer, action, payload)
	if err != nil {
		return domain.DeviceCommand{}, err
	}
	if requestedBy == "" {
		requestedBy = "operator"
	}
	nodeID := ""
	if printer.NodeID != nil {
		nodeID = *printer.NodeID
	}
	cmd := domain.DeviceCommand{
		ID:          "dc-" + uuid.NewString(),
		LocationID:  printer.LocationID,
		PrinterID:   printer.ID,
		PrinterName: printer.Name,
		Hostname:    printer.Hostname,
		NodeID:      nodeID,
		Action:      action,
		Payload:     payload,
		Status:      status,
		RequestedBy: requestedBy,
		Result:      result,
	}
	if err := s.Printers.ApplyDevice(ctx, printer.ID, stringFrom(payload["hostname"]), stringFrom(payload["driverVersion"]), configFrom(payload), holdStatus(action, hold), hold); err != nil {
		return domain.DeviceCommand{}, err
	}
	created, err := s.Commands.Create(ctx, cmd)
	if err != nil {
		return domain.DeviceCommand{}, err
	}
	if hold > 0 {
		go s.releaseHold(printer.ID, hold)
	}
	return created, nil
}

func (s *Service) EdgeCommands(ctx context.Context, nodeID string) ([]domain.DeviceCommand, error) {
	if s.Commands == nil {
		return nil, nil
	}
	return s.Commands.PendingForNode(ctx, nodeID, 8)
}

func (s *Service) AckDeviceCommand(ctx context.Context, id, status, result string) (domain.DeviceCommand, error) {
	if s.Commands == nil {
		return domain.DeviceCommand{}, fmt.Errorf("device commands are not configured")
	}
	return s.Commands.Ack(ctx, id, status, result)
}

func (s *Service) releaseHold(printerID string, hold time.Duration) {
	time.Sleep(hold + 250*time.Millisecond)
	_ = s.Printers.ApplyDevice(context.Background(), printerID, "", "", nil, domain.PrinterIdle, 0)
}

func planDeviceAction(printer domain.Printer, action string, payload map[string]any) (string, map[string]any, string, string, time.Duration, error) {
	if payload == nil {
		payload = map[string]any{}
	}
	switch strings.ToLower(strings.TrimSpace(action)) {
	case "hostname", "change_hostname":
		host := strings.TrimSpace(stringFrom(payload["hostname"]))
		if !hostnameRE.MatchString(host) {
			return "", nil, "", "", 0, fmt.Errorf("hostname must be 1-63 letters, numbers, or hyphens")
		}
		payload["hostname"] = strings.ToLower(host)
		return "hostname", payload, "Hostname set to " + strings.ToLower(host), "applied", 0, nil
	case "reinstall_driver", "driver":
		next := bumpDriver(printer.DriverVersion)
		payload["driverVersion"] = next
		return "reinstall_driver", payload, "Driver reinstalled as " + next, "applied", 5 * time.Second, nil
	case "reboot":
		return "reboot", payload, "Reboot sent. Printer is coming back online.", "applied", 12 * time.Second, nil
	case "send_config", "config":
		cfg := configFrom(payload)
		if len(cfg) == 0 {
			return "", nil, "", "", 0, fmt.Errorf("config payload is required")
		}
		payload["duplex"] = cfg["duplex"]
		payload["color"] = cfg["color"]
		payload["sleepMinutes"] = cfg["sleepMinutes"]
		payload["defaultPaper"] = cfg["defaultPaper"]
		payload["density"] = cfg["density"]
		return "send_config", payload, "Configuration pushed to the device.", "applied", 0, nil
	default:
		return "", nil, "", "", 0, fmt.Errorf("action must be hostname, reinstall_driver, reboot, or send_config")
	}
}

func holdStatus(action string, hold time.Duration) domain.PrinterStatus {
	if hold <= 0 {
		return ""
	}
	if action == "reboot" {
		return domain.PrinterOffline
	}
	return domain.PrinterError
}

func bumpDriver(current string) string {
	parts := strings.Split(current, ".")
	if len(parts) == 0 || current == "" {
		return "1.0.1"
	}
	n, err := strconv.Atoi(parts[len(parts)-1])
	if err != nil {
		return current + ".1"
	}
	parts[len(parts)-1] = strconv.Itoa(n + 1)
	return strings.Join(parts, ".")
}

func stringFrom(v any) string {
	if v == nil {
		return ""
	}
	s, _ := v.(string)
	return strings.TrimSpace(s)
}

func configFrom(payload map[string]any) map[string]any {
	out := map[string]any{}
	if payload == nil {
		return out
	}
	if v, ok := payload["duplex"].(bool); ok {
		out["duplex"] = v
	}
	if v, ok := payload["color"].(bool); ok {
		out["color"] = v
	}
	if v, ok := payload["sleepMinutes"].(float64); ok && v >= 0 && v <= 240 {
		out["sleepMinutes"] = int(v)
	}
	if v, ok := payload["sleepMinutes"].(int); ok && v >= 0 && v <= 240 {
		out["sleepMinutes"] = v
	}
	if v := strings.TrimSpace(stringFrom(payload["defaultPaper"])); v != "" {
		out["defaultPaper"] = v
	}
	if v := strings.ToLower(strings.TrimSpace(stringFrom(payload["density"]))); v == "draft" || v == "normal" || v == "high" {
		out["density"] = v
	}
	return out
}
