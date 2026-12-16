package usecase

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"printforge/orchestrator/internal/aiops"
	"printforge/orchestrator/internal/domain"
)

func (s *Service) ManagementDesk(ctx context.Context, q string) (domain.ManagementDesk, error) {
	desk := domain.ManagementDesk{}
	if s.Commands != nil {
		cmds, err := s.Commands.List(ctx, 40)
		if err != nil {
			return desk, err
		}
		desk.Commands = cmds
	}
	if q = strings.TrimSpace(q); q != "" {
		if p, err := s.Printers.Get(ctx, q); err == nil {
			desk.Focus = []domain.Printer{p}
		} else if found, err := s.Printers.Search(ctx, q, 12); err == nil {
			desk.Focus = found
		}
	}
	if s.Repairs != nil {
		tickets, err := s.Repairs.List(ctx, "", 80)
		if err != nil {
			return desk, err
		}
		desk.Tickets = tickets
		pending, approved, rejected, err := s.Repairs.Counts(ctx)
		if err != nil {
			return desk, err
		}
		desk.Pending, desk.Approved, desk.Rejected = pending, approved, rejected
	}
	if s.AiEvents == nil {
		return desk, nil
	}
	ids, err := s.AiEvents.ProblemLocationIDs(ctx, time.Now().UTC().Add(-6*time.Hour), 40)
	if err != nil {
		return desk, err
	}
	views, err := s.Locations.ListViews(ctx, ids)
	if err != nil {
		return desk, err
	}
	byID := map[string]domain.LocationView{}
	for _, view := range views {
		byID[view.ID] = view
	}
	pendingByLoc := map[string]int{}
	if s.Repairs != nil {
		pendingByLoc, err = s.Repairs.PendingByLocation(ctx)
		if err != nil {
			return desk, err
		}
	}
	sites := make([]domain.ProblemSite, 0, len(ids))
	for _, id := range ids {
		view, ok := byID[id]
		if !ok {
			continue
		}
		stats, samples, err := s.AiEvents.SiteSnapshot(ctx, id, 200)
		if err != nil {
			continue
		}
		sites = append(sites, domain.ProblemSite{
			Location:       view,
			Stats:          stats,
			Analysis:       aiops.Analyze(samples),
			PendingRepairs: pendingByLoc[id],
		})
	}
	sort.SliceStable(sites, func(i, j int) bool {
		if sites[i].PendingRepairs != sites[j].PendingRepairs {
			return sites[i].PendingRepairs > sites[j].PendingRepairs
		}
		if sites[i].Stats.Isolated != sites[j].Stats.Isolated {
			return sites[i].Stats.Isolated > sites[j].Stats.Isolated
		}
		return sites[i].Stats.SuccessRate < sites[j].Stats.SuccessRate
	})
	desk.Sites = sites
	return desk, nil
}

func (s *Service) EdgePlaybook(ctx context.Context, nodeID string) ([]domain.PlaybookHint, string, error) {
	node, err := s.Nodes.Get(ctx, nodeID)
	if err != nil {
		return nil, "", err
	}
	if s.AiEvents == nil {
		return nil, node.LocationID, nil
	}
	_, samples, err := s.AiEvents.SiteSnapshot(ctx, node.LocationID, 200)
	if err != nil {
		return nil, node.LocationID, err
	}
	return aiops.Playbook(samples), node.LocationID, nil
}

func (s *Service) DecideRepair(ctx context.Context, id, decision, decidedBy, note string) (domain.RepairTicket, error) {
	if s.Repairs == nil {
		return domain.RepairTicket{}, fmt.Errorf("repair desk is not configured")
	}
	status := ""
	switch decision {
	case "approve", "approved":
		status = "approved"
	case "reject", "rejected":
		status = "rejected"
	default:
		return domain.RepairTicket{}, fmt.Errorf("decision must be approve or reject")
	}
	if decidedBy == "" {
		decidedBy = "operator"
	}
	if note == "" {
		if status == "approved" {
			note = "Human approved. Field service process started."
		} else {
			note = "Human rejected. No repair/replace dispatch."
		}
	}
	return s.Repairs.Decide(ctx, id, status, decidedBy, note)
}

func (s *Service) maybeOpenRepair(ctx context.Context, event domain.AiEvent, printer domain.Printer) {
	if s.Repairs == nil || event.Recovered || domain.IsDocumentFault(event.Fault) {
		return
	}
	if !domain.IsHardwareFault(event.Fault) && !domain.IsHardwareFault(event.Diagnosis) {
		return
	}
	confidence := event.UnrecoverableConfidence
	if s.AiEvents != nil {
		if n, err := s.AiEvents.HardwareFailCount(ctx, printer.ID); err == nil && n >= 3 && confidence < domain.RepairConfidence {
			confidence = domain.RepairConfidence
		}
	}
	if confidence < domain.RepairConfidence {
		return
	}
	ticket := domain.RepairTicket{
		ID:          "rt-" + uuid.NewString(),
		LocationID:  printer.LocationID,
		PrinterID:   printer.ID,
		PrinterName: printer.Name,
		AiEventID:   event.ID,
		Fault:       event.Fault,
		Diagnosis:   event.Diagnosis,
		Confidence:  confidence,
		Action:      domain.RepairActionFor(event.BreakerIsolated, confidence),
	}
	_, _, _ = s.Repairs.Open(ctx, ticket)
}
