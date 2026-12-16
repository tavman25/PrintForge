package usecase

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"

	"printforge/orchestrator/internal/domain"
)

const (
	healBatch      = 200
	healPerNode    = 12
	healMaxAttempt = 6
	heldTTL        = 20 * time.Minute
	overflowLine   = 8
	overflowBatch  = 4
)

func (s *Service) HealLoop(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := s.HealQueues(ctx)
			if err != nil {
				log.Printf("queue healer: %v", err)
				continue
			}
			if n > 0 {
				log.Printf("queue healer: redispatched %d stuck jobs", n)
			}
		}
	}
}

func (s *Service) HealQueues(ctx context.Context) (int, error) {
	if s.Jobs == nil {
		return 0, nil
	}
	if _, err := s.Jobs.ExpireHeld(ctx, heldTTL); err != nil {
		return 0, err
	}
	overflowed, err := s.overflowBackups(ctx)
	if err != nil {
		log.Printf("queue overflow: %v", err)
	}
	jobs, err := s.Jobs.ListHealable(ctx, healBatch)
	if err != nil {
		return 0, err
	}
	sent := 0
	perNode := map[string]int{}
	for _, job := range jobs {
		if job.NodeID == nil || *job.NodeID == "" {
			continue
		}
		if !s.Dispatch.IsConnected(*job.NodeID) {
			continue
		}
		if perNode[*job.NodeID] >= healPerNode {
			continue
		}
		attempts, err := s.Jobs.BumpAttempt(ctx, job.ID)
		if err != nil {
			continue
		}
		if attempts > healMaxAttempt {
			_ = s.Jobs.UpdateState(ctx, job.ID, domain.JobFailed, "queue healer released abandoned job")
			continue
		}
		if err := s.rerouteIfNeeded(ctx, &job); err != nil {
			continue
		}
		if job.NodeID == nil || !s.Dispatch.IsConnected(*job.NodeID) {
			continue
		}
		job.State = domain.JobDispatched
		if !s.Dispatch.Publish(job) {
			continue
		}
		if err := s.Jobs.AssignNode(ctx, job.ID, *job.NodeID); err != nil {
			continue
		}
		perNode[*job.NodeID]++
		sent++
	}
	return sent + overflowed, nil
}

func (s *Service) overflowBackups(ctx context.Context) (int, error) {
	if s.Jobs == nil || s.Printers == nil {
		return 0, nil
	}
	queues, err := s.Jobs.ListOverflowable(ctx, overflowLine, 40)
	if err != nil {
		return 0, err
	}
	moved := 0
	filled := map[string]int{}
	for _, queue := range queues {
		printer, err := s.Printers.Get(ctx, queue.PrinterID)
		if err != nil {
			continue
		}
		alt, destWaiting, err := s.Printers.SpillTarget(ctx, queue.LocationID, printer.ID, printer.DeviceClass, overflowLine)
		if err != nil || alt.ID == "" {
			continue
		}
		destWaiting += filled[alt.ID]
		room := overflowLine - destWaiting
		keepMin := 2
		move := queue.Waiting - keepMin
		if move > overflowBatch {
			move = overflowBatch
		}
		if move > room {
			move = room
		}
		if move < 1 {
			continue
		}
		keep := queue.Waiting - move
		nodeID := ""
		if alt.NodeID != nil {
			nodeID = *alt.NodeID
		}
		note := fmt.Sprintf("Use %s (%s) — quieter queue while %s recovers", alt.Name, alt.ID, printer.Name)
		jobs, err := s.Jobs.Overflow(ctx, printer.ID, alt.ID, nodeID, note, keep)
		if err != nil {
			continue
		}
		for _, job := range jobs {
			if job.State == domain.JobHeld {
				continue
			}
			if nodeID == "" || !s.Dispatch.IsConnected(nodeID) {
				continue
			}
			job.PrinterID = alt.ID
			job.NodeID = alt.NodeID
			if s.Dispatch.Publish(job) {
				_ = s.Jobs.AssignNode(ctx, job.ID, nodeID)
			}
		}
		filled[alt.ID] += len(jobs)
		s.offerBackupQueue(ctx, printer, alt, len(jobs), queue.Waiting)
		moved += len(jobs)
	}
	return moved, nil
}

func (s *Service) offerBackupQueue(ctx context.Context, down, alt domain.Printer, moved, waiting int) {
	if s.AiEvents == nil || moved == 0 {
		return
	}
	if recent, err := s.AiEvents.HasRecentNotice(ctx, down.ID, 3*time.Minute); err == nil && recent {
		return
	}
	notice := domain.AssociateNotice{
		ID:                     uuid.NewString(),
		LocationID:             down.LocationID,
		PrinterID:              down.ID,
		PrinterName:            down.Name,
		SubmitterSub:           "associates",
		Title:                  fmt.Sprintf("%s is backed up — use %s", down.Name, alt.Name),
		Message:                fmt.Sprintf("%s has %d jobs waiting. Edge AI is still working the device. %d jobs were moved onto a quieter queue. Go to %s (%s).", down.Name, waiting, moved, alt.Name, alt.ID),
		AlternativePrinterID:   alt.ID,
		AlternativePrinterName: alt.Name,
	}
	_ = s.AiEvents.CreateNotice(ctx, notice)
}

func (s *Service) rerouteIfNeeded(ctx context.Context, job *domain.Job) error {
	printer, err := s.Printers.Get(ctx, job.PrinterID)
	if err != nil {
		return err
	}
	if printer.CircuitBreaker != domain.BreakerOpen && printer.Status != domain.PrinterOffline {
		return nil
	}
	alt, err := s.Printers.NearestAvailable(ctx, job.LocationID, job.PrinterID, printer.DeviceClass)
	if err != nil {
		return err
	}
	if alt.NodeID == nil {
		return nil
	}
	if err := s.Jobs.Rebind(ctx, job.ID, alt.ID, *alt.NodeID); err != nil {
		return err
	}
	job.PrinterID = alt.ID
	job.NodeID = alt.NodeID
	return nil
}
