package usecase

import (
	"context"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"printforge/orchestrator/internal/aiops"
	"printforge/orchestrator/internal/domain"
)

type Service struct {
	Locations domain.LocationRepository
	Nodes     domain.NodeRepository
	Printers  domain.PrinterRepository
	Jobs      domain.JobRepository
	AiEvents  domain.AiEventRepository
	Repairs   domain.RepairRepository
	Commands  domain.CommandRepository
	Stats     domain.StatsRepository
	Objects   domain.ObjectStore
	Dispatch  domain.JobDispatcher
	URLTTL    time.Duration

	summaryMu    sync.Mutex
	summaryAt    time.Time
	summaryCache domain.FleetSummary
}

func (s *Service) FleetSummary(ctx context.Context) (domain.FleetSummary, error) {
	s.summaryMu.Lock()
	defer s.summaryMu.Unlock()
	if !s.summaryAt.IsZero() && time.Since(s.summaryAt) < 3*time.Second {
		return s.summaryCache, nil
	}
	sum, err := s.Locations.Summary(ctx)
	if err != nil {
		return domain.FleetSummary{}, err
	}
	s.summaryCache = sum
	s.summaryAt = time.Now()
	return sum, nil
}

func (s *Service) LocationPage(ctx context.Context, filter domain.LocationFilter) (domain.LocationPage, error) {
	return s.Locations.ListPage(ctx, filter)
}

func (s *Service) Fleet(ctx context.Context) (domain.Fleet, error) {
	summary, err := s.Locations.Summary(ctx)
	if err != nil {
		return domain.Fleet{}, err
	}
	return domain.Fleet{Summary: summary}, nil
}

func (s *Service) Location(ctx context.Context, id string) (domain.LocationView, error) {
	loc, err := s.Locations.Get(ctx, id)
	if err != nil {
		return domain.LocationView{}, err
	}
	nodes, err := s.Nodes.ListByLocation(ctx, id)
	if err != nil {
		return domain.LocationView{}, err
	}
	mix, err := s.Printers.MixByLocation(ctx, id)
	if err != nil {
		return domain.LocationView{}, err
	}
	jobs, err := s.Jobs.ListActive(ctx)
	if err != nil {
		return domain.LocationView{}, err
	}
	active := 0
	for _, j := range jobs {
		if j.LocationID == id {
			active++
		}
	}
	view := s.composeView(loc, nodes, nil, active)
	view.PrinterTotal = mix.Total
	view.PrinterOnline = mix.Online
	view.OpenBreakers = mix.OpenBreakers
	view.LaserCount = mix.LaserCount
	view.MobileCount = mix.MobileCount
	view.IndustrialCount = mix.IndustrialCount
	view.Health = domain.DeriveHealth(view)
	return view, nil
}

func (s *Service) LocationPrinters(ctx context.Context, filter domain.PrinterFilter) (domain.PrinterPage, error) {
	if _, err := s.Locations.Get(ctx, filter.LocationID); err != nil {
		return domain.PrinterPage{}, err
	}
	return s.Printers.ListPage(ctx, filter)
}

func (s *Service) Printer(ctx context.Context, id string) (domain.Printer, error) {
	return s.Printers.Get(ctx, id)
}

func (s *Service) JobPage(ctx context.Context, filter domain.JobFilter) (domain.JobPage, error) {
	return s.Jobs.ListPage(ctx, filter)
}

func (s *Service) composeView(loc domain.Location, nodes []domain.Node, printers []domain.Printer, active int) domain.LocationView {
	view := domain.LocationView{
		Location:     loc,
		Enrollment:   domain.EnrollmentUnenrolled,
		NodeCount:    len(nodes),
		ActiveJobs:   active,
		Printers:     printers,
		PrinterTotal: len(printers),
	}
	for _, n := range nodes {
		if n.Status == domain.EnrollmentEnrolled {
			view.EnrolledNodeCount++
			view.Enrollment = domain.EnrollmentEnrolled
		}
	}
	for _, p := range printers {
		if p.CircuitBreaker == domain.BreakerOpen {
			view.OpenBreakers++
		}
		if p.Status != domain.PrinterOffline && p.CircuitBreaker != domain.BreakerOpen {
			view.PrinterOnline++
		}
	}
	view.Health = domain.DeriveHealth(view)
	return view
}

func (s *Service) SubmitJob(ctx context.Context, principal domain.Principal, printerID string, contentType string, body io.Reader, size int64, opts domain.JobOptions) (domain.Job, error) {
	printer, err := s.Printers.Get(ctx, printerID)
	if err != nil {
		return domain.Job{}, err
	}
	if opts.Copies < 1 {
		opts.Copies = 1
	}
	if opts.PaperSize == "" {
		opts.PaperSize = "A4"
	}
	if contentType == "" {
		contentType = "application/pdf"
	}
	jobID := uuid.NewString()
	key := fmt.Sprintf("jobs/%s/%s.pdf", printer.LocationID, jobID)
	if err := s.Objects.Put(ctx, key, contentType, body, size); err != nil {
		return domain.Job{}, fmt.Errorf("store job payload: %w", err)
	}
	job := domain.Job{
		ID:           jobID,
		LocationID:   printer.LocationID,
		PrinterID:    printer.ID,
		NodeID:       printer.NodeID,
		State:        domain.JobHeld,
		ObjectKey:    key,
		ContentType:  contentType,
		SubmitterSub: principal.Subject,
		Title:        opts.Title,
		Options:      opts,
	}
	if err := s.Jobs.Create(ctx, job); err != nil {
		return domain.Job{}, err
	}
	return job, nil
}

func (s *Service) ReleaseAtPrinter(ctx context.Context, locationID, printerID, subject, method, pin string) (int, error) {
	if subject == "" {
		return 0, fmt.Errorf("associate identity is required")
	}
	want := domain.AuthMethodFor(subject)
	if method == "" {
		method = want
	}
	if method != want {
		return 0, fmt.Errorf("this job requires %s release", want)
	}
	if method == "pin" && pin != "" && pin != domain.ExpectedPIN(subject) {
		return 0, fmt.Errorf("invalid PIN")
	}
	if _, err := s.Locations.Get(ctx, locationID); err != nil {
		return 0, err
	}
	printer, err := s.Printers.Get(ctx, printerID)
	if err != nil {
		return 0, err
	}
	if printer.LocationID != locationID {
		return 0, fmt.Errorf("printer is not at this site")
	}
	jobs, err := s.Jobs.ListHeldForUser(ctx, locationID, subject)
	if err != nil {
		return 0, err
	}
	released := 0
	for _, job := range jobs {
		if err := s.Jobs.Rebind(ctx, job.ID, printer.ID, valueOrEmpty(printer.NodeID)); err != nil {
			continue
		}
		if err := s.Jobs.UpdateState(ctx, job.ID, domain.JobQueued, ""); err != nil {
			continue
		}
		job.PrinterID = printer.ID
		job.NodeID = printer.NodeID
		job.State = domain.JobQueued
		if job.NodeID != nil && s.Dispatch.IsConnected(*job.NodeID) && s.Dispatch.Publish(job) {
			_ = s.Jobs.AssignNode(ctx, job.ID, *job.NodeID)
			job.State = domain.JobDispatched
		}
		released++
	}
	return released, nil
}

func valueOrEmpty(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

func (s *Service) Job(ctx context.Context, id string) (domain.Job, error) {
	return s.Jobs.Get(ctx, id)
}

func (s *Service) CancelJob(ctx context.Context, id, by string) (domain.Job, error) {
	job, err := s.Jobs.Get(ctx, id)
	if err != nil {
		return domain.Job{}, err
	}
	switch job.State {
	case domain.JobHeld, domain.JobQueued, domain.JobDispatched, domain.JobPrinting:
	default:
		return domain.Job{}, fmt.Errorf("job %s is %s and cannot be canceled", id, job.State)
	}
	note := "canceled by operator"
	if strings.TrimSpace(by) != "" {
		note = "canceled by " + by
	}
	if job.State == domain.JobPrinting {
		note += "; agent may finish the current page"
	}
	if err := s.Jobs.UpdateState(ctx, id, domain.JobCanceled, note); err != nil {
		return domain.Job{}, err
	}
	return s.Jobs.Get(ctx, id)
}

func (s *Service) RetryJob(ctx context.Context, id, by string) (domain.Job, error) {
	job, err := s.Jobs.Get(ctx, id)
	if err != nil {
		return domain.Job{}, err
	}
	switch job.State {
	case domain.JobFailed, domain.JobCanceled, domain.JobCompleted:
	default:
		return domain.Job{}, fmt.Errorf("job %s is %s; retry a failed, canceled, or completed job", id, job.State)
	}
	job, err = s.Jobs.Requeue(ctx, id)
	if err != nil {
		return domain.Job{}, err
	}
	if job.NodeID == nil || *job.NodeID == "" {
		if printer, perr := s.Printers.Get(ctx, job.PrinterID); perr == nil {
			job.NodeID = printer.NodeID
			if printer.NodeID != nil {
				_ = s.Jobs.AssignNode(ctx, job.ID, *printer.NodeID)
			}
		}
	}
	if job.NodeID != nil && s.Dispatch != nil && s.Dispatch.IsConnected(*job.NodeID) && s.Dispatch.Publish(job) {
		_ = s.Jobs.AssignNode(ctx, job.ID, *job.NodeID)
		job.State = domain.JobDispatched
	}
	_ = by
	return job, nil
}

func (s *Service) CancelPrinterJobs(ctx context.Context, printerID, by string) (int, error) {
	if _, err := s.Printers.Get(ctx, printerID); err != nil {
		return 0, err
	}
	note := "canceled by operator (printer queue)"
	if strings.TrimSpace(by) != "" {
		note = "canceled by " + by + " (printer queue)"
	}
	return s.Jobs.CancelActive(ctx, printerID, note)
}

func (s *Service) RetryPrinterJobs(ctx context.Context, printerID, by string) (int, error) {
	if _, err := s.Printers.Get(ctx, printerID); err != nil {
		return 0, err
	}
	page, err := s.Jobs.ListPage(ctx, domain.JobFilter{
		PrinterID: printerID,
		State:     "failed",
		Page:      1,
		PageSize:  40,
		ItemsOnly: true,
	})
	if err != nil {
		return 0, err
	}
	n := 0
	for _, job := range page.Items {
		if _, err := s.RetryJob(ctx, job.ID, by); err == nil {
			n++
		}
	}
	canceled, err := s.Jobs.ListPage(ctx, domain.JobFilter{
		PrinterID: printerID,
		State:     "canceled",
		Page:      1,
		PageSize:  40,
		ItemsOnly: true,
	})
	if err != nil {
		return n, nil
	}
	for _, job := range canceled.Items {
		if _, err := s.RetryJob(ctx, job.ID, by); err == nil {
			n++
		}
	}
	return n, nil
}

func (s *Service) MoveJob(ctx context.Context, id, printerID, by string) (domain.Job, error) {
	job, err := s.Jobs.Get(ctx, id)
	if err != nil {
		return domain.Job{}, err
	}
	printerID = strings.TrimSpace(printerID)
	if printerID == "" {
		return domain.Job{}, fmt.Errorf("printerId is required")
	}
	if printerID == job.PrinterID {
		return domain.Job{}, fmt.Errorf("job is already on %s", printerID)
	}
	dest, err := s.Printers.Get(ctx, printerID)
	if err != nil {
		return domain.Job{}, err
	}
	if dest.LocationID != job.LocationID {
		return domain.Job{}, fmt.Errorf("destination printer is not at this site")
	}
	if dest.Status == domain.PrinterOffline {
		return domain.Job{}, fmt.Errorf("destination printer is offline")
	}
	if dest.CircuitBreaker == domain.BreakerOpen {
		return domain.Job{}, fmt.Errorf("destination printer circuit is open")
	}
	note := "moved by operator from " + job.PrinterID + " to " + dest.ID
	if strings.TrimSpace(by) != "" {
		note = "moved by " + by + " from " + job.PrinterID + " to " + dest.ID
	}
	if err := s.Jobs.Rebind(ctx, job.ID, dest.ID, valueOrEmpty(dest.NodeID)); err != nil {
		return domain.Job{}, err
	}
	switch job.State {
	case domain.JobHeld:
		if err := s.Jobs.UpdateState(ctx, job.ID, domain.JobHeld, note); err != nil {
			return domain.Job{}, err
		}
	case domain.JobFailed, domain.JobCanceled, domain.JobCompleted:
		if _, err := s.Jobs.Requeue(ctx, job.ID); err != nil {
			return domain.Job{}, err
		}
		if err := s.Jobs.UpdateState(ctx, job.ID, domain.JobQueued, note); err != nil {
			return domain.Job{}, err
		}
	default:
		if err := s.Jobs.UpdateState(ctx, job.ID, domain.JobQueued, note); err != nil {
			return domain.Job{}, err
		}
	}
	job, err = s.Jobs.Get(ctx, id)
	if err != nil {
		return domain.Job{}, err
	}
	job.PrinterID = dest.ID
	job.NodeID = dest.NodeID
	if job.State != domain.JobHeld && dest.NodeID != nil && s.Dispatch != nil && s.Dispatch.IsConnected(*dest.NodeID) && s.Dispatch.Publish(job) {
		_ = s.Jobs.AssignNode(ctx, job.ID, *dest.NodeID)
		job.State = domain.JobDispatched
	}
	return job, nil
}

func (s *Service) MoveTargets(ctx context.Context, jobID, query string) (domain.Job, []domain.Printer, error) {
	job, err := s.Jobs.Get(ctx, jobID)
	if err != nil {
		return domain.Job{}, nil, err
	}
	src, err := s.Printers.Get(ctx, job.PrinterID)
	if err != nil {
		return domain.Job{}, nil, err
	}
	page, err := s.Printers.ListPage(ctx, domain.PrinterFilter{
		LocationID:  job.LocationID,
		DeviceClass: src.DeviceClass,
		Query:       strings.TrimSpace(query),
		Breaker:     domain.BreakerClosed,
		Page:        1,
		PageSize:    80,
	})
	if err != nil {
		return domain.Job{}, nil, err
	}
	out := usableMoveTargets(page.Items, src.ID)
	if len(out) == 0 && query == "" {
		page, err = s.Printers.ListPage(ctx, domain.PrinterFilter{
			LocationID: job.LocationID,
			Breaker:    domain.BreakerClosed,
			Page:       1,
			PageSize:   80,
		})
		if err != nil {
			return domain.Job{}, nil, err
		}
		out = usableMoveTargets(page.Items, src.ID)
	}
	return job, out, nil
}

func usableMoveTargets(items []domain.Printer, fromID string) []domain.Printer {
	out := make([]domain.Printer, 0, len(items))
	for _, p := range items {
		if p.ID == fromID || p.Status == domain.PrinterOffline {
			continue
		}
		out = append(out, p)
	}
	return out
}

func (s *Service) RecentJobs(ctx context.Context, limit int) ([]domain.Job, error) {
	return s.Jobs.ListRecent(ctx, limit)
}

func (s *Service) PresignJob(ctx context.Context, job domain.Job) (string, time.Time, error) {
	ttl := s.URLTTL
	if ttl == 0 {
		ttl = 5 * time.Minute
	}
	url, err := s.Objects.PresignGet(ctx, job.ObjectKey, ttl)
	if err != nil {
		return "", time.Time{}, err
	}
	return url, time.Now().Add(ttl), nil
}

func (s *Service) RegisterNode(ctx context.Context, nodeID, locationID, version string, printers []domain.Printer) (domain.Node, error) {
	if _, err := s.Locations.Get(ctx, locationID); err != nil {
		return domain.Node{}, err
	}
	node := domain.Node{
		ID:           nodeID,
		LocationID:   locationID,
		Status:       domain.EnrollmentEnrolled,
		AgentVersion: version,
	}
	if err := s.Nodes.UpsertEnrolled(ctx, node); err != nil {
		return domain.Node{}, err
	}
	for i := range printers {
		printers[i].LocationID = locationID
		nid := nodeID
		printers[i].NodeID = &nid
		if printers[i].CircuitBreaker == "" {
			printers[i].CircuitBreaker = domain.BreakerClosed
		}
		if printers[i].Status == "" {
			printers[i].Status = domain.PrinterIdle
		}
	}
	if err := s.Printers.UpsertInventory(ctx, printers); err != nil {
		return domain.Node{}, err
	}
	return node, nil
}

func (s *Service) ListSimNodes(ctx context.Context, after string, limit int, locType domain.LocationType) ([]domain.SimNode, string, error) {
	if limit < 1 || limit > 100 {
		limit = 50
	}
	nodes, err := s.Nodes.ListSimPage(ctx, after, limit, locType)
	if err != nil {
		return nil, "", err
	}
	ids := make([]string, 0, len(nodes))
	for _, n := range nodes {
		ids = append(ids, n.NodeID)
	}
	printers, err := s.Printers.ListByNodeIDs(ctx, ids)
	if err != nil {
		return nil, "", err
	}
	byNode := make(map[string][]domain.Printer, len(nodes))
	for _, p := range printers {
		if p.NodeID == nil {
			continue
		}
		byNode[*p.NodeID] = append(byNode[*p.NodeID], p)
	}
	for i := range nodes {
		nodes[i].Printers = byNode[nodes[i].NodeID]
	}
	next := ""
	if len(nodes) == limit {
		next = nodes[len(nodes)-1].NodeID
	}
	return nodes, next, nil
}

func (s *Service) Heartbeat(ctx context.Context, nodeID, version string, printers []domain.Printer) error {
	node, err := s.Nodes.Get(ctx, nodeID)
	if err != nil {
		return err
	}
	if err := s.Nodes.Touch(ctx, nodeID, version); err != nil {
		return err
	}
	if len(printers) == 0 {
		return s.Printers.MarkNodeOnline(ctx, nodeID)
	}
	for i := range printers {
		printers[i].LocationID = node.LocationID
		nid := nodeID
		printers[i].NodeID = &nid
	}
	return s.Printers.ApplyHeartbeat(ctx, printers)
}

func (s *Service) DrainQueued(ctx context.Context, nodeID string) ([]domain.Job, error) {
	jobs, err := s.Jobs.ListQueuedForNode(ctx, nodeID)
	if err != nil {
		return nil, err
	}
	out := make([]domain.Job, 0, len(jobs))
	for _, job := range jobs {
		if err := s.Jobs.AssignNode(ctx, job.ID, nodeID); err != nil {
			return nil, err
		}
		nid := nodeID
		job.NodeID = &nid
		job.State = domain.JobDispatched
		out = append(out, job)
	}
	return out, nil
}

func (s *Service) ReportJob(ctx context.Context, jobID, nodeID string, state domain.JobState, errMsg string) error {
	if _, err := s.Jobs.Get(ctx, jobID); err != nil {
		return err
	}
	if err := s.Jobs.UpdateState(ctx, jobID, state, errMsg); err != nil {
		return err
	}
	if state == domain.JobPrinting {
		job, err := s.Jobs.Get(ctx, jobID)
		if err != nil {
			return err
		}
		return s.Printers.UpdateStatus(ctx, job.PrinterID, domain.PrinterPrinting, 1)
	}
	if state == domain.JobCompleted || state == domain.JobFailed {
		job, err := s.Jobs.Get(ctx, jobID)
		if err != nil {
			return err
		}
		return s.Printers.UpdateStatus(ctx, job.PrinterID, statusFromFailure(state, errMsg), 0)
	}
	_ = nodeID
	return nil
}

func statusFromFailure(state domain.JobState, errMsg string) domain.PrinterStatus {
	if state != domain.JobFailed {
		return domain.PrinterIdle
	}
	msg := strings.ToLower(errMsg)
	switch {
	case strings.Contains(msg, "paper") || strings.Contains(msg, "tray") || strings.Contains(msg, "media"):
		return domain.PrinterPaperOut
	case strings.Contains(msg, "offline") || strings.Contains(msg, "not responding") || strings.Contains(msg, "radio"):
		return domain.PrinterOffline
	case strings.Contains(msg, "malformed") || strings.Contains(msg, "circuit breaker"):
		return domain.PrinterIdle
	default:
		return domain.PrinterError
	}
}

func (s *Service) ReportBreakers(ctx context.Context, nodeID string, breakers map[string]domain.CircuitBreakerState) error {
	if _, err := s.Nodes.Get(ctx, nodeID); err != nil {
		return err
	}
	for printerID, state := range breakers {
		if err := s.Printers.UpdateBreaker(ctx, printerID, state); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) IngestAiEvent(ctx context.Context, in domain.AiEvent) (domain.AiEvent, *domain.AssociateNotice, error) {
	if s.AiEvents == nil {
		return domain.AiEvent{}, nil, fmt.Errorf("edge AI log is not configured")
	}
	printer, err := s.Printers.Get(ctx, in.PrinterID)
	if err != nil {
		return domain.AiEvent{}, nil, err
	}
	in.LocationID = printer.LocationID
	if in.ID == "" {
		in.ID = uuid.NewString()
	}
	if in.CreatedAt.IsZero() {
		in.CreatedAt = time.Now().UTC()
	}
	if in.Actions == nil {
		in.Actions = []string{}
	}
	if in.Steps == nil {
		in.Steps = []string{}
	}
	document := domain.IsDocumentFault(in.Fault)
	if in.Phase == "predicted" {
		in.Recovered = true
		in.BreakerIsolated = false
	}
	if document {
		in.Phase = "cleared"
		in.Recovered = false
		in.BreakerIsolated = false
		if in.Diagnosis == "" {
			in.Diagnosis = "RIP rejected the payload. This is a document fault, not a device fault."
		}
	} else if in.Phase == "" {
		switch {
		case in.Recovered:
			in.Phase = "recovered"
		case in.BreakerIsolated:
			in.Phase = "failed"
		default:
			in.Phase = "failed"
		}
	}
	if err := s.AiEvents.CreateEvent(ctx, in); err != nil {
		return domain.AiEvent{}, nil, err
	}
	if s.Jobs != nil {
		stampPrinter := in.PrinterID
		if document {
			stampPrinter = ""
			if in.JobID != "" {
				_ = s.Jobs.UpdateState(ctx, in.JobID, domain.JobFailed, "malformed PDF rejected; cleared from queue")
			}
		}
		_ = s.Jobs.SetAiPhase(ctx, in.JobID, stampPrinter, in.Phase)
	}
	s.maybeOpenRepair(ctx, in, printer)
	if !in.BreakerIsolated {
		return in, nil, nil
	}
	notice := domain.AssociateNotice{
		ID:           uuid.NewString(),
		LocationID:   printer.LocationID,
		JobID:        in.JobID,
		PrinterID:    printer.ID,
		PrinterName:  printer.Name,
		SubmitterSub: "associate",
		Title:        "Printer malfunctioning",
		AiEventID:    in.ID,
	}
	if in.JobID != "" {
		if job, err := s.Jobs.Get(ctx, in.JobID); err == nil {
			notice.SubmitterSub = job.SubmitterSub
			in.SubmitterSub = job.SubmitterSub
			if job.Title != "" {
				notice.Title = fmt.Sprintf("%s cannot print — %s is down", job.Title, printer.Name)
			}
		}
	}
	if alt, err := s.Printers.NearestAvailable(ctx, printer.LocationID, printer.ID, printer.DeviceClass); err == nil {
		notice.AlternativePrinterID = alt.ID
		notice.AlternativePrinterName = alt.Name
		in.AlternativePrinterID = alt.ID
		in.AlternativePrinterName = alt.Name
		notice.Message = fmt.Sprintf(
			"%s: %s is malfunctioning. Edge AI is %.0f%% certain it cannot recover the device and isolated it. Use %s (%s) — closest available alternative at this site.",
			notice.SubmitterSub, printer.Name, in.UnrecoverableConfidence*100, alt.Name, alt.ID,
		)
	} else {
		notice.Message = fmt.Sprintf(
			"%s: %s is malfunctioning. Edge AI is %.0f%% certain it cannot recover the device and isolated it. No healthy alternative is online at this site.",
			notice.SubmitterSub, printer.Name, in.UnrecoverableConfidence*100,
		)
	}
	if err := s.AiEvents.CreateNotice(ctx, notice); err != nil {
		return in, nil, err
	}
	return in, &notice, nil
}

func (s *Service) LocationAiLog(ctx context.Context, locationID string, limit int) (domain.AiEventPage, error) {
	if _, err := s.Locations.Get(ctx, locationID); err != nil {
		return domain.AiEventPage{}, err
	}
	if s.AiEvents == nil {
		return domain.AiEventPage{}, nil
	}
	page, err := s.AiEvents.ListByLocation(ctx, locationID, limit)
	if err != nil {
		return domain.AiEventPage{}, err
	}
	stats, samples, err := s.AiEvents.SiteSnapshot(ctx, locationID, 200)
	if err != nil {
		return page, nil
	}
	page.Stats = stats
	page.Analysis = aiops.Analyze(samples)
	return page, nil
}

func (s *Service) ListAiEvents(ctx context.Context, kind, window string, page, pageSize int, lifetime bool) (domain.AiEventList, error) {
	if s.AiEvents == nil {
		return domain.AiEventList{Kind: kind}, nil
	}
	win := parseWindow(window)
	if lifetime {
		win = 7 * 24 * time.Hour
	}
	return s.AiEvents.ListPage(ctx, domain.AiEventFilter{
		Kind:     kind,
		Since:    time.Now().UTC().Add(-win),
		Page:     page,
		PageSize: pageSize,
	})
}

func (s *Service) AiHistory(ctx context.Context, window, bucket string) (domain.AiHistory, error) {
	if s.AiEvents == nil {
		return domain.AiHistory{}, nil
	}
	win := parseWindow(window)
	buck := parseBucket(bucket, win)
	since := time.Now().UTC().Add(-win)
	hist, err := s.AiEvents.History(ctx, since, buck)
	if err != nil {
		return domain.AiHistory{}, err
	}
	counts, err := s.AiEvents.Effectiveness(ctx, since)
	if err != nil {
		return domain.AiHistory{}, err
	}
	hist.Totals.Predicted = counts.Predicted
	hist.Effectiveness = aiops.Model(counts, hist.Until.Sub(hist.Since))
	return hist, nil
}

func (s *Service) SnapshotLoop(ctx context.Context) {
	if s.Stats == nil {
		return
	}
	if err := s.Stats.Capture(ctx); err != nil {
		log.Printf("stats snapshot: %v", err)
	} else {
		log.Printf("stats snapshot: keeping estate counters")
	}
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.Stats.Capture(ctx); err != nil {
				log.Printf("stats snapshot: %v", err)
			}
		}
	}
}

func (s *Service) SimDashboard(ctx context.Context, window, bucket string) (domain.SimDashboard, error) {
	if s.Stats == nil {
		return domain.SimDashboard{}, nil
	}
	win := parseWindow(window)
	buck := parseBucket(bucket, win)
	since := time.Now().UTC().Add(-win)
	dash, err := s.Stats.Dashboard(ctx, since, buck)
	if err != nil {
		return domain.SimDashboard{}, err
	}
	dash.Window = windowLabelFor(win)
	return dash, nil
}

func windowLabelFor(d time.Duration) string {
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

func parseWindow(raw string) time.Duration {
	switch raw {
	case "30m":
		return 30 * time.Minute
	case "6h":
		return 6 * time.Hour
	case "24h":
		return 24 * time.Hour
	case "7d", "all":
		return 7 * 24 * time.Hour
	default:
		return 2 * time.Hour
	}
}

func parseBucket(raw string, window time.Duration) time.Duration {
	switch raw {
	case "1m":
		return time.Minute
	case "5m":
		return 5 * time.Minute
	case "15m":
		return 15 * time.Minute
	case "1h":
		return time.Hour
	}
	switch {
	case window <= 30*time.Minute:
		return time.Minute
	case window <= 2*time.Hour:
		return 5 * time.Minute
	case window <= 6*time.Hour:
		return 15 * time.Minute
	case window <= 24*time.Hour:
		return time.Hour
	default:
		return 6 * time.Hour
	}
}
