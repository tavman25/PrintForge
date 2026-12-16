package httpapi

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"printforge/orchestrator/internal/auth"
	"printforge/orchestrator/internal/domain"
	"printforge/orchestrator/internal/traffic"
	"printforge/orchestrator/internal/usecase"
)

type FileObjects interface {
	Verify(key, exp, sig string) error
	Open(key string) (*os.File, error)
}

type Server struct {
	svc            *usecase.Service
	auth           *auth.Validator
	objects        FileObjects
	traffic        *traffic.Engine
	bootstrapToken string
	mux            *http.ServeMux
}

func New(svc *usecase.Service, validator *auth.Validator, objects FileObjects, bootstrapToken string, engine *traffic.Engine) *Server {
	s := &Server{svc: svc, auth: validator, objects: objects, traffic: engine, bootstrapToken: bootstrapToken, mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /healthz", s.health)
	s.mux.HandleFunc("GET /v1/fleet", s.requireAuth(s.fleet))
	s.mux.HandleFunc("GET /v1/fleet/summary", s.requireAuth(s.fleetSummary))
	s.mux.HandleFunc("GET /v1/locations/{id}/printers", s.requireAuth(s.locationPrinters))
	s.mux.HandleFunc("GET /v1/locations/{id}", s.requireAuth(s.location))
	s.mux.HandleFunc("GET /v1/locations", s.requireAuth(s.locations))
	s.mux.HandleFunc("GET /v1/printers/{id}", s.requireAuth(s.printer))
	s.mux.HandleFunc("GET /v1/jobs/{id}", s.requireAuth(s.job))
	s.mux.HandleFunc("GET /v1/jobs", s.requireAuth(s.jobs))
	s.mux.HandleFunc("POST /v1/jobs", s.requireAuth(s.submitJob))
	s.mux.HandleFunc("POST /v1/jobs/{id}/release", s.requireAuth(s.releaseJob))
	s.mux.HandleFunc("POST /v1/jobs/{id}/cancel", s.requireAuth(s.cancelJob))
	s.mux.HandleFunc("POST /v1/jobs/{id}/retry", s.requireAuth(s.retryJob))
	s.mux.HandleFunc("POST /v1/jobs/{id}/move", s.requireAuth(s.moveJob))
	s.mux.HandleFunc("GET /v1/jobs/{id}/queues", s.requireAuth(s.moveTargets))
	s.mux.HandleFunc("POST /v1/printers/{id}/jobs/cancel", s.requireAuth(s.cancelPrinterJobs))
	s.mux.HandleFunc("POST /v1/printers/{id}/jobs/retry", s.requireAuth(s.retryPrinterJobs))
	s.mux.HandleFunc("POST /v1/locations/{id}/release", s.requireAuth(s.releaseAtLocation))
	s.mux.HandleFunc("GET /v1/locations/{id}/ai-events", s.requireAuth(s.locationAiEvents))
	s.mux.HandleFunc("GET /v1/ai/history", s.requireAuth(s.aiHistory))
	s.mux.HandleFunc("GET /v1/ai/events", s.requireAuth(s.aiEvents))
	s.mux.HandleFunc("GET /v1/stats", s.requireAuth(s.simStats))
	s.mux.HandleFunc("GET /v1/management", s.requireAuth(s.managementDesk))
	s.mux.HandleFunc("POST /v1/repairs/{id}/decide", s.requireAuth(s.decideRepair))
	s.mux.HandleFunc("POST /v1/printers/{id}/commands", s.requireAuth(s.issueDeviceCommand))
	s.mux.HandleFunc("GET /v1/edge/commands", s.requireSimAuth(s.edgeCommands))
	s.mux.HandleFunc("POST /v1/edge/commands/{id}/result", s.requireSimAuth(s.ackDeviceCommand))
	s.mux.HandleFunc("POST /v1/edge/ai-events", s.requireSimAuth(s.ingestAiEvent))
	s.mux.HandleFunc("GET /v1/edge/playbook", s.requireSimAuth(s.edgePlaybook))
	s.mux.HandleFunc("POST /v1/dev/token", s.devToken)
	s.mux.HandleFunc("GET /v1/dev/traffic", s.requireAuth(s.trafficStatus))
	s.mux.HandleFunc("POST /v1/dev/traffic/start", s.requireAuth(s.trafficStart))
	s.mux.HandleFunc("POST /v1/dev/traffic/stop", s.requireAuth(s.trafficStop))
	s.mux.HandleFunc("GET /v1/dev/sim/nodes", s.requireSimAuth(s.simNodes))
	s.mux.HandleFunc("GET /v1/objects", s.objectGet)
	return s
}

func (s *Server) Handler() http.Handler {
	return cors(s.mux)
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) objectGet(w http.ResponseWriter, r *http.Request) {
	if s.objects == nil {
		http.Error(w, "object store is not file-backed", http.StatusNotFound)
		return
	}
	key := r.URL.Query().Get("key")
	if err := s.objects.Verify(key, r.URL.Query().Get("exp"), r.URL.Query().Get("sig")); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	f, err := s.objects.Open(key)
	if err != nil {
		http.Error(w, "object not found", http.StatusNotFound)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/pdf")
	_, _ = io.Copy(w, f)
}

func (s *Server) fleet(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	s.fleetSummary(w, r, domain.Principal{})
}

func (s *Server) fleetSummary(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	summary, err := s.svc.FleetSummary(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"totalNodes":          summary.TotalNodes,
		"enrolledNodes":       summary.EnrolledNodes,
		"activeJobs":          summary.ActiveJobs,
		"openCircuitBreakers": summary.OpenCircuitBreakers,
		"locationCount":       summary.LocationCount,
		"siteCount":           summary.LocationCount,
		"printerTotal":        summary.PrinterTotal,
		"printerOnline":       summary.PrinterOnline,
		"laserCount":          summary.LaserCount,
		"mobileCount":         summary.MobileCount,
		"industrialCount":     summary.IndustrialCount,
	})
}

func (s *Server) locations(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
	result, err := s.svc.LocationPage(r.Context(), domain.LocationFilter{
		Type:     domain.LocationType(r.URL.Query().Get("type")),
		Format:   r.URL.Query().Get("format"),
		Query:    r.URL.Query().Get("q"),
		Health:   domain.LocationHealth(r.URL.Query().Get("health")),
		Breaker:  domain.CircuitBreakerState(r.URL.Query().Get("breaker")),
		Queue:    r.URL.Query().Get("queue"),
		Page:     page,
		PageSize: pageSize,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	items := make([]any, 0, len(result.Items))
	for _, loc := range result.Items {
		items = append(items, mapLocation(loc))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items":    items,
		"total":    result.Total,
		"page":     result.Page,
		"pageSize": result.PageSize,
	})
}

func (s *Server) location(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	id := r.PathValue("id")
	view, err := s.svc.Location(r.Context(), id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, mapLocation(view))
}

func (s *Server) locationPrinters(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
	result, err := s.svc.LocationPrinters(r.Context(), domain.PrinterFilter{
		LocationID:  r.PathValue("id"),
		DeviceClass: r.URL.Query().Get("class"),
		Query:       r.URL.Query().Get("q"),
		Status:      domain.PrinterStatus(r.URL.Query().Get("status")),
		Breaker:     domain.CircuitBreakerState(r.URL.Query().Get("breaker")),
		Page:        page,
		PageSize:    pageSize,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	items := make([]any, 0, len(result.Items))
	for _, p := range result.Items {
		items = append(items, mapPrinter(p))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items":           items,
		"total":           result.Total,
		"page":            result.Page,
		"pageSize":        result.PageSize,
		"online":          result.Online,
		"openBreakers":    result.OpenBreakers,
		"laserCount":      result.LaserCount,
		"mobileCount":     result.MobileCount,
		"industrialCount": result.IndustrialCount,
	})
}

func (s *Server) jobs(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
	if pageSize == 0 {
		if limit, _ := strconv.Atoi(r.URL.Query().Get("limit")); limit > 0 {
			pageSize = limit
		}
	}
	itemsOnly := r.URL.Query().Get("itemsOnly")
	result, err := s.svc.JobPage(r.Context(), domain.JobFilter{
		LocationID:  r.URL.Query().Get("locationId"),
		PrinterID:   r.URL.Query().Get("printerId"),
		State:       r.URL.Query().Get("state"),
		Page:        page,
		PageSize:    pageSize,
		ItemsOnly:   itemsOnly == "1" || itemsOnly == "true",
		Work:        r.URL.Query().Get("work"),
		DeviceClass: r.URL.Query().Get("class"),
		Auth:        r.URL.Query().Get("auth"),
		Env:         r.URL.Query().Get("env"),
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	out := make([]any, 0, len(result.Items))
	for _, job := range result.Items {
		out = append(out, mapJob(job))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items":     out,
		"total":     result.Total,
		"page":      result.Page,
		"pageSize":  result.PageSize,
		"held":      result.Held,
		"waiting":   result.Waiting,
		"printing":  result.Printing,
		"failed":    result.Failed,
		"completed": result.Completed,
		"canceled":  result.Canceled,
		"stuck":     result.Stuck,
	})
}

func (s *Server) printer(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	p, err := s.svc.Printer(r.Context(), r.PathValue("id"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, mapPrinter(p))
}

func (s *Server) trafficStatus(w http.ResponseWriter, _ *http.Request, _ domain.Principal) {
	writeJSON(w, http.StatusOK, s.traffic.Status())
}

func (s *Server) trafficStart(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	var body struct {
		Mode          string  `json:"mode"`
		JobsPerSec    int     `json:"jobsPerSec"`
		DurationSec   int     `json:"durationSec"`
		MalformedRate float64 `json:"malformedRate"`
		FocusPrinters int     `json:"focusPrinters"`
		LocationID    string  `json:"locationId"`
		LocationType  string  `json:"locationType"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&body)
	}
	if err := s.traffic.Start(r.Context(), traffic.Config{
		Mode:          body.Mode,
		JobsPerSec:    body.JobsPerSec,
		DurationSec:   body.DurationSec,
		MalformedRate: body.MalformedRate,
		FocusPrinters: body.FocusPrinters,
		LocationID:    body.LocationID,
		LocationType:  domain.LocationType(body.LocationType),
	}); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	writeJSON(w, http.StatusAccepted, s.traffic.Status())
}

func (s *Server) trafficStop(w http.ResponseWriter, _ *http.Request, _ domain.Principal) {
	s.traffic.Stop()
	writeJSON(w, http.StatusOK, s.traffic.Status())
}

func (s *Server) job(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	job, err := s.svc.Job(r.Context(), r.PathValue("id"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, mapJob(job))
}

func (s *Server) submitJob(w http.ResponseWriter, r *http.Request, principal domain.Principal) {
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		http.Error(w, "expected multipart form", http.StatusBadRequest)
		return
	}
	printerID := r.FormValue("printerId")
	if printerID == "" {
		http.Error(w, "printerId is required", http.StatusBadRequest)
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		http.Error(w, "file is required", http.StatusBadRequest)
		return
	}
	defer file.Close()
	contentType := header.Header.Get("Content-Type")
	copies, _ := strconv.Atoi(r.FormValue("copies"))
	opts := domain.JobOptions{
		Duplex:    r.FormValue("duplex") != "false",
		Color:     r.FormValue("color") == "true",
		Copies:    copies,
		PaperSize: r.FormValue("paperSize"),
		Staple:    r.FormValue("staple") == "true",
	}
	job, err := s.svc.SubmitJob(r.Context(), principal, printerID, contentType, file, header.Size, opts)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusAccepted, mapJob(job))
}

func (s *Server) cancelJob(w http.ResponseWriter, r *http.Request, p domain.Principal) {
	job, err := s.svc.CancelJob(r.Context(), r.PathValue("id"), p.Subject)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}
	writeJSON(w, http.StatusOK, mapJob(job))
}

func (s *Server) retryJob(w http.ResponseWriter, r *http.Request, p domain.Principal) {
	job, err := s.svc.RetryJob(r.Context(), r.PathValue("id"), p.Subject)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}
	writeJSON(w, http.StatusOK, mapJob(job))
}

func (s *Server) cancelPrinterJobs(w http.ResponseWriter, r *http.Request, p domain.Principal) {
	n, err := s.svc.CancelPrinterJobs(r.Context(), r.PathValue("id"), p.Subject)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"canceled": n})
}

func (s *Server) retryPrinterJobs(w http.ResponseWriter, r *http.Request, p domain.Principal) {
	n, err := s.svc.RetryPrinterJobs(r.Context(), r.PathValue("id"), p.Subject)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"retried": n})
}

func (s *Server) moveJob(w http.ResponseWriter, r *http.Request, p domain.Principal) {
	var body struct {
		PrinterID string `json:"printerId"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&body)
	}
	job, err := s.svc.MoveJob(r.Context(), r.PathValue("id"), body.PrinterID, p.Subject)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}
	writeJSON(w, http.StatusOK, mapJob(job))
}

func (s *Server) moveTargets(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	job, items, err := s.svc.MoveTargets(r.Context(), r.PathValue("id"), r.URL.Query().Get("q"))
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}
	out := make([]any, 0, len(items))
	for _, p := range items {
		out = append(out, mapPrinter(p))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"job":   mapJob(job),
		"items": out,
	})
}

func (s *Server) releaseJob(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	job, err := s.svc.Job(r.Context(), r.PathValue("id"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	var body struct {
		PrinterID string `json:"printerId"`
		Method    string `json:"method"`
		PIN       string `json:"pin"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&body)
	}
	if body.PrinterID == "" {
		body.PrinterID = job.PrinterID
	}
	n, err := s.svc.ReleaseAtPrinter(r.Context(), job.LocationID, body.PrinterID, job.SubmitterSub, body.Method, body.PIN)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"released": n, "method": domain.AuthMethodFor(job.SubmitterSub)})
}

func (s *Server) releaseAtLocation(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	var body struct {
		PrinterID string `json:"printerId"`
		Subject   string `json:"subject"`
		Method    string `json:"method"`
		PIN       string `json:"pin"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&body)
	}
	n, err := s.svc.ReleaseAtPrinter(r.Context(), r.PathValue("id"), body.PrinterID, body.Subject, body.Method, body.PIN)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"released": n, "method": body.Method, "subject": body.Subject})
}

func (s *Server) devToken(w http.ResponseWriter, r *http.Request) {
	token, err := s.auth.MintDev("ho-operator", "operator@printforge.local", 12*time.Hour)
	if err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"token": token})
}

func (s *Server) simNodes(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	nodes, next, err := s.svc.ListSimNodes(r.Context(), r.URL.Query().Get("after"), limit, domain.LocationType(r.URL.Query().Get("type")))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	items := make([]any, 0, len(nodes))
	for _, node := range nodes {
		printers := make([]any, 0, len(node.Printers))
		for _, p := range node.Printers {
			printers = append(printers, map[string]any{
				"id":           p.ID,
				"name":         p.Name,
				"model":        p.Model,
				"vendor":       p.Vendor,
				"deviceClass":  p.DeviceClass,
				"channel":      p.Channel,
				"queueName":    p.QueueName,
				"capabilities": p.Capabilities,
			})
		}
		items = append(items, map[string]any{
			"nodeId":       node.NodeID,
			"locationId":   node.LocationID,
			"locationType": node.LocationType,
			"printers":     printers,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items":     items,
		"nextAfter": next,
	})
}

type aiEventIn struct {
	NodeID                  string   `json:"nodeId"`
	PrinterID               string   `json:"printerId"`
	JobID                   string   `json:"jobId"`
	Fault                   string   `json:"fault"`
	Diagnosis               string   `json:"diagnosis"`
	Actions                 []string `json:"actions"`
	Steps                   []string `json:"steps"`
	Recovered               bool     `json:"recovered"`
	UnrecoverableConfidence float64  `json:"unrecoverableConfidence"`
	BreakerIsolated         bool     `json:"breakerIsolated"`
	Phase                   string   `json:"phase"`
}

func (s *Server) edgePlaybook(w http.ResponseWriter, r *http.Request) {
	nodeID := r.URL.Query().Get("nodeId")
	if nodeID == "" {
		http.Error(w, "nodeId is required", http.StatusBadRequest)
		return
	}
	hints, locationID, err := s.svc.EdgePlaybook(r.Context(), nodeID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	out := make([]any, 0, len(hints))
	for _, hint := range hints {
		out = append(out, map[string]any{
			"family":        hint.Family,
			"preferAction":  hint.PreferAction,
			"weight":        hint.Weight,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"locationId": locationID,
		"hints":      out,
	})
}

func (s *Server) ingestAiEvent(w http.ResponseWriter, r *http.Request) {
	var in aiEventIn
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, "invalid edge AI event", http.StatusBadRequest)
		return
	}
	if in.PrinterID == "" {
		http.Error(w, "printerId is required", http.StatusBadRequest)
		return
	}
	event, notice, err := s.svc.IngestAiEvent(r.Context(), domain.AiEvent{
		NodeID:                  in.NodeID,
		PrinterID:               in.PrinterID,
		JobID:                   in.JobID,
		Fault:                   in.Fault,
		Diagnosis:               in.Diagnosis,
		Actions:                 in.Actions,
		Steps:                   in.Steps,
		Recovered:               in.Recovered,
		UnrecoverableConfidence: in.UnrecoverableConfidence,
		BreakerIsolated:         in.BreakerIsolated,
		Phase:                   in.Phase,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	payload := map[string]any{"event": mapAiEvent(event)}
	if notice != nil {
		payload["notice"] = mapNotice(*notice)
	}
	writeJSON(w, http.StatusAccepted, payload)
}

func (s *Server) locationAiEvents(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	page, err := s.svc.LocationAiLog(r.Context(), r.PathValue("id"), limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	events := make([]any, 0, len(page.Events))
	for _, ev := range page.Events {
		events = append(events, mapAiEvent(ev))
	}
	notices := make([]any, 0, len(page.Notices))
	for _, n := range page.Notices {
		notices = append(notices, mapNotice(n))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"events":   events,
		"notices":  notices,
		"stats":    mapAiStats(page.Stats),
		"analysis": mapAiAnalysis(page.Analysis),
	})
}

func (s *Server) simStats(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	dash, err := s.svc.SimDashboard(r.Context(), r.URL.Query().Get("window"), r.URL.Query().Get("bucket"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, mapSimDashboard(dash))
}

func (s *Server) aiEvents(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
	lifetime := r.URL.Query().Get("life") == "1" || r.URL.Query().Get("lifetime") == "1"
	list, err := s.svc.ListAiEvents(r.Context(), r.URL.Query().Get("kind"), r.URL.Query().Get("window"), page, pageSize, lifetime)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	events := make([]any, 0, len(list.Events))
	for _, ev := range list.Events {
		events = append(events, mapAiEvent(ev))
	}
	notices := make([]any, 0, len(list.Notices))
	for _, n := range list.Notices {
		notices = append(notices, mapNotice(n))
	}
	tickets := make([]any, 0, len(list.Tickets))
	for _, t := range list.Tickets {
		tickets = append(tickets, mapRepair(t))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"kind":    list.Kind,
		"total":   list.Total,
		"events":  events,
		"notices": notices,
		"tickets": tickets,
	})
}

func (s *Server) aiHistory(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	hist, err := s.svc.AiHistory(r.Context(), r.URL.Query().Get("window"), r.URL.Query().Get("bucket"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, mapAiHistory(hist))
}

func (s *Server) issueDeviceCommand(w http.ResponseWriter, r *http.Request, p domain.Principal) {
	var body struct {
		Action   string         `json:"action"`
		Hostname string         `json:"hostname"`
		Duplex   *bool          `json:"duplex"`
		Color    *bool          `json:"color"`
		Sleep    *int           `json:"sleepMinutes"`
		Paper    string         `json:"defaultPaper"`
		Density  string         `json:"density"`
		Payload  map[string]any `json:"payload"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	payload := body.Payload
	if payload == nil {
		payload = map[string]any{}
	}
	if body.Hostname != "" {
		payload["hostname"] = body.Hostname
	}
	if body.Duplex != nil {
		payload["duplex"] = *body.Duplex
	}
	if body.Color != nil {
		payload["color"] = *body.Color
	}
	if body.Sleep != nil {
		payload["sleepMinutes"] = *body.Sleep
	}
	if body.Paper != "" {
		payload["defaultPaper"] = body.Paper
	}
	if body.Density != "" {
		payload["density"] = body.Density
	}
	cmd, err := s.svc.IssueDeviceCommand(r.Context(), r.PathValue("id"), body.Action, p.Subject, payload)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, mapDeviceCommand(cmd))
}

func (s *Server) edgeCommands(w http.ResponseWriter, r *http.Request) {
	nodeID := r.URL.Query().Get("nodeId")
	if nodeID == "" {
		http.Error(w, "nodeId is required", http.StatusBadRequest)
		return
	}
	cmds, err := s.svc.EdgeCommands(r.Context(), nodeID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	out := make([]any, 0, len(cmds))
	for _, cmd := range cmds {
		out = append(out, mapDeviceCommand(cmd))
	}
	writeJSON(w, http.StatusOK, map[string]any{"commands": out})
}

func (s *Server) ackDeviceCommand(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Status string `json:"status"`
		Result string `json:"result"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	cmd, err := s.svc.AckDeviceCommand(r.Context(), r.PathValue("id"), body.Status, body.Result)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, mapDeviceCommand(cmd))
}

func (s *Server) managementDesk(w http.ResponseWriter, r *http.Request, _ domain.Principal) {
	desk, err := s.svc.ManagementDesk(r.Context(), r.URL.Query().Get("q"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	tickets := make([]any, 0, len(desk.Tickets))
	for _, ticket := range desk.Tickets {
		tickets = append(tickets, mapRepair(ticket))
	}
	sites := make([]any, 0, len(desk.Sites))
	for _, site := range desk.Sites {
		sites = append(sites, map[string]any{
			"location":       mapLocation(site.Location),
			"stats":          mapAiStats(site.Stats),
			"analysis":       site.Analysis,
			"pendingRepairs": site.PendingRepairs,
		})
	}
	commands := make([]any, 0, len(desk.Commands))
	for _, cmd := range desk.Commands {
		commands = append(commands, mapDeviceCommand(cmd))
	}
	focus := make([]any, 0, len(desk.Focus))
	for _, printer := range desk.Focus {
		focus = append(focus, mapPrinter(printer))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tickets":  tickets,
		"sites":    sites,
		"commands": commands,
		"focus":    focus,
		"pending":  desk.Pending,
		"approved": desk.Approved,
		"rejected": desk.Rejected,
	})
}

func (s *Server) decideRepair(w http.ResponseWriter, r *http.Request, principal domain.Principal) {
	var body struct {
		Decision string `json:"decision"`
		Note     string `json:"note"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&body)
	}
	ticket, err := s.svc.DecideRepair(r.Context(), r.PathValue("id"), body.Decision, principal.Subject, body.Note)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, mapRepair(ticket))
}

func mapRepair(t domain.RepairTicket) map[string]any {
	var decided any
	if t.DecidedAt != nil {
		decided = t.DecidedAt.UTC().Format(time.RFC3339)
	}
	return map[string]any{
		"id":           t.ID,
		"locationId":   t.LocationID,
		"locationName": t.LocationName,
		"printerId":    t.PrinterID,
		"printerName":  t.PrinterName,
		"aiEventId":    t.AiEventID,
		"fault":        t.Fault,
		"diagnosis":    t.Diagnosis,
		"confidence":   t.Confidence,
		"action":       t.Action,
		"status":       t.Status,
		"note":         t.Note,
		"decidedBy":    t.DecidedBy,
		"decidedAt":    decided,
		"createdAt":    t.CreatedAt.UTC().Format(time.RFC3339),
		"updatedAt":    t.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

func (s *Server) requireAuth(next func(http.ResponseWriter, *http.Request, domain.Principal)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw := r.Header.Get("Authorization")
		if !strings.HasPrefix(strings.ToLower(raw), "bearer ") {
			http.Error(w, "missing bearer token", http.StatusUnauthorized)
			return
		}
		token := strings.TrimSpace(raw[7:])
		principal, err := s.auth.Validate(r.Context(), token)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r, principal)
	}
}

func (s *Server) requireSimAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.bootstrapToken != "" && r.Header.Get("x-agent-bootstrap-token") == s.bootstrapToken {
			next(w, r)
			return
		}
		raw := r.Header.Get("Authorization")
		if strings.HasPrefix(strings.ToLower(raw), "bearer ") {
			if _, err := s.auth.Validate(r.Context(), strings.TrimSpace(raw[7:])); err == nil {
				next(w, r)
				return
			}
		}
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}
}

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, x-agent-bootstrap-token")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func mapPrinter(p domain.Printer) map[string]any {
	weblink := any(nil)
	if p.WeblinkURL != nil {
		weblink = *p.WeblinkURL
	}
	return map[string]any{
		"id":             p.ID,
		"locationId":     p.LocationID,
		"name":           p.Name,
		"model":          p.Model,
		"vendor":         p.Vendor,
		"deviceClass":    p.DeviceClass,
		"channel":        p.Channel,
		"weblinkUrl":     weblink,
		"queueName":      p.QueueName,
		"status":         p.Status,
		"circuitBreaker": p.CircuitBreaker,
		"capabilities":   p.Capabilities,
		"queueDepth":     p.QueueDepth,
		"hostname":       p.Hostname,
		"driverVersion":  p.DriverVersion,
		"deviceConfig":   p.DeviceConfig,
	}
}

func mapDeviceCommand(cmd domain.DeviceCommand) map[string]any {
	return map[string]any{
		"id":          cmd.ID,
		"locationId":  cmd.LocationID,
		"printerId":   cmd.PrinterID,
		"printerName": cmd.PrinterName,
		"hostname":    cmd.Hostname,
		"nodeId":      cmd.NodeID,
		"action":      cmd.Action,
		"payload":     cmd.Payload,
		"status":      cmd.Status,
		"requestedBy": cmd.RequestedBy,
		"result":      cmd.Result,
		"edgeAcked":   cmd.EdgeAcked,
		"createdAt":   cmd.CreatedAt.UTC().Format(time.RFC3339),
		"updatedAt":   cmd.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

func mapJob(job domain.Job) map[string]any {
	nodeID := any(nil)
	if job.NodeID != nil {
		nodeID = *job.NodeID
	}
	return map[string]any{
		"id":           job.ID,
		"state":        job.State,
		"printerId":    job.PrinterID,
		"locationId":   job.LocationID,
		"nodeId":       nodeID,
		"objectKey":    job.ObjectKey,
		"errorMessage": job.ErrorMessage,
		"submitterSub": job.SubmitterSub,
		"title":        job.Title,
		"paperSize":    job.Options.PaperSize,
		"copies":       job.Options.Copies,
		"duplex":       job.Options.Duplex,
		"createdAt":    job.CreatedAt,
		"updatedAt":    job.UpdatedAt,
		"aiPhase":      jobAiPhase(job),
		"authMethod":   domain.AuthMethodFor(job.SubmitterSub),
	}
}

func mapLocation(loc domain.LocationView) map[string]any {
	printers := make([]any, 0, len(loc.Printers))
	for _, p := range loc.Printers {
		printers = append(printers, mapPrinter(p))
	}
	unit := any(nil)
	if loc.UnitNumber != nil {
		unit = *loc.UnitNumber
	}
	format := any(nil)
	if loc.StoreFormat != nil {
		format = *loc.StoreFormat
	}
	payload := map[string]any{
		"id":                loc.ID,
		"name":              loc.Name,
		"locationType":      loc.Type,
		"banner":            loc.Banner,
		"country":           loc.Country,
		"region":            loc.Region,
		"city":              loc.City,
		"timezone":          loc.Timezone,
		"unitNumber":        unit,
		"storeFormat":       format,
		"enrollment":        loc.Enrollment,
		"health":            loc.Health,
		"nodeCount":         loc.NodeCount,
		"enrolledNodeCount": loc.EnrolledNodeCount,
		"activeJobs":        loc.ActiveJobs,
		"printerTotal":      loc.PrinterTotal,
		"printerOnline":     loc.PrinterOnline,
		"openBreakers":      loc.OpenBreakers,
		"laserCount":        loc.LaserCount,
		"mobileCount":       loc.MobileCount,
		"industrialCount":   loc.IndustrialCount,
		"printers":          printers,
	}
	return payload
}

func eventPhase(ev domain.AiEvent) string {
	if domain.IsDocumentFault(ev.Fault) {
		return "cleared"
	}
	return ev.Phase
}

func jobAiPhase(job domain.Job) string {
	if domain.IsDocumentFault(job.ErrorMessage) || domain.IsDocumentFault(job.Title) {
		return "cleared"
	}
	return job.AiPhase
}

func mapAiEvent(ev domain.AiEvent) map[string]any {
	return map[string]any{
		"id":                       ev.ID,
		"locationId":               ev.LocationID,
		"nodeId":                   ev.NodeID,
		"printerId":                ev.PrinterID,
		"jobId":                    ev.JobID,
		"fault":                    ev.Fault,
		"diagnosis":                ev.Diagnosis,
		"actions":                  ev.Actions,
		"steps":                    ev.Steps,
		"recovered":                ev.Recovered,
		"unrecoverableConfidence":  ev.UnrecoverableConfidence,
		"breakerIsolated":          ev.BreakerIsolated,
		"createdAt":                ev.CreatedAt,
		"submitterSub":             ev.SubmitterSub,
		"alternativePrinterId":     ev.AlternativePrinterID,
		"alternativePrinterName":   ev.AlternativePrinterName,
		"phase":                    eventPhase(ev),
		"durationSec":              ev.DurationSec,
	}
}

func mapAiStats(s domain.AiSiteStats) map[string]any {
	return map[string]any{
		"noticed":     s.Noticed,
		"remediating": s.Remediating,
		"recovered":   s.Recovered,
		"failed":      s.Failed,
		"isolated":    s.Isolated,
		"printer":     s.Printer,
		"document":    s.Document,
		"predicted":   s.Predicted,
		"successRate": s.SuccessRate,
	}
}

func mapSimDashboard(d domain.SimDashboard) map[string]any {
	series := make([]any, 0, len(d.Series))
	for _, p := range d.Series {
		series = append(series, map[string]any{
			"at":         p.At.UTC().Format(time.RFC3339),
			"jobsSent":   p.JobsSent,
			"completed":  p.Completed,
			"failed":     p.Failed,
			"recovered":  p.Recovered,
			"predicted":  p.Predicted,
			"isolated":   p.Isolated,
			"capability": p.Capability,
			"jobsMinute": p.JobsMinute,
		})
	}
	mix := make([]any, 0, len(d.Mix))
	for _, m := range d.Mix {
		mix = append(mix, map[string]any{
			"id":     m.ID,
			"label":  m.Label,
			"kind":   m.Kind,
			"jobs":   m.Jobs,
			"failed": m.Failed,
		})
	}
	return map[string]any{
		"since":        d.Since.UTC().Format(time.RFC3339),
		"until":        d.Until.UTC().Format(time.RFC3339),
		"window":       d.Window,
		"bucket":       d.Bucket,
		"keeping":      d.Keeping,
		"snapshots":    d.Snapshots,
		"lifetime":     mapSimTotals(d.Lifetime),
		"windowTotals": mapSimTotals(d.WindowTotals),
		"series":       series,
		"mix":          mix,
		"growth": map[string]any{
			"capabilityDelta":   d.Growth.CapabilityDelta,
			"recoverRateDelta":  d.Growth.RecoverRateDelta,
			"completeRateDelta": d.Growth.CompleteRateDelta,
			"jobsPerMinFirst":   d.Growth.JobsPerMinFirst,
			"jobsPerMinLatest":  d.Growth.JobsPerMinLatest,
			"summary":           d.Growth.Summary,
		},
	}
}

func mapSimTotals(t domain.SimTotals) map[string]any {
	return map[string]any{
		"jobsSent":      t.JobsSent,
		"completed":     t.Completed,
		"failed":        t.Failed,
		"held":          t.Held,
		"active":        t.Active,
		"jobsMinute":    t.JobsMinute,
		"completeRate":  t.CompleteRate,
		"aiRecovered":   t.AiRecovered,
		"aiFailed":      t.AiFailed,
		"aiPredicted":   t.AiPredicted,
		"aiIsolated":    t.AiIsolated,
		"aiDocument":    t.AiDocument,
		"notices":       t.Notices,
		"tickets":       t.Tickets,
		"mttrSec":       t.MTTRSec,
		"capability":    t.Capability,
		"throughputMin": t.ThroughputMin,
	}
}

func mapAiHistory(h domain.AiHistory) map[string]any {
	envs := make([]any, 0, len(h.Environments))
	for _, env := range h.Environments {
		envs = append(envs, map[string]any{
			"id":          env.ID,
			"label":       env.Label,
			"kind":        env.Kind,
			"recovered":   env.Recovered,
			"failed":      env.Failed,
			"isolated":    env.Isolated,
			"document":    env.Document,
			"successRate": env.SuccessRate,
			"series":      mapAiSeries(env.Series),
		})
	}
	return map[string]any{
		"since":         h.Since.UTC().Format(time.RFC3339),
		"until":         h.Until.UTC().Format(time.RFC3339),
		"window":        h.Window,
		"bucket":        h.Bucket,
		"totals":        mapAiStats(h.Totals),
		"series":        mapAiSeries(h.Series),
		"environments":  envs,
		"effectiveness": mapEffectiveness(h.Effectiveness),
	}
}

func mapEffectiveness(e domain.AiEffectiveness) map[string]any {
	return map[string]any{
		"modeled":           e.Modeled,
		"disclaimer":        e.Disclaimer,
		"jobsUnblocked":     e.JobsUnblocked,
		"jobsRedirected":    e.JobsRedirected,
		"reprintsAvoided":   e.ReprintsAvoided,
		"associateMinSaved":        e.AssociateMinSaved,
		"monthlyAssociateMinSaved": e.MonthlyAssociateMinSaved,
		"mttrRecoveredSec":  e.MTTRRecoveredSec,
		"mttrFailedSec":     e.MTTRFailedSec,
		"mttrSamples":       e.MTTRSamples,
		"tickets":                  e.Tickets,
		"edgeNodes":                e.EdgeNodes,
		"edgeCostUsd":              e.EdgeCostUSD,
		"controlCostUsd":           e.ControlCostUSD,
		"modeledIncidents":         e.ModeledIncidents,
		"intensityScale":           e.IntensityScale,
		"aiCostUsd":                e.AICostUSD,
		"waitCostUsd":              e.WaitCostUSD,
		"isolateOnlyUsd":           e.IsolateOnlyUSD,
		"savedVsWaitUsd":           e.SavedVsWaitUSD,
		"savedVsIsolateUsd":        e.SavedVsIsolateUSD,
		"monthlyWaitUsd":           e.MonthlyWaitUSD,
		"monthlyIsolateUsd":        e.MonthlyIsolateUSD,
		"monthlyAiUsd":             e.MonthlyAIUSD,
		"monthlyEdgeUsd":           e.MonthlyEdgeUSD,
		"monthlyControlUsd":        e.MonthlyControlUSD,
		"monthlySavedVsWaitUsd":    e.MonthlySavedVsWaitUSD,
		"monthlySavedVsIsolateUsd": e.MonthlySavedVsIsolateUSD,
		"assumptions": map[string]any{
			"associateHourUsd":    e.Assumptions.AssociateHourUSD,
			"waitWithoutAiMin":    e.Assumptions.WaitWithoutAIMin,
			"localWaitMin":        e.Assumptions.LocalWaitMin,
			"isolateWalkMin":      e.Assumptions.IsolateWalkMin,
			"reprintUsd":          e.Assumptions.ReprintUSD,
			"truckRollUsd":        e.Assumptions.TruckRollUSD,
			"nodeMonthUsd":        e.Assumptions.NodeMonthUSD,
			"siteMonthUsd":        e.Assumptions.SiteMonthUSD,
			"incidentsPerSiteDay": e.Assumptions.IncidentsPerSiteDay,
			"huntShare":           e.Assumptions.HuntShare,
		},
		"wait":        mapScenario(e.Wait),
		"isolateOnly": mapScenario(e.IsolateOnly),
		"withAi":      mapScenario(e.WithAI),
	}
}

func mapScenario(s domain.CostScenario) map[string]any {
	return map[string]any{
		"id":           s.ID,
		"label":        s.Label,
		"associateMin": s.AssociateMin,
		"reprints":     s.Reprints,
		"costUsd":      s.CostUSD,
		"edgeUsd":      s.EdgeUSD,
		"controlUsd":   s.ControlUSD,
	}
}

func mapAiSeries(points []domain.AiHistoryPoint) []any {
	out := make([]any, 0, len(points))
	for _, p := range points {
		out = append(out, map[string]any{
			"at":        p.At.UTC().Format(time.RFC3339),
			"recovered": p.Recovered,
			"failed":    p.Failed,
			"isolated":  p.Isolated,
			"document":  p.Document,
		})
	}
	return out
}

func mapAiAnalysis(a domain.AiSiteAnalysis) map[string]any {
	recs := make([]any, 0, len(a.Recommendations))
	for _, rec := range a.Recommendations {
		recs = append(recs, map[string]any{
			"severity": rec.Severity,
			"title":    rec.Title,
			"detail":   rec.Detail,
		})
	}
	return map[string]any{
		"summary":         a.Summary,
		"recommendations": recs,
	}
}

func mapNotice(n domain.AssociateNotice) map[string]any {
	return map[string]any{
		"id":                     n.ID,
		"locationId":             n.LocationID,
		"jobId":                  n.JobID,
		"printerId":              n.PrinterID,
		"printerName":            n.PrinterName,
		"submitterSub":           n.SubmitterSub,
		"title":                  n.Title,
		"message":                n.Message,
		"alternativePrinterId":   n.AlternativePrinterID,
		"alternativePrinterName": n.AlternativePrinterName,
		"aiEventId":              n.AiEventID,
		"createdAt":              n.CreatedAt,
	}
}
