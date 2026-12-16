package domain

import (
	"context"
	"io"
	"time"
)

type LocationRepository interface {
	List(ctx context.Context) ([]Location, error)
	Get(ctx context.Context, id string) (Location, error)
	ListPage(ctx context.Context, filter LocationFilter) (LocationPage, error)
	ListViews(ctx context.Context, ids []string) ([]LocationView, error)
	Summary(ctx context.Context) (FleetSummary, error)
}

type NodeRepository interface {
	Get(ctx context.Context, id string) (Node, error)
	ListByLocation(ctx context.Context, locationID string) ([]Node, error)
	ListAll(ctx context.Context) ([]Node, error)
	ListSimPage(ctx context.Context, after string, limit int, locType LocationType) ([]SimNode, error)
	UpsertEnrolled(ctx context.Context, node Node) error
	Touch(ctx context.Context, id, agentVersion string) error
}

type PrinterRepository interface {
	ListByLocation(ctx context.Context, locationID string) ([]Printer, error)
	ListPage(ctx context.Context, filter PrinterFilter) (PrinterPage, error)
	MixByLocation(ctx context.Context, locationID string) (PrinterPage, error)
	ListByNodeIDs(ctx context.Context, nodeIDs []string) ([]Printer, error)
	ListAll(ctx context.Context) ([]Printer, error)
	Get(ctx context.Context, id string) (Printer, error)
	SampleOnline(ctx context.Context, locationID string, locType LocationType, n int) ([]Printer, error)
	UpsertInventory(ctx context.Context, printers []Printer) error
	ApplyHeartbeat(ctx context.Context, printers []Printer) error
	MarkNodeOnline(ctx context.Context, nodeID string) error
	UpdateBreaker(ctx context.Context, printerID string, state CircuitBreakerState) error
	UpdateStatus(ctx context.Context, printerID string, status PrinterStatus, queueDepth int) error
	NearestAvailable(ctx context.Context, locationID, printerID, deviceClass string) (Printer, error)
	SpillTarget(ctx context.Context, locationID, printerID, deviceClass string, maxWaiting int) (Printer, int, error)
	Search(ctx context.Context, q string, limit int) ([]Printer, error)
	ApplyDevice(ctx context.Context, printerID, hostname, driverVersion string, config map[string]any, status PrinterStatus, hold time.Duration) error
}

type JobRepository interface {
	Create(ctx context.Context, job Job) error
	Get(ctx context.Context, id string) (Job, error)
	UpdateState(ctx context.Context, id string, state JobState, errMsg string) error
	Requeue(ctx context.Context, id string) (Job, error)
	CancelActive(ctx context.Context, printerID, note string) (int, error)
	ListActive(ctx context.Context) ([]Job, error)
	ListQueuedForNode(ctx context.Context, nodeID string) ([]Job, error)
	ListRecent(ctx context.Context, limit int) ([]Job, error)
	ListPage(ctx context.Context, filter JobFilter) (JobPage, error)
	AssignNode(ctx context.Context, jobID, nodeID string) error
	SetAiPhase(ctx context.Context, jobID, printerID, phase string) error
	ListHealable(ctx context.Context, limit int) ([]Job, error)
	ListHeldForUser(ctx context.Context, locationID, subject string) ([]Job, error)
	Rebind(ctx context.Context, jobID, printerID, nodeID string) error
	BumpAttempt(ctx context.Context, jobID string) (int, error)
	ExpireHeld(ctx context.Context, olderThan time.Duration) (int64, error)
	ListOverflowable(ctx context.Context, minWaiting, limit int) ([]OverflowQueue, error)
	Overflow(ctx context.Context, fromPrinterID, toPrinterID, toNodeID, note string, keep int) ([]Job, error)
}

type AiEventRepository interface {
	CreateEvent(ctx context.Context, event AiEvent) error
	CreateNotice(ctx context.Context, notice AssociateNotice) error
	HasRecentNotice(ctx context.Context, printerID string, within time.Duration) (bool, error)
	ListByLocation(ctx context.Context, locationID string, limit int) (AiEventPage, error)
	ListPage(ctx context.Context, filter AiEventFilter) (AiEventList, error)
	SiteSnapshot(ctx context.Context, locationID string, limit int) (AiSiteStats, []AiFaultSample, error)
	History(ctx context.Context, since time.Time, bucket time.Duration) (AiHistory, error)
	Effectiveness(ctx context.Context, since time.Time) (EffectivenessCounts, error)
	ProblemLocationIDs(ctx context.Context, since time.Time, limit int) ([]string, error)
	HardwareFailCount(ctx context.Context, printerID string) (int, error)
}

type StatsRepository interface {
	Capture(ctx context.Context) error
	Dashboard(ctx context.Context, since time.Time, bucket time.Duration) (SimDashboard, error)
}

type RepairRepository interface {
	Open(ctx context.Context, ticket RepairTicket) (RepairTicket, bool, error)
	Get(ctx context.Context, id string) (RepairTicket, error)
	Decide(ctx context.Context, id, status, decidedBy, note string) (RepairTicket, error)
	List(ctx context.Context, status string, limit int) ([]RepairTicket, error)
	Counts(ctx context.Context) (pending, approved, rejected int, err error)
	PendingByLocation(ctx context.Context) (map[string]int, error)
}

type CommandRepository interface {
	Create(ctx context.Context, cmd DeviceCommand) (DeviceCommand, error)
	List(ctx context.Context, limit int) ([]DeviceCommand, error)
	PendingForNode(ctx context.Context, nodeID string, limit int) ([]DeviceCommand, error)
	Ack(ctx context.Context, id, status, result string) (DeviceCommand, error)
}

type ObjectStore interface {
	Put(ctx context.Context, key, contentType string, body io.Reader, size int64) error
	PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error)
}

type JobDispatcher interface {
	Subscribe(nodeID string) <-chan Job
	Unsubscribe(nodeID string)
	Publish(job Job) bool
	IsConnected(nodeID string) bool
}

type TokenValidator interface {
	Validate(ctx context.Context, token string) (Principal, error)
}
