package domain

import (
	"fmt"
	"strings"
	"time"
)

type LocationType string

const (
	LocationStore      LocationType = "store"
	LocationClub       LocationType = "club"
	LocationDC         LocationType = "dc"
	LocationHomeOffice LocationType = "home_office"
	LocationBranch     LocationType = "branch"
)

type EnrollmentStatus string

const (
	EnrollmentUnenrolled EnrollmentStatus = "unenrolled"
	EnrollmentEnrolled   EnrollmentStatus = "enrolled"
)

type CircuitBreakerState string

const (
	BreakerClosed   CircuitBreakerState = "closed"
	BreakerHalfOpen CircuitBreakerState = "half-open"
	BreakerOpen     CircuitBreakerState = "open"
)

type PrinterStatus string

const (
	PrinterIdle     PrinterStatus = "idle"
	PrinterPrinting PrinterStatus = "printing"
	PrinterPaperOut PrinterStatus = "paper-out"
	PrinterError    PrinterStatus = "error"
	PrinterOffline  PrinterStatus = "offline"
)

type JobState string

const (
	JobHeld       JobState = "held"
	JobQueued     JobState = "queued"
	JobDispatched JobState = "dispatched"
	JobPrinting   JobState = "printing"
	JobCompleted  JobState = "completed"
	JobFailed     JobState = "failed"
	JobCanceled   JobState = "canceled"
)

type LocationHealth string

const (
	HealthHealthy  LocationHealth = "healthy"
	HealthDegraded LocationHealth = "degraded"
	HealthCritical LocationHealth = "critical"
	HealthOffline  LocationHealth = "offline"
)

type Location struct {
	ID          string
	Name        string
	Type        LocationType
	Banner      string
	Country     string
	Region      string
	City        string
	Timezone    string
	UnitNumber  *string
	StoreFormat *string
}

type Node struct {
	ID           string
	LocationID   string
	Status       EnrollmentStatus
	AgentVersion string
	LastSeen     *time.Time
}

type Printer struct {
	ID             string
	LocationID     string
	NodeID         *string
	Name           string
	Model          string
	Vendor         string
	DeviceClass    string
	Channel        string
	WeblinkURL     *string
	QueueName      string
	Status         PrinterStatus
	CircuitBreaker CircuitBreakerState
	Capabilities   []string
	QueueDepth     int
	Hostname       string
	DriverVersion  string
	DeviceConfig   map[string]any
}

type JobOptions struct {
	Duplex    bool
	Color     bool
	Copies    int
	PaperSize string
	Staple    bool
	Title     string
}

type Job struct {
	ID           string
	LocationID   string
	PrinterID    string
	NodeID       *string
	State        JobState
	ObjectKey    string
	ContentType  string
	SubmitterSub string
	Title        string
	Options      JobOptions
	ErrorMessage string
	AiPhase      string
	Attempts     int
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type OverflowQueue struct {
	PrinterID  string
	LocationID string
	Waiting    int
}

type JobFilter struct {
	LocationID string
	PrinterID  string
	State      string
	Page        int
	PageSize    int
	ItemsOnly   bool
	Work        string
	DeviceClass string
	Auth        string
	Env         string
}

type JobPage struct {
	Items     []Job
	Total     int
	Page      int
	PageSize  int
	Held      int
	Waiting   int
	Printing  int
	Failed    int
	Completed int
	Canceled  int
	Stuck     int
}

type LocationView struct {
	Location
	Enrollment        EnrollmentStatus
	Health            LocationHealth
	NodeCount         int
	EnrolledNodeCount int
	ActiveJobs        int
	PrinterTotal      int
	PrinterOnline     int
	OpenBreakers      int
	LaserCount        int
	MobileCount       int
	IndustrialCount   int
	Printers          []Printer
}

type LocationFilter struct {
	Type     LocationType
	Format   string
	Query    string
	Health   LocationHealth
	Breaker  CircuitBreakerState
	Queue    string
	Page     int
	PageSize int
}

type LocationPage struct {
	Items    []LocationView
	Total    int
	Page     int
	PageSize int
}

type PrinterFilter struct {
	LocationID  string
	DeviceClass string
	Query       string
	Status      PrinterStatus
	Breaker     CircuitBreakerState
	Page        int
	PageSize    int
}

type PrinterPage struct {
	Items           []Printer
	Total           int
	Page            int
	PageSize        int
	Online          int
	OpenBreakers    int
	LaserCount      int
	MobileCount     int
	IndustrialCount int
}

type FleetSummary struct {
	TotalNodes          int
	EnrolledNodes       int
	ActiveJobs          int
	OpenCircuitBreakers int
	LocationCount       int
	PrinterTotal        int
	PrinterOnline       int
	LaserCount          int
	MobileCount         int
	IndustrialCount     int
}

type Fleet struct {
	Summary   FleetSummary
	Locations []LocationView
}

type Principal struct {
	Subject string
	Email   string
}

type AiEvent struct {
	ID                       string
	LocationID               string
	NodeID                   string
	PrinterID                string
	JobID                    string
	Fault                    string
	Diagnosis                string
	Actions                  []string
	Steps                    []string
	Recovered                bool
	UnrecoverableConfidence  float64
	BreakerIsolated          bool
	Phase                    string
	CreatedAt                time.Time
	SubmitterSub             string
	AlternativePrinterID     string
	AlternativePrinterName   string
	DurationSec              float64
}

type AiEventFilter struct {
	Kind     string
	Since    time.Time
	Page     int
	PageSize int
}

type AiEventList struct {
	Kind    string
	Total   int
	Events  []AiEvent
	Notices []AssociateNotice
	Tickets []RepairTicket
}

type AssociateNotice struct {
	ID                     string
	LocationID             string
	JobID                  string
	PrinterID              string
	PrinterName            string
	SubmitterSub           string
	Title                  string
	Message                string
	AlternativePrinterID   string
	AlternativePrinterName string
	AiEventID              string
	CreatedAt              time.Time
}

type AiEventPage struct {
	Events    []AiEvent
	Notices   []AssociateNotice
	Stats     AiSiteStats
	Analysis  AiSiteAnalysis
}

type AiSiteStats struct {
	Noticed     int
	Remediating int
	Recovered   int
	Failed      int
	Isolated    int
	Printer     int
	Document    int
	Predicted   int
	SuccessRate float64
}

type AiRecommendation struct {
	Severity string
	Title    string
	Detail   string
}

type PlaybookHint struct {
	Family       string
	PreferAction string
	Weight       float64
}

type AiSiteAnalysis struct {
	Summary         string
	Recommendations []AiRecommendation
}

type RepairTicket struct {
	ID          string
	LocationID  string
	LocationName string
	PrinterID   string
	PrinterName string
	AiEventID   string
	Fault       string
	Diagnosis   string
	Confidence  float64
	Action      string
	Status      string
	Note        string
	DecidedBy   string
	DecidedAt   *time.Time
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type ProblemSite struct {
	Location        LocationView
	Stats           AiSiteStats
	Analysis        AiSiteAnalysis
	PendingRepairs  int
}

type DeviceCommand struct {
	ID          string
	LocationID  string
	PrinterID   string
	PrinterName string
	Hostname    string
	NodeID      string
	Action      string
	Payload     map[string]any
	Status      string
	RequestedBy string
	Result      string
	EdgeAcked   bool
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type ManagementDesk struct {
	Tickets  []RepairTicket
	Sites    []ProblemSite
	Commands []DeviceCommand
	Focus    []Printer
	Pending  int
	Approved int
	Rejected int
}

type AiFaultSample struct {
	PrinterID string
	Fault     string
	Recovered bool
	Isolated  bool
	Phase     string
}

type AiHistoryPoint struct {
	At        time.Time
	Recovered int
	Failed    int
	Isolated  int
	Document  int
}

type AiEnvHistory struct {
	ID          string
	Label       string
	Kind        string
	Recovered   int
	Failed      int
	Isolated    int
	Document    int
	SuccessRate float64
	Series      []AiHistoryPoint
}

type AiHistory struct {
	Since         time.Time
	Until         time.Time
	Window        string
	Bucket        string
	Totals        AiSiteStats
	Series        []AiHistoryPoint
	Environments  []AiEnvHistory
	Effectiveness AiEffectiveness
}

type EffectivenessCounts struct {
	Recovered        int
	Failed           int
	Isolated         int
	Predicted        int
	Document         int
	Notices          int
	Tickets          int
	MTTRRecoveredSec float64
	MTTRFailedSec    float64
	MTTRSamples      int
	Nodes            int
}

type CostAssumptions struct {
	AssociateHourUSD     float64
	WaitWithoutAIMin     float64
	LocalWaitMin         float64
	IsolateWalkMin       float64
	ReprintUSD           float64
	TruckRollUSD         float64
	NodeMonthUSD         float64
	SiteMonthUSD         float64
	IncidentsPerSiteDay  float64
	HuntShare            float64
}

func DefaultCostAssumptions() CostAssumptions {
	return CostAssumptions{
		AssociateHourUSD:    27,
		WaitWithoutAIMin:    8,
		LocalWaitMin:        2,
		IsolateWalkMin:      3,
		ReprintUSD:          0.35,
		TruckRollUSD:        285,
		NodeMonthUSD:        12,
		SiteMonthUSD:        9,
		IncidentsPerSiteDay: 0.7,
		HuntShare:           0.25,
	}
}

type CostScenario struct {
	ID             string
	Label          string
	AssociateMin   float64
	Reprints       int
	CostUSD        float64
	EdgeUSD        float64
	ControlUSD     float64
}

type AiEffectiveness struct {
	Modeled           bool
	Disclaimer        string
	Assumptions       CostAssumptions
	JobsUnblocked     int
	JobsRedirected    int
	ReprintsAvoided   int
	AssociateMinSaved        float64
	MonthlyAssociateMinSaved float64
	MTTRRecoveredSec         float64
	MTTRFailedSec     float64
	MTTRSamples       int
	Tickets           int
	EdgeNodes              int
	EdgeCostUSD            float64
	ControlCostUSD         float64
	ModeledIncidents       float64
	IntensityScale         float64
	AICostUSD              float64
	WaitCostUSD            float64
	IsolateOnlyUSD         float64
	SavedVsWaitUSD         float64
	SavedVsIsolateUSD      float64
	MonthlyWaitUSD         float64
	MonthlyIsolateUSD      float64
	MonthlyAIUSD           float64
	MonthlyEdgeUSD         float64
	MonthlyControlUSD      float64
	MonthlySavedVsWaitUSD  float64
	MonthlySavedVsIsolateUSD float64
	Wait                   CostScenario
	IsolateOnly            CostScenario
	WithAI                 CostScenario
}

type SimTotals struct {
	JobsSent       int
	Completed      int
	Failed         int
	Held           int
	Active         int
	JobsMinute     int
	CompleteRate   float64
	AiRecovered    int
	AiFailed       int
	AiPredicted    int
	AiIsolated     int
	AiDocument     int
	Notices        int
	Tickets        int
	MTTRSec        float64
	Capability     float64
	ThroughputMin  float64
}

type SimPoint struct {
	At           time.Time
	JobsSent     int
	Completed    int
	Failed       int
	Recovered    int
	Predicted    int
	Isolated     int
	Capability   float64
	JobsMinute   int
}

type SimMix struct {
	ID     string
	Label  string
	Kind   string
	Jobs   int
	Failed int
}

type SimGrowth struct {
	CapabilityDelta   float64
	RecoverRateDelta  float64
	CompleteRateDelta float64
	JobsPerMinFirst   float64
	JobsPerMinLatest  float64
	Summary           string
}

type SimDashboard struct {
	Since        time.Time
	Until        time.Time
	Window       string
	Bucket       string
	Keeping      bool
	Snapshots    int
	Lifetime     SimTotals
	WindowTotals SimTotals
	Series       []SimPoint
	Mix          []SimMix
	Growth       SimGrowth
}

type SimNode struct {
	NodeID       string
	LocationID   string
	LocationType LocationType
	Printers     []Printer
}

func DeriveHealth(view LocationView) LocationHealth {
	if view.EnrolledNodeCount == 0 {
		return HealthOffline
	}
	open := view.OpenBreakers
	faulted := 0
	online := view.PrinterOnline
	if len(view.Printers) > 0 {
		open, faulted, online = 0, 0, 0
		for _, p := range view.Printers {
			if p.CircuitBreaker == BreakerOpen {
				open++
			}
			if p.Status == PrinterError || p.Status == PrinterPaperOut {
				faulted++
			}
			if p.Status != PrinterOffline && p.CircuitBreaker != BreakerOpen {
				online++
			}
		}
	}
	if open > 0 && online == 0 {
		return HealthCritical
	}
	if open > 0 || faulted > 0 {
		return HealthDegraded
	}
	return HealthHealthy
}

const RepairConfidence = 0.98

func IsDocumentFault(s string) bool {
	lower := strings.ToLower(s)
	return strings.Contains(lower, "malformed") || strings.Contains(lower, "pdf") || strings.Contains(lower, "rip")
}

func IsHardwareFault(s string) bool {
	lower := strings.ToLower(s)
	return strings.Contains(lower, "not responding") ||
		strings.Contains(lower, "offline") ||
		strings.Contains(lower, "hardware") ||
		strings.Contains(lower, "controller")
}

func RepairActionFor(isolated bool, confidence float64) string {
	if isolated || confidence >= 0.99 {
		return "replace"
	}
	return "repair"
}

func IsActiveJob(state JobState) bool {
	switch state {
	case JobHeld, JobQueued, JobDispatched, JobPrinting:
		return true
	default:
		return false
	}
}

func AuthMethodFor(subject string) string {
	switch {
	case strings.HasPrefix(subject, "admin.") || strings.HasPrefix(subject, "lead."):
		return "ad"
	case strings.HasPrefix(subject, "coord."):
		return "pin"
	default:
		return "badge"
	}
}

func ExpectedPIN(subject string) string {
	var n uint32
	for i := 0; i < len(subject); i++ {
		n = n*16777619 ^ uint32(subject[i])
	}
	return fmt.Sprintf("%04d", n%10000)
}
