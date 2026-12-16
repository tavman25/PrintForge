package traffic

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"time"

	"printforge/orchestrator/internal/domain"
	"printforge/orchestrator/internal/usecase"
)

var validPDF = []byte("%PDF-1.4\n1 0 obj<<>>endobj\ntrailer<<>>\n%%EOF\n")

type Config struct {
	Mode          string
	JobsPerSec    int
	DurationSec   int
	MalformedRate float64
	FocusPrinters int
	LocationID    string
	LocationType  domain.LocationType
}

type Stats struct {
	Running    bool      `json:"running"`
	Mode       string    `json:"mode,omitempty"`
	Submitted  int       `json:"submitted"`
	Valid      int       `json:"valid"`
	Malformed  int       `json:"malformed"`
	Failed     int       `json:"failed"`
	StartedAt  time.Time `json:"startedAt,omitempty"`
	FocusCount int       `json:"focusCount"`
	PoolSize   int       `json:"poolSize"`
	Message    string    `json:"message,omitempty"`
}

type Engine struct {
	svc    *usecase.Service
	mu     sync.Mutex
	cancel context.CancelFunc
	gen    int
	stats  Stats
}

func New(svc *usecase.Service) *Engine {
	return &Engine{svc: svc}
}

func FloorConfig() Config {
	return Config{
		Mode:          "floor",
		JobsPerSec:    16,
		DurationSec:   0,
		MalformedRate: 0.03,
	}
}

func (e *Engine) Status() Stats {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stats
}

func (e *Engine) Stop() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.gen++
	if e.cancel != nil {
		e.cancel()
		e.cancel = nil
	}
	e.stats.Running = false
}

func (e *Engine) Start(parent context.Context, cfg Config) error {
	cfg = normalize(cfg)
	e.mu.Lock()
	if e.cancel != nil {
		e.cancel()
	}
	e.gen++
	gen := e.gen
	var ctx context.Context
	var cancel context.CancelFunc
	if cfg.DurationSec > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), time.Duration(cfg.DurationSec)*time.Second)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	_ = parent
	e.cancel = cancel
	e.stats = Stats{
		Running:   true,
		Mode:      cfg.Mode,
		StartedAt: time.Now(),
		Message:   messageFor(cfg),
	}
	e.mu.Unlock()
	go e.run(ctx, cfg, gen)
	return nil
}

func (e *Engine) run(ctx context.Context, cfg Config, gen int) {
	defer e.finish(cfg, gen)

	pool := e.sample(ctx, cfg, poolSize(cfg))
	focus, _ := e.svc.Printers.SampleOnline(ctx, cfg.LocationID, cfg.LocationType, max(cfg.FocusPrinters, 1))
	if cfg.FocusPrinters == 0 {
		focus = nil
	} else if len(focus) > cfg.FocusPrinters {
		focus = focus[:cfg.FocusPrinters]
	}
	if len(pool) == 0 {
		pool = focus
	}
	if len(pool) == 0 {
		e.setMessage("no online printers available for synthetic users")
		return
	}
	e.mu.Lock()
	e.stats.FocusCount = len(focus)
	e.stats.PoolSize = len(pool)
	e.mu.Unlock()

	tick := time.NewTicker(time.Second / time.Duration(cfg.JobsPerSec))
	defer tick.Stop()
	refresh := time.NewTicker(20 * time.Second)
	defer refresh.Stop()
	i := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-refresh.C:
			if next := e.sample(ctx, cfg, poolSize(cfg)); len(next) > 0 {
				pool = next
				e.mu.Lock()
				e.stats.PoolSize = len(pool)
				e.mu.Unlock()
			}
		case <-tick.C:
			printer, malformed := pickTarget(pool, focus, cfg, i)
			if printer.ID == "" {
				continue
			}
			doc := pickDocument(printer, i)
			user := doc.User
			payload := payloadFor(malformed, i)
			principal := domain.Principal{
				Subject: user,
				Email:   user + "@printforge.local",
			}
			title := doc.Title
			if malformed {
				title = doc.Title + " (malformed PDF)"
			}
			job, err := e.svc.SubmitJob(ctx, principal, printer.ID, "application/pdf", bytes.NewReader(payload), int64(len(payload)), domain.JobOptions{
				Duplex:    doc.Duplex,
				Copies:    doc.Copies,
				PaperSize: doc.Paper,
				Staple:    doc.Staple,
				Color:     doc.Color,
				Title:     title,
			})
			e.mu.Lock()
			e.stats.Submitted++
			if malformed {
				e.stats.Malformed++
			} else {
				e.stats.Valid++
			}
			if err != nil {
				e.stats.Failed++
				e.stats.Message = err.Error()
			}
			e.mu.Unlock()
			if err == nil {
				e.scheduleRelease(printer, user)
				_ = job
			}
			i++
		}
	}
}

func (e *Engine) sample(ctx context.Context, cfg Config, n int) []domain.Printer {
	printers, err := e.svc.Printers.SampleOnline(ctx, cfg.LocationID, cfg.LocationType, n)
	if err != nil {
		return nil
	}
	return printers
}

type document struct {
	Title  string
	Paper  string
	Duplex bool
	Staple bool
	Color  bool
	Copies int
	User   string
}

func pickDocument(printer domain.Printer, i int) document {
	class := printer.DeviceClass
	catalog := laserDocs
	switch class {
	case "mobile":
		catalog = mobileDocs
	case "industrial":
		catalog = industrialDocs
	}
	item := catalog[i%len(catalog)]
	if item.User == "" {
		item.User = "assoc.frontlane"
	}
	return item
}

var mobileDocs = []document{
	{Title: "Shipping label", Paper: "4x6", Copies: 1, User: "assoc.frontlane"},
	{Title: "Shelf label", Paper: "2x1", Copies: 2, User: "assoc.frontlane"},
	{Title: "Return label", Paper: "4x6", Copies: 1, User: "assoc.claims"},
	{Title: "Item barcode", Paper: "4x6", Copies: 1, User: "assoc.receiving"},
	{Title: "Cart label", Paper: "4x6", Copies: 1, User: "op.shipping"},
}

var laserDocs = []document{
	{Title: "Daily sales report", Paper: "Letter", Duplex: true, Copies: 1, User: "lead.office"},
	{Title: "Weekly planner", Paper: "Tabloid", Staple: true, Copies: 1, User: "coord.hr"},
	{Title: "Associate schedule", Paper: "Letter", Staple: true, Copies: 1, User: "coord.hr"},
	{Title: "Receiving report", Paper: "Letter", Duplex: true, Copies: 1, User: "assoc.receiving"},
	{Title: "Pick list", Paper: "Letter", Copies: 1, User: "op.shipping"},
	{Title: "Packing slip", Paper: "Letter", Copies: 1, User: "op.shipping"},
	{Title: "Cycle count sheet", Paper: "Letter", Copies: 1, User: "op.rfid"},
	{Title: "HO briefing", Paper: "Letter", Duplex: true, Staple: true, User: "admin.ho"},
	{Title: "Facilities work order", Paper: "Letter", Copies: 1, User: "facilities.campus"},
	{Title: "Claims packet", Paper: "Letter", Duplex: true, Staple: true, User: "assoc.claims"},
}

var industrialDocs = []document{
	{Title: "Pallet license plate", Paper: "4x6", Copies: 1, User: "op.pallet"},
	{Title: "Bill of lading", Paper: "Letter", Duplex: true, Copies: 1, User: "op.shipping"},
	{Title: "ASN packing list", Paper: "Letter", Copies: 1, User: "assoc.receiving"},
	{Title: "RFID exception sheet", Paper: "Letter", Copies: 1, User: "op.rfid"},
}

func pickTarget(pool, focus []domain.Printer, cfg Config, i int) (domain.Printer, bool) {
	if cfg.Mode == "chaos" && len(focus) > 0 && i < len(focus)*3 {
		return focus[i%len(focus)], true
	}
	malformed := cfg.MalformedRate > 0 && (i%100) < int(cfg.MalformedRate*100)
	if malformed && len(focus) > 0 {
		return focus[i%len(focus)], true
	}
	if len(pool) == 0 {
		return domain.Printer{}, false
	}
	if cfg.Mode == "floor" {
		return pool[i%len(pool)], malformed
	}
	class := []string{"mobile", "laser_mfp", "industrial", "laser_mfp"}[i%4]
	matches := ofClass(pool, class)
	if len(matches) > 0 {
		return matches[i%len(matches)], malformed
	}
	return pool[i%len(pool)], malformed
}

func ofClass(pool []domain.Printer, class string) []domain.Printer {
	var out []domain.Printer
	for _, printer := range pool {
		if printer.DeviceClass == class {
			out = append(out, printer)
		}
	}
	return out
}

func payloadFor(malformed bool, i int) []byte {
	if !malformed {
		// Vary size slightly so operators can tell jobs apart in object storage.
		return append(append([]byte{}, validPDF...), []byte(fmt.Sprintf("\n%% job-%d\n", i))...)
	}
	switch i % 4 {
	case 0:
		return []byte("%PDF-1.4\ntruncated-no-eof")
	case 1:
		return []byte("<html>not a pdf</html>")
	case 2:
		return []byte{0x00, 0xff, 0xde, 0xad}
	default:
		return nil
	}
}

func normalize(cfg Config) Config {
	if cfg.Mode == "" {
		if cfg.DurationSec == 0 && cfg.FocusPrinters == 0 {
			cfg.Mode = "floor"
		} else {
			cfg.Mode = "burst"
		}
	}
	if cfg.JobsPerSec < 1 {
		cfg.JobsPerSec = 8
	}
	if cfg.JobsPerSec > 40 {
		cfg.JobsPerSec = 40
	}
	if cfg.DurationSec < 0 {
		cfg.DurationSec = 0
	}
	if cfg.DurationSec > 300 {
		cfg.DurationSec = 300
	}
	if cfg.FocusPrinters < 0 {
		cfg.FocusPrinters = 0
	}
	if cfg.FocusPrinters > 80 {
		cfg.FocusPrinters = 80
	}
	if cfg.MalformedRate < 0 {
		cfg.MalformedRate = 0
	}
	if cfg.MalformedRate > 1 {
		cfg.MalformedRate = 1
	}
	return cfg
}

func poolSize(cfg Config) int {
	if cfg.LocationID != "" {
		return 80
	}
	if cfg.Mode == "floor" {
		return 240
	}
	return 80
}

func messageFor(cfg Config) string {
	switch cfg.Mode {
	case "floor":
		return "Associates printing labels, reports, and planners across the estate"
	case "chaos":
		return "Chaos burst: malformed PDFs plus shop-floor faults"
	default:
		return "Synthetic users submitting jobs"
	}
}

func (e *Engine) finish(cfg Config, gen int) {
	e.mu.Lock()
	replaced := e.gen != gen
	if !replaced {
		e.cancel = nil
		e.stats.Running = false
	}
	e.mu.Unlock()
	if !replaced && cfg.Mode == "chaos" {
		_ = e.Start(context.Background(), FloorConfig())
	}
}

func (e *Engine) scheduleRelease(printer domain.Printer, user string) {
	delay := time.Duration(3+len(user)%10) * time.Second
	method := domain.AuthMethodFor(user)
	pin := domain.ExpectedPIN(user)
	go func() {
		time.Sleep(delay)
		_, _ = e.svc.ReleaseAtPrinter(context.Background(), printer.LocationID, printer.ID, user, method, pin)
	}()
}

func (e *Engine) setMessage(msg string) {
	e.mu.Lock()
	e.stats.Message = msg
	e.mu.Unlock()
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
