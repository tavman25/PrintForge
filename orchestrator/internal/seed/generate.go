package seed

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

const printerCopyBatch = 4000

type counts struct {
	Stores int
	DCs    int
}

type deviceSpec struct {
	vendor  string
	model   string
	class   string
	channel string
	caps    []string
	weblink bool
}

func Apply(ctx context.Context, pool *pgxpool.Pool) error {
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM locations`).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		if os.Getenv("SEED_FORCE") == "1" {
			log.Printf("seed: SEED_FORCE=1, truncating existing fleet")
			if _, err := pool.Exec(ctx, `TRUNCATE TABLE jobs, printers, nodes, locations CASCADE`); err != nil {
				return err
			}
		} else {
			var maxPrinters int
			if err := pool.QueryRow(ctx, `
				SELECT COALESCE(max(c), 0) FROM (
					SELECT count(*) AS c FROM printers GROUP BY location_id
				) t`).Scan(&maxPrinters); err != nil {
				return err
			}
			if maxPrinters < 91 {
				log.Printf("seed: %d locations already present, but inventory looks stale (max %d printers/site). Recreate the volume or set SEED_FORCE=1", n, maxPrinters)
			} else {
				log.Printf("seed: %d locations already present", n)
			}
			return nil
		}
	}

	cfg := counts{
		Stores: envInt("SEED_STORES", 6000),
		DCs:    envInt("SEED_DCS", 600),
	}
	log.Printf("seed: generating %d stores, %d DCs, and 8 HO hubs", cfg.Stores, cfg.DCs)
	log.Printf("seed: mix convenience=2L/15M neighborhood=5L/40M supercenter=11L/80M dc=20L/400M/80I ho=16L/24M")

	return generate(ctx, pool, cfg)
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func generate(ctx context.Context, pool *pgxpool.Pool, cfg counts) error {
	locations, nodes := siteRows(cfg)
	if err := copyLocations(ctx, pool, locations); err != nil {
		return err
	}
	if err := copyNodes(ctx, pool, nodes); err != nil {
		return err
	}

	printers := &printerBatch{pool: pool}
	for _, hub := range homeOffices() {
		if err := printers.addAll(ctx, hub.printers()); err != nil {
			return err
		}
	}
	formats := []string{"convenience", "neighborhood", "supercenter"}
	for i := 1; i <= cfg.Stores; i++ {
		id := fmt.Sprintf("s%05d", i)
		if err := printers.addAll(ctx, storePrinters(id, formats[(i-1)%3])); err != nil {
			return err
		}
	}
	for i := 1; i <= cfg.DCs; i++ {
		if err := printers.addAll(ctx, dcPrinters(fmt.Sprintf("d%05d", i))); err != nil {
			return err
		}
	}
	if err := printers.flush(ctx); err != nil {
		return err
	}
	log.Printf("seed: inserted %d locations, %d nodes, %d printers", len(locations), len(nodes), printers.total)
	return nil
}

func siteRows(cfg counts) (locations, nodes [][]any) {
	for _, hub := range homeOffices() {
		locations = append(locations, hub.locationRow())
		nodes = append(nodes, hub.nodeRow())
	}
	storeCities := [][4]string{
		{"US", "US-East", "Atlanta, GA", "America/New_York"},
		{"US", "US-Central", "Dallas, TX", "America/Chicago"},
		{"US", "US-West", "Phoenix, AZ", "America/Phoenix"},
		{"US", "US-East", "Orlando, FL", "America/New_York"},
		{"US", "US-Central", "Kansas City, MO", "America/Chicago"},
		{"US", "US-West", "Portland, OR", "America/Los_Angeles"},
	}
	formats := []string{"convenience", "neighborhood", "supercenter"}
	for i := 1; i <= cfg.Stores; i++ {
		id := fmt.Sprintf("s%05d", i)
		format := formats[(i-1)%3]
		geo := storeCities[(i-1)%len(storeCities)]
		name := fmt.Sprintf("%s %s", titleFormat(format), id)
		locations = append(locations, []any{id, name, "store", "PrintForge Retail", geo[0], geo[1], geo[2], geo[3], id[1:], format})
		nodes = append(nodes, []any{"node-" + id, id, "unenrolled", ""})
	}
	dcCities := [][4]string{
		{"US", "US-Central", "Fort Worth, TX", "America/Chicago"},
		{"US", "US-East", "Chambersburg, PA", "America/New_York"},
		{"US", "US-West", "Mira Loma, CA", "America/Los_Angeles"},
		{"US", "US-Central", "Searcy, AR", "America/Chicago"},
	}
	for i := 1; i <= cfg.DCs; i++ {
		id := fmt.Sprintf("d%05d", i)
		geo := dcCities[(i-1)%len(dcCities)]
		locations = append(locations, []any{id, "Regional DC " + id, "dc", "PrintForge Retail", geo[0], geo[1], geo[2], geo[3], id[1:], nil})
		nodes = append(nodes, []any{"node-" + id, id, "unenrolled", ""})
	}
	return locations, nodes
}

type hub struct {
	id, name, country, region, city, tz string
}

func homeOffices() []hub {
	return []hub{
		{"H00001", "Home Office Bentonville", "US", "US-Central", "Bentonville, AR", "America/Chicago"},
		{"H00002", "Home Office London", "GB", "EU-West", "London, UK", "Europe/London"},
		{"H00003", "Home Office Mexico City", "MX", "LATAM", "Mexico City, MX", "America/Mexico_City"},
		{"H00004", "Home Office Berlin", "DE", "EU-Central", "Berlin, DE", "Europe/Berlin"},
		{"H00005", "Home Office Shanghai", "CN", "APAC", "Shanghai, CN", "Asia/Shanghai"},
		{"H00006", "Home Office Bengaluru", "IN", "APAC", "Bengaluru, IN", "Asia/Kolkata"},
		{"H00007", "Home Office São Paulo", "BR", "LATAM", "São Paulo, BR", "America/Sao_Paulo"},
		{"H00008", "Home Office Sydney", "AU", "APAC", "Sydney, AU", "Australia/Sydney"},
	}
}

func (h hub) locationRow() []any {
	return []any{h.id, h.name, "home_office", "PrintForge Retail", h.country, h.region, h.city, h.tz, h.id[1:], nil}
}

func (h hub) nodeRow() []any {
	return []any{"node-" + h.id, h.id, "unenrolled", ""}
}

func (h hub) printers() [][]any {
	// Campus office: laser-heavy, some handhelds. Not specified by the store/DC brief.
	return mixPrinters(h.id, 16, 24, 0)
}

func storePrinters(locationID, format string) [][]any {
	switch format {
	case "convenience":
		return mixPrinters(locationID, 2, 15, 0)
	case "neighborhood":
		return mixPrinters(locationID, 5, 40, 0)
	default:
		return mixPrinters(locationID, 11, 80, 0)
	}
}

func dcPrinters(locationID string) [][]any {
	return mixPrinters(locationID, 20, 400, 80)
}

func mixPrinters(locationID string, lasers, mobiles, industrial int) [][]any {
	out := make([][]any, 0, lasers+mobiles+industrial)
	for i := 1; i <= lasers; i++ {
		out = append(out, deviceRow(locationID, "lsr", i, 2, laserCatalog[(i-1)%len(laserCatalog)], fmt.Sprintf("Laser %02d", i)))
	}
	for i := 1; i <= mobiles; i++ {
		out = append(out, deviceRow(locationID, "mob", i, 3, mobileCatalog[(i-1)%len(mobileCatalog)], fmt.Sprintf("Mobile %03d", i)))
	}
	roles := []string{"Shipping", "Pallet", "RFID", "Carton", "Lane", "Pack", "Sort", "Crossdock"}
	for i := 1; i <= industrial; i++ {
		name := fmt.Sprintf("%s %02d", roles[(i-1)%len(roles)], i)
		out = append(out, deviceRow(locationID, "ind", i, 2, industrialCatalog[(i-1)%len(industrialCatalog)], name))
	}
	return out
}

func deviceRow(locationID, kind string, n, width int, spec deviceSpec, name string) []any {
	id := fmt.Sprintf("%s-%s-%0*d", locationID, kind, width, n)
	var url any
	if spec.weblink {
		url = fmt.Sprintf("https://weblink.synthetic.printforge.local/%s", id)
	}
	return []any{
		id, locationID, "node-" + locationID, name, spec.model, spec.vendor, spec.class, spec.channel, url,
		spec.vendor + "-" + kind, "offline", "closed", pgtype.FlatArray[string](spec.caps), 0,
	}
}

var laserCatalog = []deviceSpec{
	{"HP", "HP LaserJet E82650", "laser_mfp", "ipps", []string{"Duplex", "A4", "Tabloid", "IPPS", "Secure Release"}, false},
	{"Lexmark", "Lexmark XC9445", "laser_mfp", "ipps", []string{"Color", "Duplex", "A3", "A4", "Staple", "IPPS"}, false},
	{"Ricoh", "Ricoh IM C6000", "laser_mfp", "ipps", []string{"Color", "Duplex", "A3", "A4", "Punch", "IPPS"}, false},
	{"Sharp", "Sharp BP-70C31", "laser_mfp", "ipps", []string{"Color", "Duplex", "A3", "A4", "Staple", "IPPS"}, false},
	{"Epson", "Epson WorkForce Enterprise AM-C4000", "laser_mfp", "ipps", []string{"Color", "Duplex", "A4", "IPPS"}, false},
	{"Xerox", "Xerox VersaLink C7030", "laser_mfp", "ipps", []string{"Color", "Duplex", "A3", "A4", "IPPS", "Secure Release"}, false},
	{"Canon", "Canon imageRUNNER ADVANCE DX C5870", "laser_mfp", "ipps", []string{"Color", "Duplex", "A3", "A4", "Staple", "IPPS"}, false},
	{"Brother", "Brother MFC-L8900CDW", "laser_mfp", "ipps", []string{"Color", "Duplex", "A4", "IPPS"}, false},
	{"Kyocera", "Kyocera TASKalfa 3554ci", "laser_mfp", "ipps", []string{"Color", "Duplex", "A3", "A4", "IPPS"}, false},
	{"Konica Minolta", "Konica Minolta bizhub C360i", "laser_mfp", "ipps", []string{"Color", "Duplex", "A3", "A4", "Staple", "IPPS"}, false},
	{"HP", "HP LaserJet Pro 4301fdw", "laser_mfp", "ipps", []string{"Duplex", "A4", "IPPS"}, false},
}

var mobileCatalog = []deviceSpec{
	{"Zebra", "Zebra ZQ630", "mobile", "weblink", []string{"Label", "Mobile", "Weblink"}, true},
	{"Sato", "SATO PW208NX", "mobile", "ipps", []string{"Label", "Mobile"}, false},
	{"Honeywell", "Honeywell RP4", "mobile", "ipps", []string{"Label", "Mobile"}, false},
	{"Zebra", "Zebra ZD421", "mobile", "weblink", []string{"Label", "Weblink"}, true},
	{"Toshiba", "Toshiba B-EP4DL", "mobile", "ipps", []string{"Label", "Mobile"}, false},
	{"Citizen", "Citizen CMP-30II", "mobile", "ipps", []string{"Label", "Mobile"}, false},
}

var industrialCatalog = []deviceSpec{
	{"Zebra", "Zebra ZT411", "industrial", "weblink", []string{"Label", "Industrial", "Weblink"}, true},
	{"Printronix", "Printronix T8000", "industrial", "ipps", []string{"Label", "Industrial"}, false},
	{"Avery Dennison", "Avery Dennison ALX 925", "industrial", "ipps", []string{"Label", "Industrial", "RFID"}, false},
	{"Sato", "SATO CL4NX Plus", "industrial", "ipps", []string{"Label", "Industrial"}, false},
	{"Honeywell", "Honeywell PX940", "industrial", "ipps", []string{"Label", "Industrial"}, false},
}

func titleFormat(format string) string {
	switch format {
	case "convenience":
		return "Convenience"
	case "neighborhood":
		return "Neighborhood Market"
	default:
		return "Supercenter"
	}
}

type printerBatch struct {
	pool  *pgxpool.Pool
	rows  [][]any
	total int
}

func (b *printerBatch) addAll(ctx context.Context, rows [][]any) error {
	b.rows = append(b.rows, rows...)
	b.total += len(rows)
	if len(b.rows) >= printerCopyBatch {
		return b.flush(ctx)
	}
	return nil
}

func (b *printerBatch) flush(ctx context.Context) error {
	if len(b.rows) == 0 {
		return nil
	}
	if err := copyPrinters(ctx, b.pool, b.rows); err != nil {
		return err
	}
	b.rows = b.rows[:0]
	return nil
}

func copyLocations(ctx context.Context, pool *pgxpool.Pool, rows [][]any) error {
	_, err := pool.CopyFrom(ctx, pgx.Identifier{"locations"},
		[]string{"id", "name", "location_type", "banner", "country", "region", "city", "timezone", "unit_number", "store_format"},
		pgx.CopyFromRows(rows))
	return err
}

func copyNodes(ctx context.Context, pool *pgxpool.Pool, rows [][]any) error {
	_, err := pool.CopyFrom(ctx, pgx.Identifier{"nodes"},
		[]string{"id", "location_id", "status", "agent_version"},
		pgx.CopyFromRows(rows))
	return err
}

func copyPrinters(ctx context.Context, pool *pgxpool.Pool, rows [][]any) error {
	_, err := pool.CopyFrom(ctx, pgx.Identifier{"printers"},
		[]string{"id", "location_id", "node_id", "name", "model", "vendor", "device_class", "channel", "weblink_url", "queue_name", "status", "circuit_breaker", "capabilities", "queue_depth"},
		pgx.CopyFromRows(rows))
	return err
}
