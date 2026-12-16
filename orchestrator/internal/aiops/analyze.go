package aiops

import (
	"fmt"
	"strings"

	"printforge/orchestrator/internal/domain"
)

func Analyze(samples []domain.AiFaultSample) domain.AiSiteAnalysis {
	if len(samples) == 0 {
		return domain.AiSiteAnalysis{
			Summary: "No edge AI sessions at this site yet. Analysis starts after the local node reports a fault.",
		}
	}

	var printer, document, recovered, isolated, failed int
	family := map[string]int{}
	familyFail := map[string]int{}
	printerHits := map[string]int{}
	printerFail := map[string]int{}
	for _, s := range samples {
		if isDocument(s.Fault) {
			document++
			continue
		}
		printer++
		fam := familyOf(s.Fault)
		family[fam]++
		printerHits[s.PrinterID]++
		if s.Recovered {
			recovered++
			continue
		}
		failed++
		familyFail[fam]++
		printerFail[s.PrinterID]++
		if s.Isolated {
			isolated++
		}
	}

	rate := 0.0
	if printer > 0 {
		rate = float64(recovered) / float64(printer) * 100
	}
	summary := fmt.Sprintf(
		"Local node handled %d printer faults and %d document rejects. Recovered %.0f%% of device faults; isolated %d printers.",
		printer, document, rate, isolated,
	)
	recs := make([]domain.AiRecommendation, 0, 6)
	if document > printer/3 && document >= 3 {
		recs = append(recs, domain.AiRecommendation{
			Severity: "amber",
			Title:    "Train associates on PDF export",
			Detail:   fmt.Sprintf("%d malformed documents hit this site. That is not a printer fault — tighten the label/report export path so RIP rejects drop.", document),
		})
	}
	addFamilyRec(&recs, family, familyFail, "media", "amber",
		"Stage spare media at this site",
		"Empty trays, label stock, and fanfold dominate recoveries. Keep a staged roll/ream at the aisle so the node is not reloading from a dry cabinet.")
	addFamilyRec(&recs, family, familyFail, "consumable", "amber",
		"Kit toner and ribbon at the cage",
		"Ribbon and toner faults keep repeating. A local spare kit raises first-pass recovery and keeps the circuit closed.")
	addFamilyRec(&recs, family, familyFail, "jam", "rose",
		"Inspect worn rollers and cutters",
		"Mechanical jams are failing more than once on the same class. Check cutter homes, fuser path, and applicator belts before they isolate.")
	addFamilyRec(&recs, family, familyFail, "thermal", "rose",
		"Reduce duty cycle on hot heads",
		"Printhead overheat is recurring. Spread label bursts across more mobiles or add dwell so cool-down succeeds the first time.")
	addFamilyRec(&recs, family, familyFail, "connectivity", "rose",
		"Check the wireless hop",
		"Radio drops are stacking. Survey AP coverage at this floor before the node starts isolating handhelds.")
	addFamilyRec(&recs, family, familyFail, "hardware", "rose",
		"Replace the chronic controller",
		"Devices that will not wake are crossing the isolate line. At 98% hardware confidence, Management holds the repair/replace ticket for a human before field service starts.")

	worstID, worstFails := "", 0
	for id, n := range printerFail {
		if n > worstFails {
			worstID, worstFails = id, n
		}
	}
	if worstFails >= 3 {
		recs = append(recs, domain.AiRecommendation{
			Severity: "rose",
			Title:    "Lemon printer on this floor",
			Detail:   fmt.Sprintf("%s failed recovery %d times in the current window. Pull it for service and keep its jobs on the nearest healthy peer.", worstID, worstFails),
		})
	}
	if printer >= 8 && rate < 60 {
		recs = append(recs, domain.AiRecommendation{
			Severity: "rose",
			Title:    "Dispatch a tech to this site",
			Detail:   fmt.Sprintf("Success is only %.0f%% across %d device faults. Local remediations are not keeping up — this site needs parts, not another software retry.", rate, printer),
		})
	}
	if printer >= 5 && rate >= 80 && isolated == 0 {
		recs = append(recs, domain.AiRecommendation{
			Severity: "emerald",
			Title:    "Keep the current playbook",
			Detail:   fmt.Sprintf("%.0f%% of device faults recovered without isolating a breaker. Reuse this site's spare-kit pattern at stores with lower success.", rate),
		})
	}
	if len(recs) == 0 {
		recs = append(recs, domain.AiRecommendation{
			Severity: "sky",
			Title:    "Feed the local learner",
			Detail:   "The edge node is counting print patterns on-box. After a few bursts it will preempt thermal and media faults itself; Management only publishes optional playbooks it can ignore.",
		})
	}
	return domain.AiSiteAnalysis{Summary: summary, Recommendations: recs}
}

func Playbook(samples []domain.AiFaultSample) []domain.PlaybookHint {
	fails := map[string]int{}
	for _, s := range samples {
		if s.Recovered || isDocument(s.Fault) {
			continue
		}
		fails[familyOf(s.Fault)]++
	}
	var hints []domain.PlaybookHint
	add := func(fam, action string, n int) {
		if n < 2 {
			return
		}
		hints = append(hints, domain.PlaybookHint{
			Family:        fam,
			PreferAction:  action,
			Weight:        1.0 + float64(n)/10.0,
		})
	}
	add("thermal", "cool printhead and resume", fails["thermal"])
	add("media", "reload media / tray", fails["media"])
	add("consumable", "seat replacement ribbon", fails["consumable"])
	add("jam", "clear paper path", fails["jam"])
	add("connectivity", "reconnect wireless radio", fails["connectivity"])
	add("hardware", "wake device over local channel", fails["hardware"])
	return hints
}

func addFamilyRec(out *[]domain.AiRecommendation, family, fails map[string]int, key, severity, title, detail string) {
	total := family[key]
	if total < 3 {
		return
	}
	if fails[key]*2 < total && key != "media" && key != "consumable" {
		return
	}
	*out = append(*out, domain.AiRecommendation{
		Severity: severity,
		Title:    title,
		Detail:   fmt.Sprintf("%s (%d of %d in this family).", detail, fails[key], total),
	})
}

func isDocument(fault string) bool {
	s := strings.ToLower(fault)
	return strings.Contains(s, "malformed") || strings.Contains(s, "pdf") || strings.Contains(s, "rip")
}

func familyOf(fault string) string {
	s := strings.ToLower(fault)
	switch {
	case strings.Contains(s, "paper") || strings.Contains(s, "tray") || strings.Contains(s, "stock") || strings.Contains(s, "media") || strings.Contains(s, "fanfold"):
		return "media"
	case strings.Contains(s, "ribbon") || strings.Contains(s, "toner") || strings.Contains(s, "bin"):
		return "consumable"
	case strings.Contains(s, "jam") || strings.Contains(s, "cutter") || strings.Contains(s, "applicator") || strings.Contains(s, "fuser"):
		return "jam"
	case strings.Contains(s, "overheat"):
		return "thermal"
	case strings.Contains(s, "radio") || strings.Contains(s, "wifi") || strings.Contains(s, "wi-fi"):
		return "connectivity"
	case strings.Contains(s, "not responding") || strings.Contains(s, "offline"):
		return "hardware"
	default:
		return "unknown"
	}
}
