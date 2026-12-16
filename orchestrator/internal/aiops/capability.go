package aiops

import (
	"fmt"
	"math"

	"printforge/orchestrator/internal/domain"
)

func CapabilityScore(t domain.SimTotals) float64 {
	complete := ratio(t.Completed, t.Completed+t.Failed)
	recover := ratio(t.AiRecovered, t.AiRecovered+t.AiFailed)
	preempt := ratio(t.AiPredicted, t.AiRecovered+t.AiFailed+t.AiPredicted)
	isolate := ratio(t.AiIsolated, t.AiRecovered+t.AiFailed)
	score := 100 * (0.45*recover + 0.30*complete + 0.20*preempt + 0.05*(1-isolate))
	return math.Round(score*10) / 10
}

func FillRates(t *domain.SimTotals) {
	t.CompleteRate = ratio(t.Completed, t.Completed+t.Failed)
	t.Capability = CapabilityScore(*t)
}

func Growth(first, last domain.SimTotals, snapshots int) domain.SimGrowth {
	g := domain.SimGrowth{
		CapabilityDelta:   round1(last.Capability - first.Capability),
		RecoverRateDelta:  round1(100 * (ratio(last.AiRecovered, last.AiRecovered+last.AiFailed) - ratio(first.AiRecovered, first.AiRecovered+first.AiFailed))),
		CompleteRateDelta: round1(100 * (last.CompleteRate - first.CompleteRate)),
		JobsPerMinFirst:   first.ThroughputMin,
		JobsPerMinLatest:  last.ThroughputMin,
	}
	switch {
	case snapshots < 2:
		g.Summary = "Snapshots just started. Leave the estate running and this index will show whether recovery, completion, and preempt are improving."
	case g.CapabilityDelta >= 2:
		g.Summary = fmt.Sprintf("Capability is up %.1f points. The local nodes are recovering more faults and heading more off before they print.", g.CapabilityDelta)
	case g.CapabilityDelta <= -2:
		g.Summary = fmt.Sprintf("Capability is down %.1f points this window. Failures or isolates are outpacing recoveries — check Management for hardware tickets.", -g.CapabilityDelta)
	default:
		g.Summary = fmt.Sprintf("Capability is holding near %.1f. Completions and recoveries are stable; growth will show after the next wave of patterned faults.", last.Capability)
	}
	return g
}

func ratio(n, d int) float64 {
	if d <= 0 {
		return 0
	}
	return float64(n) / float64(d)
}

func round1(v float64) float64 {
	return math.Round(v*10) / 10
}
