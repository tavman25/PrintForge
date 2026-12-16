package aiops

import (
	"testing"

	"printforge/orchestrator/internal/domain"
)

func TestCapabilityScore_RecoveriesLiftIndex(t *testing.T) {
	weak := CapabilityScore(domain.SimTotals{Completed: 50, Failed: 50, AiRecovered: 10, AiFailed: 40})
	strong := CapabilityScore(domain.SimTotals{Completed: 90, Failed: 10, AiRecovered: 80, AiFailed: 10, AiPredicted: 20})
	if strong <= weak {
		t.Fatalf("expected stronger estate to score higher: weak=%.1f strong=%.1f", weak, strong)
	}
}
