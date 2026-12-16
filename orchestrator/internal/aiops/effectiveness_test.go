package aiops

import (
	"math"
	"testing"
	"time"

	"printforge/orchestrator/internal/domain"
)

func TestModelROI_RecoveriesBeatWaitAndIsolate(t *testing.T) {
	out := Model(domain.EffectivenessCounts{
		Recovered:        100,
		Failed:           10,
		Isolated:         8,
		Predicted:        20,
		Notices:          15,
		MTTRRecoveredSec: 18,
		MTTRSamples:      80,
	}, 2*time.Hour)
	if out.JobsUnblocked != 135 {
		t.Fatalf("jobs unblocked: got %d want 135", out.JobsUnblocked)
	}
	if out.ReprintsAvoided != 120 {
		t.Fatalf("reprints avoided: got %d want 120", out.ReprintsAvoided)
	}
	if out.SavedVsWaitUSD <= 0 {
		t.Fatalf("expected savings vs wait, got %.2f", out.SavedVsWaitUSD)
	}
	if out.SavedVsIsolateUSD <= 0 {
		t.Fatalf("expected savings vs isolate-only, got %.2f", out.SavedVsIsolateUSD)
	}
	if out.WithAI.CostUSD >= out.Wait.CostUSD {
		t.Fatalf("AI should cost less than waiting: ai=%.2f wait=%.2f", out.WithAI.CostUSD, out.Wait.CostUSD)
	}
	if out.MTTRRecoveredSec != 18 {
		t.Fatalf("mttr: got %.1f want 18", out.MTTRRecoveredSec)
	}
}

func TestModelROI_FallbackMTTRWhenUnpaired(t *testing.T) {
	out := Model(domain.EffectivenessCounts{Recovered: 4}, time.Hour)
	if out.MTTRRecoveredSec != fallbackRecoverSec {
		t.Fatalf("fallback mttr: got %.1f want %d", out.MTTRRecoveredSec, fallbackRecoverSec)
	}
}

func TestModelROI_IncludesThinEdgeNodeCost(t *testing.T) {
	out := Model(domain.EffectivenessCounts{
		Recovered:        100,
		Failed:           10,
		Isolated:         8,
		Predicted:        20,
		Notices:          15,
		MTTRRecoveredSec: 18,
		MTTRSamples:      80,
		Nodes:            6608,
	}, 2*time.Hour)
	if out.Assumptions.NodeMonthUSD != 12 {
		t.Fatalf("node month: got %.0f want 12", out.Assumptions.NodeMonthUSD)
	}
	wantEdge := round2(6608 * 12 * (2.0 / monthHours))
	if out.EdgeCostUSD != wantEdge {
		t.Fatalf("edge cost: got %.2f want %.2f", out.EdgeCostUSD, wantEdge)
	}
	if out.WithAI.EdgeUSD != wantEdge {
		t.Fatalf("scenario edge: got %.2f want %.2f", out.WithAI.EdgeUSD, wantEdge)
	}
	if out.Wait.EdgeUSD != 0 || out.IsolateOnly.EdgeUSD != 0 {
		t.Fatalf("non-AI scenarios should not carry edge compute")
	}
	if out.WithAI.CostUSD <= wantEdge {
		t.Fatalf("AI cost should include labor plus edge: %.2f", out.WithAI.CostUSD)
	}
	if out.Assumptions.IncidentsPerSiteDay != 0.7 {
		t.Fatalf("incident rate: got %.2f want 0.7", out.Assumptions.IncidentsPerSiteDay)
	}
	if out.ModeledIncidents <= 0 || out.ModeledIncidents > 2000 {
		t.Fatalf("modeled incidents should be a retail-scale window, got %.1f", out.ModeledIncidents)
	}
	if out.MonthlyControlUSD != round2(6608*9) {
		t.Fatalf("monthly control: got %.2f", out.MonthlyControlUSD)
	}
	if out.MonthlyAssociateMinSaved <= 0 {
		t.Fatalf("expected monthly associate minutes saved")
	}
	wantMonthMin := round2(out.AssociateMinSaved * (monthHours / 2.0))
	if math.Abs(out.MonthlyAssociateMinSaved-wantMonthMin) > 1 {
		t.Fatalf("monthly minutes: got %.1f want ~%.1f", out.MonthlyAssociateMinSaved, wantMonthMin)
	}
}
