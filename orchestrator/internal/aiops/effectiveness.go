package aiops

import (
	"math"
	"time"

	"printforge/orchestrator/internal/domain"
)

const fallbackRecoverSec = 25

const monthHours = 730.0

func Model(in domain.EffectivenessCounts, window time.Duration) domain.AiEffectiveness {
	assumptions := domain.DefaultCostAssumptions()
	wage := assumptions.AssociateHourUSD / 60
	if wage < 0 {
		wage = 0
	}
	hours := window.Hours()
	if hours <= 0 {
		hours = 2
	}

	recovered := maxInt(in.Recovered, 0)
	failed := maxInt(in.Failed, 0)
	isolated := maxInt(in.Isolated, 0)
	predicted := maxInt(in.Predicted, 0)
	notices := maxInt(in.Notices, 0)
	failedOpen := failed - isolated
	if failedOpen < 0 {
		failedOpen = 0
	}

	mttr := in.MTTRRecoveredSec
	if recovered > 0 && (in.MTTRSamples == 0 || mttr <= 0) {
		mttr = fallbackRecoverSec
	}
	if mttr < 0 {
		mttr = 0
	}
	mttrMin := mttr / 60

	device := recovered + failed + predicted
	raw := device + notices
	jobsUnblocked := recovered + predicted + notices
	reprintsAvoided := recovered + predicted

	sites := maxInt(in.Nodes, 0)
	scale := 1.0
	incidents := float64(raw)
	if sites > 0 && assumptions.IncidentsPerSiteDay > 0 && raw > 0 {
		incidents = float64(sites) * assumptions.IncidentsPerSiteDay * (hours / 24)
		scale = incidents / float64(raw)
	}

	rec := float64(recovered) * scale
	fail := float64(failed) * scale
	iso := float64(isolated) * scale
	pred := float64(predicted) * scale
	ntc := float64(notices) * scale
	failOpenN := fail - iso
	if failOpenN < 0 {
		failOpenN = 0
	}
	deviceN := rec + fail + pred

	huntShare := assumptions.HuntShare
	if huntShare < 0 {
		huntShare = 0
	}
	if huntShare > 1 {
		huntShare = 1
	}
	huntN := incidents * huntShare
	localN := incidents - huntN
	if localN < 0 {
		localN = 0
	}

	waitMin := huntN*assumptions.WaitWithoutAIMin + localN*assumptions.LocalWaitMin
	isolateMin := incidents * assumptions.IsolateWalkMin
	aiMin := rec*mttrMin +
		failOpenN*assumptions.WaitWithoutAIMin +
		iso*assumptions.IsolateWalkMin +
		ntc*assumptions.IsolateWalkMin

	waitReprints := int(math.Round(deviceN))
	isolateReprints := waitReprints
	aiReprints := int(math.Round(failOpenN + iso))

	monthFrac := hours / monthHours
	control := 0.0
	if assumptions.SiteMonthUSD > 0 && sites > 0 {
		control = float64(sites) * assumptions.SiteMonthUSD * monthFrac
	}
	edgeCost := 0.0
	if assumptions.NodeMonthUSD > 0 && sites > 0 {
		edgeCost = float64(sites) * assumptions.NodeMonthUSD * monthFrac
	}

	waitCost := waitMin*wage + float64(waitReprints)*assumptions.ReprintUSD + control
	isolateCost := isolateMin*wage + float64(isolateReprints)*assumptions.ReprintUSD + control
	aiCost := aiMin*wage + float64(aiReprints)*assumptions.ReprintUSD + control + edgeCost

	monthIncidents := incidents * (monthHours / hours)
	if sites > 0 && assumptions.IncidentsPerSiteDay > 0 {
		monthIncidents = float64(sites) * assumptions.IncidentsPerSiteDay * (monthHours / 24)
	}
	mScale := 0.0
	if incidents > 0 {
		mScale = monthIncidents / incidents
	}
	mWaitMin := waitMin * mScale
	mIsolateMin := isolateMin * mScale
	mAiMin := aiMin * mScale
	mWaitRep := int(math.Round(float64(waitReprints) * mScale))
	mIsoRep := mWaitRep
	mAiRep := int(math.Round(float64(aiReprints) * mScale))
	mControl := float64(sites) * assumptions.SiteMonthUSD
	mEdge := float64(sites) * assumptions.NodeMonthUSD
	mWait := mWaitMin*wage + float64(mWaitRep)*assumptions.ReprintUSD + mControl
	mIsolate := mIsolateMin*wage + float64(mIsoRep)*assumptions.ReprintUSD + mControl
	mAI := mAiMin*wage + float64(mAiRep)*assumptions.ReprintUSD + mControl + mEdge

	return domain.AiEffectiveness{
		Modeled:           true,
		Disclaimer:        "Economics use this window's success rate and MTTR, but incident volume is scaled to a retail rate (about 0.7 device faults per site per day). Simulator traffic is denser than a real floor. Not a measured store P&L.",
		Assumptions:       assumptions,
		JobsUnblocked:     jobsUnblocked,
		JobsRedirected:    notices,
		ReprintsAvoided:   reprintsAvoided,
		AssociateMinSaved:        round2(waitMin - aiMin),
		MonthlyAssociateMinSaved: round2(mWaitMin - mAiMin),
		MTTRRecoveredSec:  round2(mttr),
		MTTRFailedSec:     round2(math.Max(in.MTTRFailedSec, 0)),
		MTTRSamples:       in.MTTRSamples,
		Tickets:           maxInt(in.Tickets, 0),
		EdgeNodes:         sites,
		EdgeCostUSD:       round2(edgeCost),
		ControlCostUSD:    round2(control),
		ModeledIncidents:  round2(incidents),
		IntensityScale:    round2(scale),
		AICostUSD:         round2(aiCost),
		WaitCostUSD:       round2(waitCost),
		IsolateOnlyUSD:    round2(isolateCost),
		SavedVsWaitUSD:    round2(waitCost - aiCost),
		SavedVsIsolateUSD: round2(isolateCost - aiCost),
		MonthlyWaitUSD:    round2(mWait),
		MonthlyIsolateUSD: round2(mIsolate),
		MonthlyAIUSD:      round2(mAI),
		MonthlyEdgeUSD:    round2(mEdge),
		MonthlyControlUSD: round2(mControl),
		MonthlySavedVsWaitUSD:  round2(mWait - mAI),
		MonthlySavedVsIsolateUSD: round2(mIsolate - mAI),
		Wait: domain.CostScenario{
			ID:           "wait",
			Label:        "Wait for an associate",
			AssociateMin: round2(waitMin),
			Reprints:     waitReprints,
			CostUSD:      round2(waitCost),
			ControlUSD:   round2(control),
		},
		IsolateOnly: domain.CostScenario{
			ID:           "isolate",
			Label:        "Isolate immediately",
			AssociateMin: round2(isolateMin),
			Reprints:     isolateReprints,
			CostUSD:      round2(isolateCost),
			ControlUSD:   round2(control),
		},
		WithAI: domain.CostScenario{
			ID:           "ai",
			Label:        "With edge AI",
			AssociateMin: round2(aiMin),
			Reprints:     aiReprints,
			CostUSD:      round2(aiCost),
			EdgeUSD:      round2(edgeCost),
			ControlUSD:   round2(control),
		},
	}
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func maxInt(v, floor int) int {
	if v < floor {
		return floor
	}
	return v
}
