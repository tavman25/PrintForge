package mapping

import (
	printv1 "printforge/orchestrator/internal/gen/print/v1"
	"printforge/orchestrator/internal/domain"
)

func PrinterFromProto(p *printv1.PrinterInventory) domain.Printer {
	if p == nil {
		return domain.Printer{}
	}
	return domain.Printer{
		ID:             p.GetPrinterId(),
		Name:           p.GetName(),
		Model:          p.GetModel(),
		QueueName:      p.GetQueueName(),
		Status:         PrinterStatusFromProto(p.GetStatus()),
		CircuitBreaker: BreakerFromProto(p.GetCircuitBreaker()),
		Capabilities:   p.GetCapabilities(),
		QueueDepth:     int(p.GetQueueDepth()),
	}
}

func PrinterStatusFromProto(s printv1.PrinterStatus) domain.PrinterStatus {
	switch s {
	case printv1.PrinterStatus_PRINTER_STATUS_IDLE:
		return domain.PrinterIdle
	case printv1.PrinterStatus_PRINTER_STATUS_PRINTING:
		return domain.PrinterPrinting
	case printv1.PrinterStatus_PRINTER_STATUS_PAPER_OUT:
		return domain.PrinterPaperOut
	case printv1.PrinterStatus_PRINTER_STATUS_ERROR:
		return domain.PrinterError
	case printv1.PrinterStatus_PRINTER_STATUS_OFFLINE:
		return domain.PrinterOffline
	default:
		return domain.PrinterIdle
	}
}

func BreakerFromProto(s printv1.CircuitBreakerState) domain.CircuitBreakerState {
	switch s {
	case printv1.CircuitBreakerState_CIRCUIT_BREAKER_STATE_HALF_OPEN:
		return domain.BreakerHalfOpen
	case printv1.CircuitBreakerState_CIRCUIT_BREAKER_STATE_OPEN:
		return domain.BreakerOpen
	default:
		return domain.BreakerClosed
	}
}

func JobStateFromProto(s printv1.JobState) domain.JobState {
	switch s {
	case printv1.JobState_JOB_STATE_DISPATCHED:
		return domain.JobDispatched
	case printv1.JobState_JOB_STATE_PRINTING:
		return domain.JobPrinting
	case printv1.JobState_JOB_STATE_COMPLETED:
		return domain.JobCompleted
	case printv1.JobState_JOB_STATE_FAILED:
		return domain.JobFailed
	default:
		return domain.JobQueued
	}
}

func JobOptionsToProto(o domain.JobOptions) *printv1.JobOptions {
	return &printv1.JobOptions{
		Duplex:    o.Duplex,
		Color:     o.Color,
		Copies:    int32(o.Copies),
		PaperSize: o.PaperSize,
		Staple:    o.Staple,
	}
}
