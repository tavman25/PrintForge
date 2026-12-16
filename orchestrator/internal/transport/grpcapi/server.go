package grpcapi

import (
	"context"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	printv1 "printforge/orchestrator/internal/gen/print/v1"
	"printforge/orchestrator/internal/domain"
	"printforge/orchestrator/internal/transport/mapping"
	"printforge/orchestrator/internal/usecase"
)

type Server struct {
	printv1.UnimplementedEdgeAgentServer
	svc            *usecase.Service
	bootstrapToken string
}

func New(svc *usecase.Service, bootstrapToken string) *Server {
	return &Server{svc: svc, bootstrapToken: bootstrapToken}
}

func (s *Server) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := s.authorize(ctx); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

func (s *Server) StreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := s.authorize(ss.Context()); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

func (s *Server) authorize(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing metadata")
	}
	token := first(md.Get("x-agent-bootstrap-token"))
	if token == "" {
		authz := first(md.Get("authorization"))
		token = strings.TrimPrefix(authz, "Bearer ")
		token = strings.TrimPrefix(token, "bearer ")
	}
	if s.bootstrapToken == "" || token != s.bootstrapToken {
		return status.Error(codes.Unauthenticated, "invalid agent bootstrap token")
	}
	return nil
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func (s *Server) Register(ctx context.Context, req *printv1.RegisterRequest) (*printv1.RegisterResponse, error) {
	if req.GetBootstrapToken() != "" && req.GetBootstrapToken() != s.bootstrapToken {
		return nil, status.Error(codes.Unauthenticated, "invalid agent bootstrap token")
	}
	printers := make([]domain.Printer, 0, len(req.GetPrinters()))
	for _, p := range req.GetPrinters() {
		printers = append(printers, mapping.PrinterFromProto(p))
	}
	node, err := s.svc.RegisterNode(ctx, req.GetNodeId(), req.GetLocationId(), req.GetAgentVersion(), printers)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%s", err.Error())
	}
	return &printv1.RegisterResponse{
		SessionId:  node.ID + ":" + time.Now().UTC().Format(time.RFC3339),
		LocationId: node.LocationID,
		Enrollment: printv1.EnrollmentStatus_ENROLLMENT_STATUS_ENROLLED,
	}, nil
}

func (s *Server) Stream(stream grpc.BidiStreamingServer[printv1.AgentToControl, printv1.ControlToAgent]) error {
	ctx := stream.Context()
	md, _ := metadata.FromIncomingContext(ctx)
	nodeID := first(md.Get("x-node-id"))
	if nodeID == "" {
		return status.Error(codes.InvalidArgument, "x-node-id metadata is required")
	}
	jobs := s.svc.Dispatch.Subscribe(nodeID)
	defer s.svc.Dispatch.Unsubscribe(nodeID)

	var sendMu sync.Mutex
	send := func(msg *printv1.ControlToAgent) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(msg)
	}

	errCh := make(chan error, 1)
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				errCh <- err
				return
			}
			if err := s.handleInbound(ctx, send, msg); err != nil {
				errCh <- err
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-errCh:
			return err
		case job, ok := <-jobs:
			if !ok {
				return nil
			}
			if err := s.sendJob(ctx, send, job); err != nil {
				return err
			}
		}
	}
}

func (s *Server) handleInbound(ctx context.Context, send func(*printv1.ControlToAgent) error, msg *printv1.AgentToControl) error {
	switch body := msg.GetMessage().(type) {
	case *printv1.AgentToControl_Heartbeat:
		printers := make([]domain.Printer, 0, len(body.Heartbeat.GetPrinters()))
		for _, p := range body.Heartbeat.GetPrinters() {
			printers = append(printers, mapping.PrinterFromProto(p))
		}
		if err := s.svc.Heartbeat(ctx, body.Heartbeat.GetNodeId(), "", printers); err != nil {
			return status.Errorf(codes.InvalidArgument, "%s", err.Error())
		}
		return send(&printv1.ControlToAgent{Message: &printv1.ControlToAgent_Ack{Ack: &printv1.Ack{Message: "heartbeat"}}})
	case *printv1.AgentToControl_WatchJobs:
		queued, err := s.svc.DrainQueued(ctx, body.WatchJobs.GetNodeId())
		if err != nil {
			return err
		}
		for _, job := range queued {
			if err := s.sendJob(ctx, send, job); err != nil {
				return err
			}
		}
		return nil
	case *printv1.AgentToControl_JobReport:
		return s.svc.ReportJob(ctx, body.JobReport.GetJobId(), body.JobReport.GetNodeId(), mapping.JobStateFromProto(body.JobReport.GetState()), body.JobReport.GetErrorMessage())
	case *printv1.AgentToControl_Breakers:
		states := map[string]domain.CircuitBreakerState{}
		for _, b := range body.Breakers.GetBreakers() {
			states[b.GetPrinterId()] = mapping.BreakerFromProto(b.GetState())
		}
		return s.svc.ReportBreakers(ctx, body.Breakers.GetNodeId(), states)
	default:
		return nil
	}
}

func (s *Server) sendJob(ctx context.Context, send func(*printv1.ControlToAgent) error, job domain.Job) error {
	url, expires, err := s.svc.PresignJob(ctx, job)
	if err != nil {
		return err
	}
	return send(&printv1.ControlToAgent{
		Message: &printv1.ControlToAgent_Job{
			Job: &printv1.JobAssignment{
				JobId:            job.ID,
				PrinterId:        job.PrinterID,
				SignedPayloadUrl: url,
				ExpiresUnix:      expires.Unix(),
				Options:          mapping.JobOptionsToProto(job.Options),
			},
		},
	})
}
