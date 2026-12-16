package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"printforge/orchestrator/internal/auth"
	"printforge/orchestrator/internal/dispatch"
	"printforge/orchestrator/internal/domain"
	printv1 "printforge/orchestrator/internal/gen/print/v1"
	"printforge/orchestrator/internal/repository/postgres"
	"printforge/orchestrator/internal/seed"
	"printforge/orchestrator/internal/storage"
	"printforge/orchestrator/internal/traffic"
	"printforge/orchestrator/internal/transport/grpcapi"
	"printforge/orchestrator/internal/transport/httpapi"
	"printforge/orchestrator/internal/usecase"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg := loadConfig()
	db, err := postgres.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		log.Fatalf("migrate: %v", err)
	}
	if err := seed.Apply(ctx, db.Pool); err != nil {
		log.Fatalf("seed: %v", err)
	}

	var (
		store     domain.ObjectStore
		fileStore *storage.FileStore
	)
	if cfg.ObjectStore == "s3" {
		s3store, err := storage.New(ctx, storage.Config{
			Endpoint:       cfg.S3Endpoint,
			PublicEndpoint: cfg.S3PublicEndpoint,
			Region:         cfg.S3Region,
			Bucket:         cfg.S3Bucket,
			AccessKey:      cfg.S3AccessKey,
			SecretKey:      cfg.S3SecretKey,
			UsePathStyle:   true,
		})
		if err != nil {
			log.Fatalf("object store: %v", err)
		}
		store = s3store
	} else {
		fs, err := storage.NewFileStore(cfg.ObjectDir, cfg.PublicBase, cfg.AuthDevHMAC)
		if err != nil {
			log.Fatalf("file object store: %v", err)
		}
		fileStore = fs
		store = fs
	}

	validator, err := auth.New(ctx, auth.Config{
		Mode:     cfg.AuthMode,
		TenantID: cfg.EntraTenantID,
		Audience: cfg.EntraAudience,
		DevHMAC:  cfg.AuthDevHMAC,
	})
	if err != nil {
		log.Fatalf("auth: %v", err)
	}

	hub := dispatch.NewHub()
	svc := &usecase.Service{
		Locations: postgres.NewLocationRepo(db),
		Nodes:     postgres.NewNodeRepo(db),
		Printers:  postgres.NewPrinterRepo(db),
		Jobs:      postgres.NewJobRepo(db),
		AiEvents:  postgres.NewAiEventRepo(db),
		Repairs:   postgres.NewRepairRepo(db),
		Commands:  postgres.NewCommandRepo(db),
		Stats:     postgres.NewStatsRepo(db),
		Objects:   store,
		Dispatch:  hub,
		URLTTL:    5 * time.Minute,
	}
	engine := traffic.New(svc)

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           httpapi.New(svc, validator, fileStore, cfg.AgentBootstrapToken, engine).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	edge := grpcapi.New(svc, cfg.AgentBootstrapToken)
	grpcSrv := grpc.NewServer(
		grpc.MaxConcurrentStreams(32768),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    30 * time.Second,
			Timeout: 10 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.UnaryInterceptor(edge.UnaryInterceptor()),
		grpc.StreamInterceptor(edge.StreamInterceptor()),
	)
	printv1.RegisterEdgeAgentServer(grpcSrv, edge)

	go func() {
		log.Printf("http listening on %s", cfg.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()
	go svc.HealLoop(ctx)
	go svc.SnapshotLoop(ctx)

	go func() {
		time.Sleep(8 * time.Second)
		if err := engine.Start(ctx, traffic.FloorConfig()); err != nil {
			log.Printf("floor traffic: %v", err)
		} else {
			log.Printf("floor traffic: associates printing across the estate")
		}
	}()

	go func() {
		lis, err := net.Listen("tcp", cfg.GRPCAddr)
		if err != nil {
			log.Fatalf("grpc listen: %v", err)
		}
		log.Printf("grpc listening on %s", cfg.GRPCAddr)
		if err := grpcSrv.Serve(lis); err != nil {
			log.Fatalf("grpc: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	grpcSrv.GracefulStop()
}

type config struct {
	HTTPAddr            string
	GRPCAddr            string
	PostgresDSN         string
	S3Endpoint          string
	S3PublicEndpoint    string
	S3Region            string
	S3Bucket            string
	S3AccessKey         string
	S3SecretKey         string
	AuthMode            string
	EntraTenantID       string
	EntraAudience       string
	AuthDevHMAC         string
	AgentBootstrapToken string
	ObjectStore         string
	ObjectDir           string
	PublicBase          string
}

func loadConfig() config {
	return config{
		HTTPAddr:            env("HTTP_ADDR", ":8080"),
		GRPCAddr:            env("GRPC_ADDR", ":9090"),
		PostgresDSN:         env("POSTGRES_DSN", "postgres://printforge:printforge@localhost:55432/printforge?sslmode=disable"),
		ObjectStore:         env("OBJECT_STORE", "fs"),
		ObjectDir:           env("OBJECT_DIR", "./data/objects"),
		PublicBase:          env("PUBLIC_BASE_URL", "http://127.0.0.1:8080"),
		S3Endpoint:          env("S3_ENDPOINT", "http://localhost:9000"),
		S3PublicEndpoint:    env("S3_PUBLIC_ENDPOINT", "http://localhost:9000"),
		S3Region:            env("S3_REGION", "us-east-1"),
		S3Bucket:            env("S3_BUCKET", "print-jobs"),
		S3AccessKey:         env("S3_ACCESS_KEY", "printforge"),
		S3SecretKey:         env("S3_SECRET_KEY", "printforge-secret"),
		AuthMode:            env("AUTH_MODE", "dev"),
		EntraTenantID:       os.Getenv("ENTRA_TENANT_ID"),
		EntraAudience:       env("ENTRA_AUDIENCE", "printforge-admin"),
		AuthDevHMAC:         env("AUTH_DEV_HMAC", "dev-hmac-change-me"),
		AgentBootstrapToken: env("AGENT_BOOTSTRAP_TOKEN", "dev-agent-bootstrap"),
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
