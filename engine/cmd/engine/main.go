package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/ryantr-statinops/Flowforge/engine/internal/api"
	"github.com/ryantr-statinops/Flowforge/engine/internal/cache"
	"github.com/ryantr-statinops/Flowforge/engine/internal/config"
	"github.com/ryantr-statinops/Flowforge/engine/internal/extensions"
	"github.com/ryantr-statinops/Flowforge/engine/internal/scheduler"
	"github.com/ryantr-statinops/Flowforge/engine/internal/storage"
)

func main() {
	os.Exit(run())
}

func run() int {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.LoadFromEnv()

	if cfg.AuthToken == "" && !cfg.AllowUnauthenticatedLocal {
		logger.Error("FLOWFORGE_AUTH_TOKEN is required; set FLOWFORGE_ALLOW_UNAUTHENTICATED_LOCAL=1 only for trusted local development")
		return 1
	}
	auth := extensions.TokenAuthProvider{
		ExpectedToken:        cfg.AuthToken,
		AllowUnauthenticated: cfg.AllowUnauthenticatedLocal,
	}
	audit := extensions.JSONAuditLogger{Logger: logger}
	registry := scheduler.NewRegistry(cfg.LeaseTTL)
	merkleCache := cache.NewMerkleCache()
	manager := scheduler.NewManager(registry, audit, merkleCache)

	if cfg.DBDriver == "postgres" || cfg.DBDriver == "postgresql" {
		pgRepo, pgErr := storage.NewPostgresRepository(context.Background(), cfg.DBDSN)
		if pgErr != nil {
			logger.Error("failed to initialize Postgres store", slog.String("error", pgErr.Error()))
			return 1
		}
		defer pgRepo.Close()
		manager.SetRepository(pgRepo)
		recovered, recErr := manager.Recover(context.Background())
		if recErr != nil {
			logger.Error("failed to recover workflows from PostgreSQL", slog.String("error", recErr.Error()))
			return 1
		}
		if recovered > 0 {
			logger.Info("recovered workflows from PostgreSQL", slog.Int("count", recovered))
		}
	} else {
		walPath := filepath.Join(cfg.ArtifactDir, "flowforge.wal.jsonl")
		repo, err := storage.NewFileWALStore(walPath)
		if err != nil {
			logger.Error("failed to initialize WAL store", slog.String("error", err.Error()))
			return 1
		}
		manager.SetRepository(repo)
		recovered, recErr := manager.Recover(context.Background())
		if recErr != nil {
			logger.Error("failed to recover workflows from WAL", slog.String("error", recErr.Error()))
			return 1
		}
		if recovered > 0 {
			logger.Info("recovered workflows from WAL", slog.Int("count", recovered))
		}
	}

	metrics := &api.Metrics{}

	execSrv := api.NewExecutionServer(manager, registry, logger, cfg.HeartbeatInterval, cfg.LeaseTTL)
	execSrv.SetAuthProvider(auth)
	grpcSrv := api.NewGRPCServer(execSrv)

	httpAPI := api.NewHTTPServer(manager, registry, auth, metrics)
	httpAPI.SetLogStore(execSrv.LogStore())
	httpAPI.SetCache(merkleCache)

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           httpAPI.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       cfg.HTTPReadTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Error("failed to listen gRPC", slog.String("addr", cfg.GRPCAddr), slog.String("error", err.Error()))
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go manager.RunLoop(ctx)

	go func() {
		logger.Info("gRPC server listening", slog.String("addr", cfg.GRPCAddr))
		if err := grpcSrv.Serve(grpcLis); err != nil {
			logger.Error("gRPC server error", slog.String("error", err.Error()))
		}
	}()

	go func() {
		logger.Info("HTTP server listening", slog.String("addr", cfg.HTTPAddr))
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server error", slog.String("error", err.Error()))
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down Flowforge coordinator")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("HTTP server shutdown error", slog.String("error", err.Error()))
	}
	grpcSrv.GracefulStop()
	return 0
}
