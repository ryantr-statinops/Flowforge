package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ryantr-statinops/Flowforge/engine/internal/api"
	"github.com/ryantr-statinops/Flowforge/engine/internal/config"
	"github.com/ryantr-statinops/Flowforge/engine/internal/extensions"
	"github.com/ryantr-statinops/Flowforge/engine/internal/scheduler"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.LoadFromEnv()

	auth := extensions.TokenAuthProvider{ExpectedToken: cfg.AuthToken}
	audit := extensions.JSONAuditLogger{Logger: logger}
	registry := scheduler.NewRegistry(cfg.LeaseTTL)
	manager := scheduler.NewManager(registry, audit, nil)
	metrics := &api.Metrics{}

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.NewHTTPServer(manager, registry, auth, metrics).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	execSrv := api.NewExecutionServer(manager, registry, logger, cfg.HeartbeatInterval, cfg.LeaseTTL)
	grpcSrv := api.NewGRPCServer(execSrv)

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Error("failed to listen gRPC", slog.String("addr", cfg.GRPCAddr), slog.String("err", err.Error()))
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go manager.RunLoop(ctx)

	go func() {
		logger.Info("gRPC server listening", slog.String("addr", cfg.GRPCAddr))
		if err := grpcSrv.Serve(grpcLis); err != nil {
			logger.Error("gRPC server error", slog.String("err", err.Error()))
		}
	}()

	go func() {
		logger.Info("HTTP server listening", slog.String("addr", cfg.HTTPAddr))
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server error", slog.String("err", err.Error()))
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down Flowforge coordinator")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	grpcSrv.GracefulStop()
}
