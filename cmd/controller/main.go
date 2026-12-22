package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/MikelGV/Rate-Limit/internal/clock"
	"github.com/MikelGV/Rate-Limit/internal/controller"
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/controlplane"
)

func main() {
	configPath := flag.String("config", "controller.yaml", "path to the controller YAML config file")
	listenOverride := flag.String("listen", "", "override the gRPC listen address from config")
	metricsAddr := flag.String("metrics-listen", ":9092", "address for the controller /metrics endpoint (empty disables it)")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := controller.LoadConfig(*configPath, logger)
	if *listenOverride != "" {
		cfg.Listen = *listenOverride
	}

	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		logger.Error("controller listen failed", "addr", cfg.Listen, "error", err)
		os.Exit(1)
	}

	service := controller.New(cfg, controller.Options{Clock: clock.System{}, Logger: logger})
	server := grpc.NewServer(grpc.UnaryInterceptor(controlplane.AuthUnaryInterceptor(cfg.Token)))
	controlpb.RegisterControlPlaneServer(server, service)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		server.GracefulStop()
	}()

	var metricsServer *http.Server
	if *metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", service.MetricsHandler())
		metricsServer = &http.Server{
			Addr:              *metricsAddr,
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			logger.Info("controller metrics listening", "addr", *metricsAddr)
			if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("controller metrics server failed", "error", err)
			}
		}()
		go func() {
			<-ctx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = metricsServer.Shutdown(shutdownCtx)
		}()
	}
	go func() {
		ticker := time.NewTicker(controller.ConfigPollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				controller.ReloadFromFile(*configPath, service, logger)
			}
		}
	}()

	logger.Info("controller listening", "addr", listener.Addr().String(), "mode", string(cfg.Mode), "sync_interval", cfg.SyncInterval.String(), "config", *configPath)
	if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		logger.Error("controller server failed", "error", err)
		os.Exit(1)
	}
}
