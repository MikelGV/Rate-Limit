package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/clock"
	"github.com/MikelGV/Rate-Limit/internal/gateway"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to the local YAML config file")
	listenAddr := flag.String("listen", ":8080", "address to listen on")
	metricsAddr := flag.String("metrics-listen", ":9090", "address for the /metrics endpoint (empty disables it)")
	upstreamURL := flag.String("upstream", "http://127.0.0.1:3000", "upstream URL allowed requests are proxied to")
	clusterSecret := flag.String("cluster-secret", os.Getenv("RATELIMIT_CLUSTER_SECRET"), "shared cluster secret used to derive opaque key tokens")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	target, err := url.Parse(*upstreamURL)
	if err != nil || target.Scheme == "" || target.Host == "" {
		logger.Error("invalid upstream URL", "upstream", *upstreamURL, "error", err)
		os.Exit(2)
	}

	source := func() ([]byte, error) { return os.ReadFile(*configPath) }
	gw := gateway.New(gateway.Options{
		Clock:         clock.System{},
		ConfigSource:  source,
		Logger:        logger,
		Validator:     gateway.StubValidator{},
		ClusterSecret: *clusterSecret,
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go gw.Run(ctx)

	proxy := httputil.NewSingleHostReverseProxy(target)
	server := &http.Server{
		Addr:              *listenAddr,
		Handler:           gw.Wrap(proxy),
		ReadHeaderTimeout: 10 * time.Second,
	}

	var metricsServer *http.Server
	if *metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", gw.MetricsHandler())
		metricsServer = &http.Server{
			Addr:              *metricsAddr,
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			logger.Info("metrics listening", "addr", *metricsAddr)
			if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("metrics server failed", "error", err)
			}
		}()
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
		if metricsServer != nil {
			_ = metricsServer.Shutdown(shutdownCtx)
		}
	}()

	logger.Info("gateway listening", "addr", *listenAddr, "upstream", target.String(), "config", *configPath)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("gateway server failed", "error", err)
		os.Exit(1)
	}
}
