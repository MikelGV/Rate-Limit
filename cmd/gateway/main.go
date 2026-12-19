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
	upstreamURL := flag.String("upstream", "http://127.0.0.1:3000", "upstream URL allowed requests are proxied to")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	target, err := url.Parse(*upstreamURL)
	if err != nil || target.Scheme == "" || target.Host == "" {
		logger.Error("invalid upstream URL", "upstream", *upstreamURL, "error", err)
		os.Exit(2)
	}

	source := func() ([]byte, error) { return os.ReadFile(*configPath) }
	gw := gateway.New(gateway.Options{
		Clock:        clock.System{},
		ConfigSource: source,
		Logger:       logger,
		Validator:    gateway.StubValidator{},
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

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	logger.Info("gateway listening", "addr", *listenAddr, "upstream", target.String(), "config", *configPath)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("gateway server failed", "error", err)
		os.Exit(1)
	}
}
