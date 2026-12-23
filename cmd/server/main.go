package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/wxlbd/faka/internal/bridge"
	"github.com/wxlbd/faka/internal/config"
	"github.com/wxlbd/faka/internal/fateai"
	"github.com/wxlbd/faka/internal/httpapi"
	"github.com/wxlbd/faka/internal/store"
)

func main() {
	configPath := flag.String("config", "", "Path to YAML configuration file (optional; env vars override)")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		slog.Error("load_config_failed", "error", err)
		os.Exit(1)
	}

	logger := buildLogger(cfg.Server.LogLevel)
	slog.SetDefault(logger)

	st, err := store.Open(cfg.Database.Path)
	if err != nil {
		logger.Error("open_database_failed", "path", cfg.Database.Path, "error", err)
		os.Exit(1)
	}
	defer func() { _ = st.Close() }()

	fateClient := fateai.NewClient(fateai.ClientOptions{
		BaseURL:                cfg.FateAI.BaseURL,
		APIKey:                 cfg.FateAI.APIKey,
		Timeout:                cfg.FateAITimeout(),
		DefaultRateLimitPerMin: cfg.FateAI.DefaultRateLimitPerMin,
		SafetyRatio:            cfg.FateAI.RateLimitSafetyRatio,
		MaxRetries:             cfg.FateAI.MaxRetries,
		Logger:                 logger,
	})

	cbDeliverer := bridge.NewCallbackDeliverer(
		cfg.Bridge.APIKey,
		cfg.Bridge.APISecret,
		cfg.CallbackTimeout(),
		nil,
	)

	svc := bridge.NewService(cfg, st, fateClient, cbDeliverer, logger)
	handler := httpapi.NewHandler(cfg, svc, logger)

	srv := &http.Server{
		Addr:              cfg.Server.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      45 * time.Second,
		IdleTimeout:       90 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		svc.RunBackgroundWorkers(ctx)
	}()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("bridge_server_starting",
			"listen_addr", cfg.Server.ListenAddr,
			"site_name", cfg.Server.SiteName,
			"fateai_base_url", cfg.FateAI.BaseURL,
			"portal_enabled", cfg.Portal.Enabled,
			"admin_enabled", cfg.Admin.Token != "",
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("bridge_server_shutting_down")
	case err := <-errCh:
		if err != nil {
			logger.Error("bridge_server_error", "error", err)
			stop()
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("bridge_server_shutdown_error", "error", err)
	}
	<-workerDone
	logger.Info("bridge_server_stopped")
}

func buildLogger(levelStr string) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
}
