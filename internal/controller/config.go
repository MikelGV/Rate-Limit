package controller

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Mode controls whether the controller computes and sends refill shares.
type Mode string

const (
	// ModeOff skips share computation; instances stay on default shares.
	ModeOff Mode = "off"
	// ModeObserve computes and logs shares without serving directives.
	ModeObserve Mode = "observe"
	// ModeApply computes and serves directives.
	ModeApply Mode = "apply"
)

const (
	// DefaultListen is the controller's default gRPC listen address.
	DefaultListen = ":9091"
	// DefaultSyncInterval is the fixed report/directive interval.
	DefaultSyncInterval = time.Second
	// LivenessIntervals is how many sync intervals an instance stays live
	// after its last authenticated exchange.
	LivenessIntervals = 3
)

// Config is the controller's local YAML configuration.
type Config struct {
	Mode         Mode
	Listen       string
	Token        string
	SyncInterval time.Duration
}

// DefaultConfig is the safe fallback: controller off, no token, default listen.
func DefaultConfig() Config {
	return Config{
		Mode:         ModeOff,
		Listen:       DefaultListen,
		SyncInterval: DefaultSyncInterval,
	}
}

type rawConfig struct {
	Mode         string  `yaml:"mode"`
	Listen       *string `yaml:"listen"`
	Token        string  `yaml:"token"`
	SyncInterval *string `yaml:"sync_interval"`
}

// ParseConfig validates controller YAML. A missing mode defaults to off.
func ParseConfig(data []byte) (Config, error) {
	var raw rawConfig
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&raw); err != nil {
		if errors.Is(err, io.EOF) {
			return Config{}, errors.New("controller config is empty")
		}
		return Config{}, fmt.Errorf("parse controller config: %w", err)
	}

	cfg := DefaultConfig()
	mode := Mode(strings.TrimSpace(raw.Mode))
	if mode == "" {
		mode = ModeOff
	}
	switch mode {
	case ModeOff, ModeObserve, ModeApply:
	default:
		return Config{}, fmt.Errorf("mode %q must be one of %q, %q, or %q", raw.Mode, ModeOff, ModeObserve, ModeApply)
	}
	cfg.Mode = mode

	if raw.Listen != nil {
		listen := strings.TrimSpace(*raw.Listen)
		if listen == "" {
			return Config{}, errors.New("listen must not be empty")
		}
		cfg.Listen = listen
	}
	if raw.SyncInterval != nil {
		interval, err := time.ParseDuration(strings.TrimSpace(*raw.SyncInterval))
		if err != nil {
			return Config{}, fmt.Errorf("invalid sync_interval: %w", err)
		}
		if interval <= 0 {
			return Config{}, fmt.Errorf("sync_interval must be positive, got %s", *raw.SyncInterval)
		}
		cfg.SyncInterval = interval
	}
	cfg.Token = raw.Token
	if cfg.Mode != ModeOff && strings.TrimSpace(cfg.Token) == "" {
		return Config{}, errors.New("token is required unless mode is off")
	}
	return cfg, nil
}

// LoadConfig reads the controller config file. Missing or invalid config
// leaves the controller in off mode with an error log instead of serving an
// unsafe configuration.
func LoadConfig(path string, logger *slog.Logger) Config {
	fallback := DefaultConfig()
	if logger == nil {
		logger = slog.Default()
	}
	data, err := os.ReadFile(path)
	if err != nil {
		logger.Error("controller config unavailable; starting in off mode",
			"reason", "config_unavailable", "path", path, "error", err)
		return fallback
	}
	cfg, err := ParseConfig(data)
	if err != nil {
		logger.Error("controller config invalid; starting in off mode",
			"reason", "invalid_config", "path", path, "error", err)
		return fallback
	}
	return cfg
}
