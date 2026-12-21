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
	// ConfigPollInterval is how often the controller re-reads its local YAML
	// config to pick up mode changes.
	ConfigPollInterval = 2 * time.Second
	// DefaultSyncInterval is the fixed report/directive interval.
	DefaultSyncInterval = time.Second
	// LivenessIntervals is how many sync intervals an instance stays live
	// after its last authenticated exchange.
	LivenessIntervals = 3
	// DefaultKDirective is the maximum number of directives returned per
	// exchange, ordered by aggregate demand.
	DefaultKDirective = 1000
	// DefaultShareFloorFraction is the share floor as a fraction of the
	// default share 1/N.
	DefaultShareFloorFraction = 0.1
	// DefaultDirectiveTTLIntervals is how many sync intervals a directive
	// remains valid before the instance falls back to the default share.
	DefaultDirectiveTTLIntervals = 3
	// DefaultEWMAIntervals is the demand smoothing time constant in sync
	// intervals.
	DefaultEWMAIntervals = 3
)

// Config is the controller's local YAML configuration.
type Config struct {
	Mode                  Mode
	Listen                string
	Token                 string
	SyncInterval          time.Duration
	KDirective            int
	ShareFloor            float64 // fraction of the default share 1/N
	DirectiveTTLIntervals int
	EWMAIntervals         int
}

// DefaultConfig is the safe fallback: controller off, no token, default listen.
func DefaultConfig() Config {
	return Config{
		Mode:                  ModeOff,
		Listen:                DefaultListen,
		SyncInterval:          DefaultSyncInterval,
		KDirective:            DefaultKDirective,
		ShareFloor:            DefaultShareFloorFraction,
		DirectiveTTLIntervals: DefaultDirectiveTTLIntervals,
		EWMAIntervals:         DefaultEWMAIntervals,
	}
}

type rawConfig struct {
	Mode                  string   `yaml:"mode"`
	Listen                *string  `yaml:"listen"`
	Token                 string   `yaml:"token"`
	SyncInterval          *string  `yaml:"sync_interval"`
	KDirective            *int     `yaml:"k_directive"`
	ShareFloor            *float64 `yaml:"share_floor"`
	DirectiveTTLIntervals *int     `yaml:"directive_ttl_intervals"`
	EWMAIntervals         *int     `yaml:"ewma_intervals"`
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
	mode, valid := normalizeMode(Mode(raw.Mode))
	if !valid {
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
	if raw.KDirective != nil {
		if *raw.KDirective <= 0 {
			return Config{}, fmt.Errorf("k_directive must be positive, got %d", *raw.KDirective)
		}
		cfg.KDirective = *raw.KDirective
	}
	if raw.ShareFloor != nil {
		floor := *raw.ShareFloor
		if floor != floor || floor < 0 || floor > 1 {
			return Config{}, fmt.Errorf("share_floor must be between 0 and 1, got %v", floor)
		}
		cfg.ShareFloor = floor
	}
	if raw.DirectiveTTLIntervals != nil {
		if *raw.DirectiveTTLIntervals <= 0 {
			return Config{}, fmt.Errorf("directive_ttl_intervals must be positive, got %d", *raw.DirectiveTTLIntervals)
		}
		cfg.DirectiveTTLIntervals = *raw.DirectiveTTLIntervals
	}
	if raw.EWMAIntervals != nil {
		if *raw.EWMAIntervals <= 0 {
			return Config{}, fmt.Errorf("ewma_intervals must be positive, got %d", *raw.EWMAIntervals)
		}
		cfg.EWMAIntervals = *raw.EWMAIntervals
	}
	cfg.Token = raw.Token
	if cfg.Mode != ModeOff && strings.TrimSpace(cfg.Token) == "" {
		return Config{}, errors.New("token is required unless mode is off")
	}
	return cfg, nil
}

// normalizeMode validates a controller mode. An empty mode means off.
func normalizeMode(mode Mode) (Mode, bool) {
	switch Mode(strings.TrimSpace(string(mode))) {
	case "", ModeOff:
		return ModeOff, true
	case ModeObserve:
		return ModeObserve, true
	case ModeApply:
		return ModeApply, true
	default:
		return "", false
	}
}

// readConfig reads and validates the controller config, returning the failure
// reason ("config_unavailable" or "invalid_config") used by logs.
func readConfig(path string) (Config, string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, "config_unavailable", err
	}
	cfg, err := ParseConfig(data)
	if err != nil {
		return Config{}, "invalid_config", err
	}
	return cfg, "", nil
}

// LoadConfig reads the controller config file. Missing or invalid config
// leaves the controller in off mode with an error log instead of serving an
// unsafe configuration.
func LoadConfig(path string, logger *slog.Logger) Config {
	fallback := DefaultConfig()
	if logger == nil {
		logger = slog.Default()
	}
	cfg, reason, err := readConfig(path)
	if err != nil {
		logger.Error("controller config unavailable or invalid; starting in off mode",
			"reason", reason, "path", path, "error", err)
		return fallback
	}
	return cfg
}

// ReloadFromFile re-reads and validates the controller config, then applies its
// mode to svc. A read or parse failure keeps the current mode and reports
// false. The listen address, bearer token, sync interval, and share tunables
// are fixed at startup and are not reloaded.
func ReloadFromFile(path string, svc *Service, logger *slog.Logger) bool {
	if logger == nil {
		logger = slog.Default()
	}
	cfg, reason, err := readConfig(path)
	if err != nil {
		logger.Error("controller config reload failed; keeping current mode",
			"reason", reason, "path", path, "error", err)
		return false
	}
	svc.Reload(cfg)
	return true
}
