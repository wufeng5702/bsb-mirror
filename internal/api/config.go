package api

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	defaultKVMaxEntries       int64 = 5000
	defaultKVMaxContentLabels int64 = 50_000
	minKVMaxEntries           int64 = 100
)

// Config is the runtime configuration of the standalone mirror server.
// Every field has an environment variable equivalent (see README).
type Config struct {
	DataDir                   string
	DBPath                    string
	Host                      string
	Port                      int
	UpstreamPrimary           string
	UpstreamTimeout           time.Duration
	ServeStrategy             string
	CacheTTL                  time.Duration
	KVTTL                     time.Duration
	KVMaxEntries              int64
	KVMaxEntriesContentLabels int64
	SurvivalWrites            bool
	SyncMode                  string
	SyncDumpURL               string
	SyncEnabled               bool
	SyncRatePerSec            float64
	SyncConcurrency           int
	SyncIntervalHours         float64
	SyncSupplementary         bool
	MinFreeDiskMB             float64
	ProbeInterval             time.Duration
	Logger                    *slog.Logger

	rawSyncMode    string
	rawSyncEnabled string
}

// DefaultConfig returns the documented defaults.
func DefaultConfig() Config {
	return Config{
		DataDir:                   "./data",
		Host:                      "::",
		Port:                      9867,
		UpstreamTimeout:           5 * time.Second,
		ServeStrategy:             "upstream-first",
		CacheTTL:                  300 * time.Second,
		KVTTL:                     300 * time.Second,
		KVMaxEntries:              defaultKVMaxEntries,
		KVMaxEntriesContentLabels: defaultKVMaxContentLabels,
		SurvivalWrites:            true,
		SyncEnabled:               true,
		SyncRatePerSec:            2,
		SyncConcurrency:           1,
		SyncIntervalHours:         24,
		MinFreeDiskMB:             512,
		ProbeInterval:             time.Minute,
	}
}

// ConfigFromEnv builds a configuration from the process environment.
func ConfigFromEnv() Config {
	return ConfigFrom(os.Getenv)
}

// ConfigFrom builds a configuration from getenv, logging warnings for
// malformed values instead of failing startup.
func ConfigFrom(getenv func(string) string) Config {
	cfg := DefaultConfig()
	cfg.Logger = NewLogger(getenv("LOG_LEVEL"), os.Stderr)

	setString := func(env string, dst *string) {
		if value := strings.TrimSpace(getenv(env)); value != "" {
			*dst = value
		}
	}
	setInt := func(env string, dst *int) {
		raw := strings.TrimSpace(getenv(env))
		if raw == "" {
			return
		}
		if value, err := strconv.Atoi(raw); err == nil {
			*dst = value
		}
	}
	setFloat := func(env string, dst *float64) {
		raw := strings.TrimSpace(getenv(env))
		if raw == "" {
			return
		}
		if value, err := strconv.ParseFloat(raw, 64); err == nil {
			*dst = value
		}
	}

	setString("DATA_DIR", &cfg.DataDir)
	setString("DB_PATH", &cfg.DBPath)
	setString("HOST", &cfg.Host)
	setInt("PORT", &cfg.Port)
	setString("UPSTREAM_PRIMARY", &cfg.UpstreamPrimary)
	if raw := strings.TrimSpace(getenv("UPSTREAM_TIMEOUT_MS")); raw != "" {
		if value, err := strconv.Atoi(raw); err == nil {
			cfg.UpstreamTimeout = time.Duration(value) * time.Millisecond
		}
	}
	setString("SERVE_STRATEGY", &cfg.ServeStrategy)
	if raw := strings.TrimSpace(getenv("CACHE_TTL_SEC")); raw != "" {
		if value, err := strconv.Atoi(raw); err == nil {
			cfg.CacheTTL = time.Duration(value) * time.Second
		}
	}
	if raw := strings.TrimSpace(getenv("KV_TTL_SEC")); raw != "" {
		if value, err := strconv.Atoi(raw); err == nil {
			cfg.KVTTL = time.Duration(value) * time.Second
		}
	}
	cfg.KVMaxEntries = resolveKvLimit("KV_MAX_ENTRIES", getenv("KV_MAX_ENTRIES"), defaultKVMaxEntries, cfg.Logger)
	cfg.KVMaxEntriesContentLabels = resolveKvLimit("KV_MAX_ENTRIES_CONTENT_LABELS",
		getenv("KV_MAX_ENTRIES_CONTENT_LABELS"), defaultKVMaxContentLabels, cfg.Logger)
	if raw := strings.TrimSpace(getenv("SURVIVAL_WRITES")); raw != "" {
		cfg.SurvivalWrites = !strings.EqualFold(raw, "false")
	}
	cfg.rawSyncMode = strings.TrimSpace(getenv("SYNC_MODE"))
	cfg.SyncMode = cfg.rawSyncMode
	setString("SYNC_DUMP_URL", &cfg.SyncDumpURL)
	cfg.rawSyncEnabled = strings.TrimSpace(getenv("SYNC_ENABLED"))
	if strings.EqualFold(cfg.rawSyncEnabled, "false") {
		cfg.SyncEnabled = false
	}
	setFloat("SYNC_RATE_PER_SEC", &cfg.SyncRatePerSec)
	setInt("SYNC_CONCURRENCY", &cfg.SyncConcurrency)
	setFloat("SYNC_INTERVAL_HOURS", &cfg.SyncIntervalHours)
	if raw := strings.TrimSpace(getenv("SYNC_SUPPLEMENTARY")); raw != "" {
		cfg.SyncSupplementary = strings.EqualFold(raw, "true")
	}
	setFloat("MIN_FREE_DISK_MB", &cfg.MinFreeDiskMB)
	return cfg
}

var decimalDigits = regexp.MustCompile(`^\d+$`)

func resolveKvLimit(name, raw string, defaultValue int64, logger *slog.Logger) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultValue
	}
	if !decimalDigits.MatchString(raw) {
		logger.Warn("[kv] invalid limit; using default", "name", name, "value", raw, "default", defaultValue)
		return defaultValue
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || parsed <= 0 {
		logger.Warn("[kv] invalid limit; using default", "name", name, "value", raw, "default", defaultValue)
		return defaultValue
	}
	if parsed < minKVMaxEntries {
		logger.Warn("[kv] limit below minimum", "name", name, "value", raw, "minimum", minKVMaxEntries)
		return minKVMaxEntries
	}
	return parsed
}

// NewLogger builds a level-filtered slog logger. Unknown levels fall back to
// info; "silent" discards everything.
func NewLogger(level string, w io.Writer) *slog.Logger {
	var slogLevel slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "silent":
		slogLevel = slog.Level(127)
	case "error":
		slogLevel = slog.LevelError
	case "warn":
		slogLevel = slog.LevelWarn
	case "debug":
		slogLevel = slog.LevelDebug
	case "", "info":
		slogLevel = slog.LevelInfo
	default:
		slogLevel = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slogLevel}))
}

func (c Config) resolvedDBPath() string {
	if strings.TrimSpace(c.DBPath) != "" {
		return c.DBPath
	}
	return filepath.Join(c.DataDir, "bsb-mirror.sqlite")
}
