package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wufeng5702/bsb-mirror/internal/store"
	"github.com/wufeng5702/bsb-mirror/internal/syncer"
)

const (
	maxBodyBytes    = 512 * 1024
	maxInflightSWR  = 64
	breakerBackoff1 = 60 * time.Second
	breakerBackoff2 = 2 * time.Minute
	breakerBackoff3 = 5 * time.Minute
	kvStartupBatch  = 10_000
)

var prefixRegex = regexp.MustCompile(`(?i)^[0-9a-f]{4,32}$`)

type breakerState struct {
	ConsecutiveFailures int    `json:"consecutiveFailures"`
	OpenUntil           int64  `json:"openUntil"`
	BackoffLevel        int    `json:"backoffLevel"`
	LastOkAt            int64  `json:"lastOkAt"`
	LastError           string `json:"lastError"`
}

type pruneTask struct {
	done  chan struct{}
	total int64
}

// Server is the standalone VPS mirror HTTP service.
type Server struct {
	cfg    Config
	db     *store.DB
	sync   *syncer.Syncer
	logger *slog.Logger

	upstreamPrimary string
	hasUpstream     bool
	serveStrategy   string
	syncMode        string
	syncEnabled     bool
	httpClient      *http.Client

	httpServer *http.Server
	listener   net.Listener
	startTime  time.Time

	breakerMu sync.Mutex
	breaker   breakerState

	swrMu   sync.Mutex
	swrKeys map[string]struct{}

	prefixMu      sync.Mutex
	prefixFlights map[string]*prefixCall

	kvMu             sync.Mutex
	kvPutsSincePrune int
	kvDirtyPaths     map[string]struct{}

	probeCancel context.CancelFunc
	probeWG     sync.WaitGroup

	prune        pruneTask
	pruneStarted atomic.Bool
	closing      atomic.Bool
}

type prefixCall struct {
	done   chan struct{}
	snap   *store.Snapshot
	source string
	err    error
}

// New opens the database and builds a mirror server.
func New(cfg Config) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.KVMaxEntries <= 0 {
		cfg.KVMaxEntries = defaultKVMaxEntries
	} else if cfg.KVMaxEntries < minKVMaxEntries {
		cfg.KVMaxEntries = minKVMaxEntries
	}
	if cfg.KVMaxEntriesContentLabels <= 0 {
		cfg.KVMaxEntriesContentLabels = defaultKVMaxContentLabels
	} else if cfg.KVMaxEntriesContentLabels < minKVMaxEntries {
		cfg.KVMaxEntriesContentLabels = minKVMaxEntries
	}
	upstream := strings.TrimRight(strings.TrimSpace(cfg.UpstreamPrimary), "/")
	serveStrategy := strings.ToLower(strings.TrimSpace(cfg.ServeStrategy))
	if serveStrategy == "" {
		serveStrategy = "upstream-first"
	}

	rawMode := strings.ToLower(strings.TrimSpace(cfg.SyncMode))
	validModes := map[string]bool{"on-demand": true, "off": true, "dump": true, "once": true}
	mode := rawMode
	if mode == "" {
		if strings.TrimSpace(cfg.SyncDumpURL) != "" {
			mode = "dump"
		} else {
			mode = "on-demand"
		}
	} else if !validModes[mode] {
		cfg.Logger.Warn("[sync] invalid SYNC_MODE; falling back to on-demand", "mode", rawMode)
		mode = "on-demand"
	}
	syncEnabled := cfg.SyncEnabled && (mode == "dump" || mode == "once")

	db, err := store.Open(cfg.resolvedDBPath(), store.EnvTuning())
	if err != nil {
		return nil, err
	}

	s := &Server{
		cfg:             cfg,
		db:              db,
		logger:          cfg.Logger,
		upstreamPrimary: upstream,
		hasUpstream:     upstream != "",
		serveStrategy:   serveStrategy,
		syncMode:        mode,
		syncEnabled:     syncEnabled,
		httpClient:      &http.Client{},
		startTime:       time.Now(),
		swrKeys:         map[string]struct{}{},
		prefixFlights:   map[string]*prefixCall{},
		kvDirtyPaths:    map[string]struct{}{},
		prune:           pruneTask{done: make(chan struct{})},
	}
	s.sync = syncer.New(syncer.Config{
		DB:                db,
		UpstreamOrigin:    upstream,
		Mode:              mode,
		DumpURL:           cfg.SyncDumpURL,
		RatePerSec:        cfg.SyncRatePerSec,
		Concurrency:       cfg.SyncConcurrency,
		IntervalHours:     cfg.SyncIntervalHours,
		SyncSupplementary: cfg.SyncSupplementary,
		MinFreeDiskMB:     cfg.MinFreeDiskMB,
		IsUpstreamBlocked: s.isUpstreamBlocked,
		OnUpstreamSuccess: s.recordUpstreamSuccess,
		OnUpstreamFailure: s.recordUpstreamFailure,
		Logger:            s.logger,
	})

	if s.hasUpstream && cfg.rawSyncMode == "" && strings.TrimSpace(cfg.SyncDumpURL) == "" &&
		strings.EqualFold(cfg.rawSyncEnabled, "true") {
		s.logger.Info("[bsb-mirror] periodic full crawl is disabled by default; ignoring legacy SYNC_ENABLED=true without SYNC_MODE")
	}
	return s, nil
}

// DB exposes the store for tests and the status CLI.
func (s *Server) DB() *store.DB { return s.db }

// Addr returns the bound listener address (nil before Start).
func (s *Server) Addr() net.Addr {
	if s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

// Start binds the listener and launches the probe, syncer and startup prune.
func (s *Server) Start() (net.Addr, error) {
	host := strings.TrimSpace(s.cfg.Host)
	if host == "" {
		host = "::"
	}
	listen := func(bindHost string) (net.Listener, error) {
		return net.Listen("tcp", net.JoinHostPort(bindHost, strconv.Itoa(s.cfg.Port)))
	}
	listener, err := listen(host)
	if err != nil && host == "::" && isIPv6Unavailable(err) {
		s.logger.Warn("[bsb-mirror] IPv6 is unavailable; falling back to 0.0.0.0", "err", err)
		listener, err = listen("0.0.0.0")
	}
	if err != nil {
		return nil, err
	}
	s.listener = listener
	s.httpServer = &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 66 * time.Second,
		IdleTimeout:       65 * time.Second,
	}

	go func() {
		if err := s.httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error("[bsb-mirror] HTTP server stopped", "err", err)
		}
	}()

	probeCtx, probeCancel := context.WithCancel(context.Background())
	s.probeCancel = probeCancel
	s.probeWG.Add(1)
	go s.probeLoop(probeCtx)

	if s.syncEnabled && ((s.syncMode == "dump" && strings.TrimSpace(s.cfg.SyncDumpURL) != "") ||
		(s.syncMode == "once" && s.hasUpstream)) {
		s.sync.Start(context.Background())
	} else if !s.hasUpstream && s.syncMode != "dump" {
		s.logger.Info("[bsb-mirror] no UPSTREAM_PRIMARY configured; running in standalone local-only mode")
	} else if s.hasUpstream {
		s.logger.Info("[bsb-mirror] serving via on-demand read-through + SWR caching (no periodic full crawl)", "syncMode", s.syncMode)
	}

	go s.pruneKVCacheOnStartup()
	s.pruneStarted.Store(true)
	return listener.Addr(), nil
}

func isIPv6Unavailable(err error) bool {
	message := strings.ToLower(err.Error())
	for _, needle := range []string{
		"address family not supported",
		"cannot assign requested address",
		"protocol not supported",
		"eafnosupport",
		"eaddrnotavail",
		"eprotonosupport",
		"invalid argument",
	} {
		if strings.Contains(message, needle) {
			return true
		}
	}
	return false
}

// Close stops background work, drains connections and closes the database.
func (s *Server) Close() error {
	s.closing.Store(true)
	if s.pruneStarted.Load() {
		<-s.prune.done
	}
	if s.probeCancel != nil {
		s.probeCancel()
	}
	s.probeWG.Wait()
	s.sync.Stop()
	if s.httpServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := s.httpServer.Shutdown(ctx)
		cancel()
		if err != nil {
			_ = s.httpServer.Close()
		}
	}
	return s.db.Close()
}

// WaitForStartupPrune blocks until the background KV prune finishes and
// returns the number of removed rows. It must be called after Start.
func (s *Server) WaitForStartupPrune() int64 {
	<-s.prune.done
	return s.prune.total
}

func (s *Server) pruneKVCacheOnStartup() {
	var total int64
	defer func() {
		s.prune.total = total
		close(s.prune.done)
		if total > 0 {
			s.logger.Info("[kv] pruned cached entries on startup", "count", total)
		}
	}()
	if s.closing.Load() {
		return
	}
	planned, err := s.db.PlanKVPrune(s.cfg.KVMaxEntries, map[string]int64{
		"/api/contentLabels": s.cfg.KVMaxEntriesContentLabels,
	})
	if err != nil {
		s.logger.Warn("[kv] startup prune failed", "err", err)
		return
	}
	if planned == 0 {
		return
	}
	for !s.closing.Load() {
		removed, done, err := s.db.RunKVPrunePlan(kvStartupBatch)
		if err != nil {
			s.logger.Warn("[kv] startup prune failed", "err", err)
			return
		}
		total += removed
		if done {
			return
		}
		runtime.Gosched()
	}
}

func (s *Server) probeLoop(ctx context.Context) {
	defer s.probeWG.Done()
	interval := s.cfg.ProbeInterval
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !s.hasUpstream || (!s.isUpstreamBlocked() && s.breakerSnapshot().ConsecutiveFailures == 0) {
				continue
			}
			probeCtx, cancel := context.WithTimeout(ctx, s.cfg.UpstreamTimeout)
			req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, s.upstreamPrimary+"/api/ready", nil)
			if err == nil {
				if res, err := s.httpClient.Do(req); err == nil {
					res.Body.Close()
					if res.StatusCode >= 200 && res.StatusCode < 300 {
						s.recordUpstreamSuccess()
					}
				}
			}
			cancel()
		}
	}
}

func (s *Server) breakerSnapshot() breakerState {
	s.breakerMu.Lock()
	defer s.breakerMu.Unlock()
	return s.breaker
}

func (s *Server) isUpstreamBlocked() bool {
	if !s.hasUpstream {
		return true
	}
	s.breakerMu.Lock()
	defer s.breakerMu.Unlock()
	return time.Now().UnixMilli() < s.breaker.OpenUntil
}

func (s *Server) isUpstreamHealthy() bool {
	if !s.hasUpstream {
		return false
	}
	s.breakerMu.Lock()
	defer s.breakerMu.Unlock()
	return time.Now().UnixMilli() >= s.breaker.OpenUntil && s.breaker.ConsecutiveFailures < 3
}

func (s *Server) isSurvivalMode() bool { return !s.isUpstreamHealthy() }

func (s *Server) recordUpstreamSuccess() {
	s.breakerMu.Lock()
	defer s.breakerMu.Unlock()
	s.breaker.ConsecutiveFailures = 0
	s.breaker.OpenUntil = 0
	s.breaker.BackoffLevel = 0
	s.breaker.LastOkAt = time.Now().UnixMilli()
	s.breaker.LastError = ""
}

func (s *Server) recordUpstreamFailure(err error) {
	s.breakerMu.Lock()
	defer s.breakerMu.Unlock()
	s.breaker.ConsecutiveFailures++
	if err != nil {
		s.breaker.LastError = err.Error()
	}
	if s.breaker.ConsecutiveFailures >= 3 {
		backoffs := []time.Duration{breakerBackoff1, breakerBackoff2, breakerBackoff3}
		level := s.breaker.BackoffLevel
		if level >= len(backoffs) {
			level = len(backoffs) - 1
		}
		s.breaker.OpenUntil = time.Now().Add(backoffs[level]).UnixMilli()
		if s.breaker.BackoffLevel < len(backoffs)-1 {
			s.breaker.BackoffLevel++
		}
	}
}

// fetchFromUpstream performs one upstream request with timeout and breaker
// accounting. The caller must close the response body.
func (s *Server) fetchFromUpstream(ctx context.Context, method, path string, headers map[string]string, body []byte) (*http.Response, error) {
	if !s.hasUpstream {
		return nil, errors.New("upstream is not configured")
	}
	reqCtx, cancel := context.WithTimeout(ctx, s.cfg.UpstreamTimeout)
	defer cancel()
	var reader io.Reader
	if len(body) > 0 {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, s.upstreamPrimary+path, reader)
	if err != nil {
		return nil, err
	}
	for name, value := range headers {
		if value != "" {
			req.Header.Set(name, value)
		}
	}
	res, err := s.httpClient.Do(req)
	if err != nil {
		s.recordUpstreamFailure(err)
		return nil, err
	}
	// Buffer the body before the request context is canceled by the deferred
	// cancel above; callers read it afterwards.
	bodyBytes, readErr := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if readErr != nil {
		s.recordUpstreamFailure(readErr)
		return nil, readErr
	}
	res.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	if res.StatusCode >= 500 {
		err := fmt.Errorf("upstream returned HTTP %d", res.StatusCode)
		s.recordUpstreamFailure(err)
		return res, nil
	}
	s.recordUpstreamSuccess()
	return res, nil
}

// refreshPrefixFromUpstream revalidates one prefix with a strong ETag.
func (s *Server) refreshPrefixFromUpstream(endpoint, prefix4 string) (*store.Snapshot, string, error) {
	key := endpoint + ":" + prefix4
	s.prefixMu.Lock()
	if existing := s.prefixFlights[key]; existing != nil {
		s.prefixMu.Unlock()
		<-existing.done
		return existing.snap, existing.source, existing.err
	}
	call := &prefixCall{done: make(chan struct{})}
	s.prefixFlights[key] = call
	s.prefixMu.Unlock()

	func() {
		defer func() {
			close(call.done)
			s.prefixMu.Lock()
			delete(s.prefixFlights, key)
			s.prefixMu.Unlock()
		}()
		existing, err := s.db.GetPrefixSnapshot(endpoint, prefix4)
		if err != nil {
			call.err = err
			return
		}
		headers := map[string]string{"Accept": "application/json"}
		if existing != nil {
			if strong := store.NormalizeStrongEtag(existing.Etag); strong != "" {
				headers["If-None-Match"] = strong
			}
		}
		res, err := s.fetchFromUpstream(context.Background(), http.MethodGet,
			fmt.Sprintf("/api/%s/%s", endpoint, prefix4), headers, nil)
		if err != nil {
			call.err = err
			return
		}
		defer res.Body.Close()

		now := store.Now()
		etag := store.NormalizeStrongEtag(res.Header.Get("ETag"))
		switch {
		case res.StatusCode == http.StatusNotModified && existing != nil:
			if err := s.db.TouchPrefixSnapshot(endpoint, prefix4, etag, now); err != nil {
				call.err = err
				return
			}
			snap, err := s.db.GetPrefixSnapshot(endpoint, prefix4)
			call.snap, call.source, call.err = snap, "upstream-304", err
		case res.StatusCode == http.StatusNotFound:
			if _, err := s.db.PutPrefixSnapshot(endpoint, prefix4, []any{}, etag, now); err != nil {
				call.err = err
				return
			}
			snap, err := s.db.GetPrefixSnapshot(endpoint, prefix4)
			call.snap, call.source, call.err = snap, "upstream-live", err
		case res.StatusCode < 200 || res.StatusCode >= 300:
			call.err = fmt.Errorf("upstream %s/%s HTTP %d", endpoint, prefix4, res.StatusCode)
		default:
			text, err := io.ReadAll(res.Body)
			if err != nil {
				call.err = err
				return
			}
			if _, err := s.db.PutPrefixSnapshot(endpoint, prefix4, string(text), etag, now); err != nil {
				call.err = err
				return
			}
			snap, err := s.db.GetPrefixSnapshot(endpoint, prefix4)
			call.snap, call.source, call.err = snap, "upstream-live", err
		}
	}()
	return call.snap, call.source, call.err
}

type prefixResult struct {
	Snapshot *store.Snapshot
	Source   string
}

func (s *Server) resolvePrefixSnapshot(endpoint, prefix4 string, skipCache bool) prefixResult {
	existing, err := s.db.GetPrefixSnapshot(endpoint, prefix4)
	if err != nil {
		s.logger.Warn("[db] prefix snapshot read failed", "endpoint", endpoint, "prefix", prefix4, "err", err)
		existing = nil
	}
	fallback := func() prefixResult {
		if existing != nil {
			return prefixResult{Snapshot: existing, Source: "local-sqlite"}
		}
		return prefixResult{Snapshot: &store.Snapshot{Items: []any{}}, Source: "local-survival"}
	}

	if skipCache && !s.isUpstreamBlocked() {
		if snap, source, err := s.refreshPrefixFromUpstream(endpoint, prefix4); err == nil {
			return prefixResult{Snapshot: snap, Source: source}
		} else {
			s.logger.Debug("[prefix] upstream refresh failed", "endpoint", endpoint, "prefix", prefix4, "err", err)
		}
		return fallback()
	}
	if s.serveStrategy == "upstream-first" && !s.isUpstreamBlocked() {
		if snap, source, err := s.refreshPrefixFromUpstream(endpoint, prefix4); err == nil {
			return prefixResult{Snapshot: snap, Source: source}
		} else {
			s.logger.Debug("[prefix] upstream refresh failed", "endpoint", endpoint, "prefix", prefix4, "err", err)
		}
		return fallback()
	}
	if existing != nil {
		if time.Since(time.UnixMilli(existing.UpdatedAt)) > s.cfg.CacheTTL {
			s.scheduleBackgroundRefresh(endpoint, prefix4)
		}
		return prefixResult{Snapshot: existing, Source: "local-sqlite"}
	}
	if !s.isUpstreamBlocked() {
		if snap, source, err := s.refreshPrefixFromUpstream(endpoint, prefix4); err == nil {
			return prefixResult{Snapshot: snap, Source: source}
		} else {
			s.logger.Debug("[prefix] upstream refresh failed", "endpoint", endpoint, "prefix", prefix4, "err", err)
		}
	}
	return prefixResult{Snapshot: &store.Snapshot{Items: []any{}}, Source: "local-survival"}
}

func (s *Server) scheduleBackgroundRefresh(endpoint, prefix4 string) {
	if s.isUpstreamBlocked() {
		return
	}
	key := endpoint + ":" + prefix4
	s.swrMu.Lock()
	if _, exists := s.swrKeys[key]; exists || len(s.swrKeys) >= maxInflightSWR {
		s.swrMu.Unlock()
		return
	}
	s.swrKeys[key] = struct{}{}
	s.swrMu.Unlock()
	go func() {
		defer func() {
			s.swrMu.Lock()
			delete(s.swrKeys, key)
			s.swrMu.Unlock()
		}()
		_, _, _ = s.refreshPrefixFromUpstream(endpoint, prefix4)
	}()
}

func (s *Server) statusPayload() map[string]any {
	stats, err := s.db.Stats()
	if err != nil {
		s.logger.Warn("[db] stats failed", "err", err)
	}
	worker := s.sync.Status()
	skipCount := stats.Endpoints["skipSegments"].Prefixes
	coverage := float64(skipCount) / 65536 * 100

	breaker := s.breakerSnapshot()
	var lastError any
	if breaker.LastError != "" {
		lastError = breaker.LastError
	}
	breakerMap := map[string]any{
		"consecutiveFailures": breaker.ConsecutiveFailures,
		"openUntil":           breaker.OpenUntil,
		"backoffLevel":        breaker.BackoffLevel,
		"lastOkAt":            breaker.LastOkAt,
		"lastError":           lastError,
	}

	metaNumber := func(key string) any {
		raw := stats.Meta[key]
		if raw == "" {
			return nil
		}
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return nil
		}
		return value
	}
	metaCount := func(key string) int64 {
		value, _ := strconv.ParseInt(stats.Meta[key], 10, 64)
		return value
	}

	var upstreamPrimary any
	if s.upstreamPrimary != "" {
		upstreamPrimary = s.upstreamPrimary
	}
	return map[string]any{
		"uptime":             time.Since(s.startTime).Seconds(),
		"role":               "mirror",
		"db":                 47,
		"startTime":          s.startTime.UnixMilli(),
		"loadavg":            loadAvg5And15(),
		"hostname":           hostname(),
		"upstreamConfigured": s.hasUpstream,
		"upstreamPrimary":    upstreamPrimary,
		"upstreamHealthy":    s.isUpstreamHealthy(),
		"survivalMode":       s.isSurvivalMode(),
		"serveStrategy":      s.serveStrategy,
		"survivalWrites":     s.cfg.SurvivalWrites,
		"circuitBreaker":     breakerMap,
		"sync": map[string]any{
			"mode":                    worker.Mode,
			"skipSegmentsSynced":      skipCount,
			"skipSegmentsTotal":       65536,
			"skipSegmentsCoveragePct": round2(coverage),
			"videoLabelsSynced":       stats.Endpoints["videoLabels"].Prefixes,
			"lockCategoriesSynced":    stats.Endpoints["lockCategories"].Prefixes,
			"portVideoSynced":         stats.Endpoints["portVideo"].Prefixes,
			"sync200Count":            metaCount("sync_200_count"),
			"sync304Count":            metaCount("sync_304_count"),
			"lastFullSyncAt":          metaNumber("last_full_sync_at"),
			"lastDumpSyncAt":          metaNumber("last_dump_sync_at"),
			"worker": map[string]any{
				"running":           worker.Running,
				"mode":              worker.Mode,
				"currentEndpoint":   nilIfEmpty(worker.CurrentEndpoint),
				"currentIndex":      worker.CurrentIndex,
				"passesCompleted":   worker.PassesCompleted,
				"pausedReason":      nilIfEmpty(worker.PausedReason),
				"consecutiveErrors": worker.ConsecutiveErrors,
				"dumpUrlConfigured": worker.DumpURLConfigured,
				"ratePerSec":        worker.RatePerSec,
				"concurrency":       worker.Concurrency,
				"intervalHours":     worker.IntervalHours,
				"syncSupplementary": worker.SyncSupplementary,
			},
		},
		"localSegments": stats.LocalSegments,
		"kvEntries":     stats.KVEntries,
		"memoryRssMB":   round2(float64(rssBytes()) / (1024 * 1024)),
		"dbSizeMB":      round2(float64(stats.DBBytes) / (1024 * 1024)),
		"walSizeMB":     round2(float64(stats.WALBytes) / (1024 * 1024)),
	}
}

func nilIfEmpty(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func round2(value float64) float64 {
	return math.Round(value*100) / 100
}
