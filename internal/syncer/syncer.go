// Package syncer keeps the local SQLite mirror fresh from an upstream server.
//
// Two strategies are supported: a single conditional GET of an upstream
// database.zip (SYNC_MODE=dump), and a rate-limited prefix crawl
// (SYNC_MODE=once or a manual --start/--end pass). On-demand read-through in
// the API server is the default and never scans all 65,536 prefixes.
package syncer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wufeng5702/bsb-mirror/internal/importer"
	"github.com/wufeng5702/bsb-mirror/internal/store"
)

const (
	// TotalPrefixes is the size of the 4-hex-character k-anonymity space.
	TotalPrefixes = 0x10000
)

var validModes = map[string]bool{"on-demand": true, "off": true, "dump": true, "once": true}

var kvSyncPaths = []string{
	"/api/overview",
	"/api/communityStats",
	"/api/leaderboard",
	"/api/contentLabels/categories",
}

// Config configures a Syncer. Zero values get sensible defaults.
type Config struct {
	DB                *store.DB
	UpstreamOrigin    string
	Mode              string
	DumpURL           string
	RatePerSec        float64
	Concurrency       int
	IntervalHours     float64
	SyncSupplementary bool
	MinFreeDiskMB     float64
	RequestTimeout    time.Duration
	DumpTimeout       time.Duration
	HTTPClient        *http.Client
	IsUpstreamBlocked func() bool
	OnUpstreamSuccess func()
	OnUpstreamFailure func(error)
	Logger            *slog.Logger
}

// State is the mutable progress shown by /api/status.
type State struct {
	Running           bool   `json:"running"`
	Mode              string `json:"mode"`
	CurrentEndpoint   string `json:"currentEndpoint"`
	CurrentIndex      int    `json:"currentIndex"`
	PassesCompleted   int    `json:"passesCompleted"`
	PausedReason      string `json:"pausedReason"`
	ConsecutiveErrors int    `json:"consecutiveErrors"`
}

// Status is State plus the effective configuration.
type Status struct {
	State
	DumpURLConfigured bool    `json:"dumpUrlConfigured"`
	RatePerSec        float64 `json:"ratePerSec"`
	Concurrency       int     `json:"concurrency"`
	IntervalHours     float64 `json:"intervalHours"`
	SyncSupplementary bool    `json:"syncSupplementary"`
}

// Syncer performs background and manual synchronisation.
type Syncer struct {
	cfg   Config
	state State
	mu    sync.Mutex

	loopCancel context.CancelFunc
	loopWG     sync.WaitGroup
}

// New normalizes cfg and returns a Syncer.
func New(cfg Config) *Syncer {
	cfg.UpstreamOrigin = strings.TrimRight(strings.TrimSpace(cfg.UpstreamOrigin), "/")
	cfg.DumpURL = strings.TrimSpace(cfg.DumpURL)
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if !validModes[mode] {
		if cfg.DumpURL != "" {
			mode = "dump"
		} else {
			mode = "on-demand"
		}
	}
	cfg.Mode = mode
	if cfg.RatePerSec <= 0 {
		cfg.RatePerSec = 2
	}
	if cfg.RatePerSec < 0.5 {
		cfg.RatePerSec = 0.5
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.Concurrency > 8 {
		cfg.Concurrency = 8
	}
	if cfg.IntervalHours <= 0 {
		cfg.IntervalHours = 24
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 8 * time.Second
	}
	if cfg.DumpTimeout <= 0 {
		cfg.DumpTimeout = 120 * time.Second
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{}
	}
	if cfg.IsUpstreamBlocked == nil {
		cfg.IsUpstreamBlocked = func() bool { return false }
	}
	if cfg.OnUpstreamSuccess == nil {
		cfg.OnUpstreamSuccess = func() {}
	}
	if cfg.OnUpstreamFailure == nil {
		cfg.OnUpstreamFailure = func(error) {}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Syncer{cfg: cfg, state: State{Mode: mode}}
}

// Status returns a snapshot of the current state.
func (s *Syncer) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Status{
		State:             s.state,
		DumpURLConfigured: s.cfg.DumpURL != "",
		RatePerSec:        s.cfg.RatePerSec,
		Concurrency:       s.cfg.Concurrency,
		IntervalHours:     s.cfg.IntervalHours,
		SyncSupplementary: s.cfg.SyncSupplementary,
	}
}

func (s *Syncer) setState(fn func(*State)) {
	s.mu.Lock()
	fn(&s.state)
	s.mu.Unlock()
}

// Start launches the configured background loop. It is a no-op in
// on-demand/off mode.
func (s *Syncer) Start(parent context.Context) {
	if s.cfg.Mode == "off" || s.cfg.Mode == "on-demand" {
		s.cfg.Logger.Info("[sync] periodic prefix crawl disabled; using on-demand read-through + SWR caching",
			"mode", s.cfg.Mode)
		return
	}
	s.mu.Lock()
	if s.loopCancel != nil {
		s.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	s.loopCancel = cancel
	s.loopWG.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.loopWG.Done()
		switch s.cfg.Mode {
		case "dump":
			if !isHTTPURL(s.cfg.DumpURL) {
				s.cfg.Logger.Warn("[sync] SYNC_MODE=dump requested without a valid SYNC_DUMP_URL; dump sync disabled")
				return
			}
			for {
				if _, err := s.SyncDump(ctx); err != nil {
					s.cfg.Logger.Error("[sync] dump sync error", "err", err)
				}
				if !sleepCtx(ctx, time.Duration(s.cfg.IntervalHours*float64(time.Hour))) {
					return
				}
			}
		case "once":
			if s.cfg.UpstreamOrigin == "" {
				s.cfg.Logger.Info("[sync] upstream is empty; one-time prefix seed skipped")
				return
			}
			if s.cfg.DB.GetMeta("last_full_sync_at", "") != "" {
				s.cfg.Logger.Info("[sync] initial prefix seed already completed; skipping")
				return
			}
			if err := s.RunPass(ctx, RunOptions{ResumeFromMeta: true}); err != nil && !errors.Is(err, context.Canceled) {
				s.cfg.Logger.Error("[sync] one-time sync error", "err", err)
			}
		}
	}()
}

// Stop cancels the background loop and waits for it.
func (s *Syncer) Stop() {
	s.mu.Lock()
	cancel := s.loopCancel
	s.loopCancel = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.loopWG.Wait()
}

// RunOptions selects the endpoints and prefix range of a manual pass.
type RunOptions struct {
	Endpoints      []string
	StartIndex     int
	EndIndex       int
	ResumeFromMeta bool
	ExplicitRange  bool
}

// RunPass performs one prefix pass (and refreshes the KV endpoints first).
func (s *Syncer) RunPass(ctx context.Context, opts RunOptions) error {
	if s.cfg.UpstreamOrigin == "" {
		return errors.New("UPSTREAM_PRIMARY is not configured")
	}
	if opts.EndIndex == 0 && opts.StartIndex == 0 && !opts.ExplicitRange {
		opts.EndIndex = TotalPrefixes - 1
	}
	endpoints := opts.Endpoints
	if len(endpoints) == 0 {
		endpoints = []string{"skipSegments"}
		if s.cfg.SyncSupplementary {
			endpoints = []string{"skipSegments", "videoLabels", "lockCategories", "portVideo"}
		}
	}

	s.setState(func(state *State) { state.Running = true })
	defer s.setState(func(state *State) { state.Running = false; state.CurrentEndpoint = "" })

	if err := s.SyncKVEndpoints(ctx); err != nil {
		return err
	}
	for _, endpoint := range endpoints {
		if ctx.Err() != nil {
			break
		}
		if err := s.syncEndpointRange(ctx, endpoint, opts.StartIndex, opts.EndIndex, opts.ResumeFromMeta); err != nil {
			return err
		}
	}
	if ctx.Err() == nil {
		s.setState(func(state *State) { state.PassesCompleted++ })
		if err := s.cfg.DB.SetMeta("last_full_sync_at", strconv.FormatInt(store.Now(), 10)); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func prefixName(index int) string {
	return fmt.Sprintf("%04x", index)
}

func parseHexPrefix(raw string, fallback int) int {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(raw, 16, 64)
	if err != nil || parsed < 0 || parsed >= TotalPrefixes {
		return fallback
	}
	return int(parsed)
}

// ParseHexPrefix is the exported form used by the CLI.
func ParseHexPrefix(raw string, fallback int) int { return parseHexPrefix(raw, fallback) }

// PrefixName formats a prefix index as 4 lowercase hex characters.
func PrefixName(index int) string { return prefixName(index) }

func (s *Syncer) syncEndpointRange(ctx context.Context, endpoint string, startIdx, endIdx int, resume bool) error {
	cursorKey := "sync_cursor_" + endpoint
	start := startIdx
	if resume {
		if saved, err := strconv.Atoi(s.cfg.DB.GetMeta(cursorKey, "0")); err == nil && saved >= startIdx && saved <= endIdx {
			start = saved
		}
	}
	s.setState(func(state *State) {
		state.CurrentEndpoint = endpoint
		state.CurrentIndex = start
	})

	interval := time.Second / time.Duration(s.cfg.RatePerSec)
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	limiter := time.NewTicker(interval)
	defer limiter.Stop()

	var mu sync.Mutex
	cursor := start
	var completed int

	worker := func() {
		for {
			mu.Lock()
			index := cursor
			if index > endIdx || ctx.Err() != nil {
				mu.Unlock()
				return
			}
			cursor++
			mu.Unlock()

			select {
			case <-ctx.Done():
				return
			case <-limiter.C:
			}

			prefix := prefixName(index)
			for attempt := 1; ; attempt++ {
				if ctx.Err() != nil {
					return
				}
				if err := s.SyncPrefix(ctx, endpoint, prefix); err == nil {
					s.setState(func(state *State) { state.ConsecutiveErrors = 0 })
					break
				} else {
					s.setState(func(state *State) { state.ConsecutiveErrors++ })
					s.cfg.OnUpstreamFailure(err)
					if s.cfg.IsUpstreamBlocked() || attempt >= 5 {
						if attempt >= 5 {
							s.cfg.Logger.Warn("[sync] giving up prefix after retries",
								"endpoint", endpoint, "prefix", prefix, "attempts", attempt, "err", err)
						}
						break
					}
					backoff := 2 * time.Second * time.Duration(1<<(attempt-1))
					if backoff > time.Minute {
						backoff = time.Minute
					}
					if !sleepCtx(ctx, backoff) {
						return
					}
				}
			}

			mu.Lock()
			completed++
			count := completed
			s.setState(func(state *State) { state.CurrentIndex = index })
			mu.Unlock()

			if count%64 == 0 {
				_ = s.cfg.DB.SetMeta(cursorKey, strconv.Itoa(minInt(endIdx+1, index+1)))
			}
			if count%256 == 0 {
				if free := availableDiskMB(s.cfg.DB.Dir()); free < s.cfg.MinFreeDiskMB {
					s.waitIfPaused(ctx)
				}
			}
			if count%2048 == 0 {
				_ = s.cfg.DB.Checkpoint()
			}
		}
	}

	var wg sync.WaitGroup
	for i := 0; i < s.cfg.Concurrency; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); worker() }()
	}
	wg.Wait()

	mu.Lock()
	finalCursor := cursor
	mu.Unlock()

	if ctx.Err() == nil && finalCursor > endIdx {
		_ = s.cfg.DB.SetMeta(cursorKey, "0")
		_ = s.cfg.DB.SetMeta("last_sync_"+endpoint, strconv.FormatInt(store.Now(), 10))
		return s.cfg.DB.Checkpoint()
	}
	return s.cfg.DB.SetMeta(cursorKey, strconv.Itoa(minInt(endIdx+1, finalCursor)))
}

func (s *Syncer) waitIfPaused(ctx context.Context) {
	for ctx.Err() == nil {
		if s.cfg.IsUpstreamBlocked() {
			s.setState(func(state *State) { state.PausedReason = "upstream_circuit_open" })
			if !sleepCtx(ctx, 15*time.Second) {
				return
			}
			continue
		}
		if free := availableDiskMB(s.cfg.DB.Dir()); free < s.cfg.MinFreeDiskMB {
			s.setState(func(state *State) { state.PausedReason = fmt.Sprintf("low_disk_%dMB", int(free)) })
			s.cfg.Logger.Warn("[sync] low free disk space, pausing sync", "freeMB", int(free), "minMB", int(s.cfg.MinFreeDiskMB))
			if !sleepCtx(ctx, time.Minute) {
				return
			}
			continue
		}
		s.setState(func(state *State) { state.PausedReason = "" })
		return
	}
}

// SyncPrefix fetches one endpoint/prefix with a strong ETag revalidation.
func (s *Syncer) SyncPrefix(ctx context.Context, endpoint, prefix string) error {
	if s.cfg.UpstreamOrigin == "" {
		return errors.New("UPSTREAM_PRIMARY is not configured")
	}
	prefix = strings.ToLower(prefix)
	existing, err := s.cfg.DB.GetPrefixSnapshot(endpoint, prefix)
	if err != nil {
		return err
	}
	target := fmt.Sprintf("%s/api/%s/%s", s.cfg.UpstreamOrigin, endpoint, prefix)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "bsb-mirror-syncer/2.0")
	if existing != nil {
		if strong := store.NormalizeStrongEtag(existing.Etag); strong != "" {
			req.Header.Set("If-None-Match", strong)
		}
	}

	reqCtx, cancel := context.WithTimeout(ctx, s.cfg.RequestTimeout)
	defer cancel()
	req = req.WithContext(reqCtx)
	res, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	now := store.Now()
	etag := store.NormalizeStrongEtag(res.Header.Get("ETag"))
	switch {
	case res.StatusCode == http.StatusNotModified && existing != nil:
		if err := s.cfg.DB.TouchPrefixSnapshot(endpoint, prefix, etag, now); err != nil {
			return err
		}
		_, _ = s.cfg.DB.IncrementMeta("sync_304_count", 1)
		s.cfg.OnUpstreamSuccess()
		return nil
	case res.StatusCode == http.StatusNotModified:
		return fmt.Errorf("sync HTTP 304 without a cached snapshot for %s", target)
	case res.StatusCode == http.StatusNotFound:
		if _, err := s.cfg.DB.PutPrefixSnapshot(endpoint, prefix, []any{}, etag, now); err != nil {
			return err
		}
		_, _ = s.cfg.DB.IncrementMeta("sync_200_count", 1)
		s.cfg.OnUpstreamSuccess()
		return nil
	case res.StatusCode < 200 || res.StatusCode >= 300:
		return fmt.Errorf("sync HTTP %d for %s", res.StatusCode, target)
	}

	body, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if _, err := s.cfg.DB.PutPrefixSnapshot(endpoint, prefix, string(body), etag, now); err != nil {
		return err
	}
	_, _ = s.cfg.DB.IncrementMeta("sync_200_count", 1)
	s.cfg.OnUpstreamSuccess()
	return nil
}

// SyncKVEndpoints refreshes the small statistics endpoints in the KV cache.
func (s *Syncer) SyncKVEndpoints(ctx context.Context) error {
	if s.cfg.UpstreamOrigin == "" {
		return nil
	}
	for _, kvPath := range kvSyncPaths {
		if ctx.Err() != nil {
			return nil
		}
		if err := s.syncKVPath(ctx, kvPath); err != nil {
			s.cfg.OnUpstreamFailure(err)
		}
	}
	return nil
}

func (s *Syncer) syncKVPath(ctx context.Context, kvPath string) error {
	existing, err := s.cfg.DB.GetKVCache(kvPath)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.UpstreamOrigin+kvPath, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if existing != nil {
		if strong := store.NormalizeStrongEtag(existing.Etag); strong != "" {
			req.Header.Set("If-None-Match", strong)
		}
	}
	reqCtx, cancel := context.WithTimeout(ctx, s.cfg.RequestTimeout)
	defer cancel()
	res, err := s.cfg.HTTPClient.Do(req.WithContext(reqCtx))
	if err != nil {
		return err
	}
	defer res.Body.Close()

	if res.StatusCode == http.StatusNotModified && existing != nil {
		etag := store.NormalizeStrongEtag(res.Header.Get("ETag"))
		if etag == "" {
			etag = existing.Etag
		}
		if err := s.cfg.DB.PutKVCache(kvPath, existing.Status, existing.ContentType, existing.Body, etag, store.Now()); err != nil {
			return err
		}
		s.cfg.OnUpstreamSuccess()
		return nil
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("kv sync HTTP %d for %s", res.StatusCode, kvPath)
	}
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	contentType := res.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/json; charset=utf-8"
	}
	if err := s.cfg.DB.PutKVCache(kvPath, res.StatusCode, contentType, body, res.Header.Get("ETag"), store.Now()); err != nil {
		return err
	}
	s.cfg.OnUpstreamSuccess()
	return nil
}

// SyncDump downloads database.zip when it changed (conditional GET) and
// imports it. A 304 is a cheap no-op.
func (s *Syncer) SyncDump(ctx context.Context) (result string, err error) {
	if !isHTTPURL(s.cfg.DumpURL) {
		return "", errors.New("SYNC_DUMP_URL must start with http:// or https://")
	}
	if free := availableDiskMB(s.cfg.DB.Dir()); free < s.cfg.MinFreeDiskMB {
		s.setState(func(state *State) { state.PausedReason = fmt.Sprintf("low_disk_%dMB", int(free)) })
		s.cfg.Logger.Warn("[sync] low free disk space, skipping dump sync",
			"freeMB", int(free), "minMB", int(s.cfg.MinFreeDiskMB))
		return "skipped:low_disk", nil
	}

	s.setState(func(state *State) {
		state.Running = true
		state.CurrentEndpoint = "dump"
		state.PausedReason = ""
	})
	defer s.setState(func(state *State) { state.Running = false; state.CurrentEndpoint = "" })

	reqCtx, cancel := context.WithTimeout(ctx, s.cfg.DumpTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, s.cfg.DumpURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "bsb-mirror-syncer/2.0")
	if etag := store.NormalizeStrongEtag(s.cfg.DB.GetMeta("dump_etag", "")); etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	if lastModified := s.cfg.DB.GetMeta("dump_last_modified", ""); lastModified != "" {
		req.Header.Set("If-Modified-Since", lastModified)
	}

	sameOrigin := s.cfg.UpstreamOrigin != "" && strings.HasPrefix(s.cfg.DumpURL, s.cfg.UpstreamOrigin)
	res, err := s.cfg.HTTPClient.Do(req)
	if err != nil {
		if sameOrigin {
			s.cfg.OnUpstreamFailure(err)
		}
		return "", err
	}
	defer res.Body.Close()

	now := store.Now()
	etag := store.NormalizeStrongEtag(res.Header.Get("ETag"))
	lastModified := res.Header.Get("Last-Modified")
	if res.StatusCode == http.StatusNotModified {
		_ = s.cfg.DB.SetMeta("last_dump_check_at", strconv.FormatInt(now, 10))
		if etag != "" {
			_ = s.cfg.DB.SetMeta("dump_etag", etag)
		}
		if lastModified != "" {
			_ = s.cfg.DB.SetMeta("dump_last_modified", lastModified)
		}
		_, _ = s.cfg.DB.IncrementMeta("sync_304_count", 1)
		if sameOrigin {
			s.cfg.OnUpstreamSuccess()
		}
		return "304", nil
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		err := fmt.Errorf("dump sync HTTP %d for %s", res.StatusCode, s.cfg.DumpURL)
		if sameOrigin {
			s.cfg.OnUpstreamFailure(err)
		}
		return "", err
	}

	tmpDir, err := os.MkdirTemp("", "bsb-dump-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmpDir)
	zipPath := filepath.Join(tmpDir, "database.zip")
	file, err := os.Create(zipPath)
	if err != nil {
		return "", err
	}
	_, copyErr := io.Copy(file, res.Body)
	closeErr := file.Close()
	if copyErr != nil {
		return "", copyErr
	}
	if closeErr != nil {
		return "", closeErr
	}

	summary, err := importer.ImportPath(zipPath, s.cfg.DB)
	if err != nil {
		if sameOrigin {
			s.cfg.OnUpstreamFailure(err)
		}
		return "", err
	}
	_ = s.cfg.DB.SetMeta("last_dump_check_at", strconv.FormatInt(now, 10))
	_ = s.cfg.DB.SetMeta("last_dump_sync_at", strconv.FormatInt(now, 10))
	if etag != "" {
		_ = s.cfg.DB.SetMeta("dump_etag", etag)
	}
	if lastModified != "" {
		_ = s.cfg.DB.SetMeta("dump_last_modified", lastModified)
	}
	_, _ = s.cfg.DB.IncrementMeta("sync_200_count", 1)
	s.setState(func(state *State) { state.PassesCompleted++ })
	if sameOrigin {
		s.cfg.OnUpstreamSuccess()
	}
	s.cfg.Logger.Info("[sync] dump imported",
		"segments", summary.SegmentsImported, "videos", summary.VideosImported,
		"locks", summary.LocksImported)
	return "200", nil
}

func isHTTPURL(raw string) bool {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	return (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Host != ""
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
