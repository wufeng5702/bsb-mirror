// Command bsb-mirror is the standalone VPS mirror.
//
//	bsb-mirror serve                 # HTTP API (default)
//	bsb-mirror sync [...]            # dump or prefix synchronisation
//	bsb-mirror import <path> [--db]  # seed from database.zip or CSV directory
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/wufeng5702/bsb-mirror/internal/api"
	"github.com/wufeng5702/bsb-mirror/internal/importer"
	"github.com/wufeng5702/bsb-mirror/internal/store"
	"github.com/wufeng5702/bsb-mirror/internal/syncer"
)

// version and commit are overridden at release time with
// -ldflags "-X main.version=vX.Y.Z -X main.commit=<sha>".
var (
	version = "dev"
	commit  = "unknown"
)

func versionString() string {
	if commit == "" || commit == "unknown" {
		return version
	}
	return version + " (" + commit + ")"
}

func main() {
	command := "serve"
	args := os.Args[1:]
	if len(args) > 0 {
		command = args[0]
		args = args[1:]
	}
	switch command {
	case "serve":
		serve()
	case "sync":
		syncCommand(args)
	case "import":
		importCommand(args)
	case "version", "--version", "-v":
		fmt.Printf("bsb-mirror %s\n", versionString())
	case "help", "--help", "-h":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", command)
		usage()
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `Usage:
  bsb-mirror serve                    start the HTTP API (default)
  bsb-mirror sync [options]           synchronise from upstream
  bsb-mirror import <path> [--db X]   import database.zip or a CSV directory
  bsb-mirror version

Sync options:
  --db <path>          SQLite database (default $DATA_DIR/bsb-mirror.sqlite)
  --upstream <url>     upstream origin (default $UPSTREAM_PRIMARY)
  --dump-url <url>     database.zip URL (default $SYNC_DUMP_URL)
  --once               run one dump check instead of looping
  --full-crawl         allow scanning all 65,536 prefixes
  --endpoint <name>    only this endpoint (default skipSegments)
  --start <hex>        first prefix (default 0000)
  --end <hex>          last prefix (default ffff)
  --rate <n>           requests per second (default $SYNC_RATE_PER_SEC or 2)
  --concurrency <n>    parallel requests (default $SYNC_CONCURRENCY or 1)
  --supplementary      also sync videoLabels, lockCategories, portVideo
  --no-supplementary   only sync skipSegments
`)
}

func serve() {
	cfg := api.ConfigFromEnv()
	server, err := api.New(cfg)
	if err != nil {
		cfg.Logger.Error("[bsb-mirror] failed to open database", "err", err)
		os.Exit(1)
	}
	addr, err := server.Start()
	if err != nil {
		cfg.Logger.Error("[bsb-mirror] failed to start", "err", err)
		_ = server.Close()
		os.Exit(1)
	}
	cfg.Logger.Info("[bsb-mirror] listening",
		"addr", "http://"+formatAddr(addr), "db", server.DB().Path())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	cfg.Logger.Info("[bsb-mirror] shutting down")
	if err := server.Close(); err != nil {
		cfg.Logger.Error("[bsb-mirror] shutdown error", "err", err)
	}
}

func formatAddr(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}

type syncFlags struct {
	dbPath           string
	upstream         string
	dumpURL          string
	once             bool
	fullCrawl        bool
	hasExplicitRange bool
	endpoint         string
	start            string
	end              string
	rate             float64
	concurrency      int
	supplementary    bool
}

func parseSyncFlags(args []string) syncFlags {
	flags := syncFlags{
		dbPath:        defaultDBPath(),
		upstream:      strings.TrimSpace(os.Getenv("UPSTREAM_PRIMARY")),
		dumpURL:       strings.TrimSpace(os.Getenv("SYNC_DUMP_URL")),
		start:         "0000",
		end:           "ffff",
		rate:          envFloat("SYNC_RATE_PER_SEC", 2),
		concurrency:   int(envFloat("SYNC_CONCURRENCY", 1)),
		supplementary: strings.EqualFold(os.Getenv("SYNC_SUPPLEMENTARY"), "true"),
	}
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--once":
			flags.once = true
		case "--full-crawl":
			flags.fullCrawl = true
		case "--db":
			i++
			flags.dbPath = args[i]
		case "--upstream":
			i++
			flags.upstream = args[i]
		case "--dump-url":
			i++
			flags.dumpURL = args[i]
		case "--endpoint":
			i++
			flags.endpoint = args[i]
		case "--start":
			i++
			flags.start, flags.hasExplicitRange = args[i], true
		case "--end":
			i++
			flags.end, flags.hasExplicitRange = args[i], true
		case "--rate":
			i++
			flags.rate = parseFloat(args[i], flags.rate)
		case "--concurrency":
			i++
			flags.concurrency = int(parseFloat(args[i], float64(flags.concurrency)))
		case "--supplementary":
			flags.supplementary = true
		case "--no-supplementary":
			flags.supplementary = false
		}
	}
	return flags
}

func syncCommand(args []string) {
	flags := parseSyncFlags(args)
	logger := api.NewLogger(os.Getenv("LOG_LEVEL"), os.Stderr)
	hasDump := strings.TrimSpace(flags.dumpURL) != ""
	hasUpstream := strings.TrimSpace(flags.upstream) != ""
	useDump := hasDump && !flags.fullCrawl && !flags.hasExplicitRange

	// Validate before opening (and creating) the database.
	if !useDump {
		if !hasUpstream {
			fmt.Fprintln(os.Stderr, "Error: UPSTREAM_PRIMARY or SYNC_DUMP_URL (--dump-url) is required. Configure it in config.env or pass --dump-url <url> / --upstream <url>.")
			os.Exit(1)
		}
		if !flags.hasExplicitRange && !flags.fullCrawl {
			fmt.Fprint(os.Stderr, "Error: Refusing to scan all 65,536 prefixes automatically (heavy upstream load).\n"+
				"Recommended alternatives:\n"+
				"  - Offline seed from archive: bsb-mirror import /path/to/database.zip\n"+
				"  - Single-file dump sync:     bsb-mirror sync --dump-url https://example.com/database.zip\n"+
				"  - Targeted prefix range:     bsb-mirror sync --start 0000 --end 00ff\n"+
				"  - Explicit one-time crawl:   bsb-mirror sync --full-crawl\n")
			os.Exit(1)
		}
	}

	db, err := store.Open(flags.dbPath, store.EnvTuning())
	if err != nil {
		logger.Error("[sync] failed to open database", "err", err)
		os.Exit(1)
	}
	defer db.Close()

	cfg := syncer.Config{
		DB:                db,
		UpstreamOrigin:    flags.upstream,
		DumpURL:           flags.dumpURL,
		RatePerSec:        flags.rate,
		Concurrency:       flags.concurrency,
		SyncSupplementary: flags.supplementary,
		MinFreeDiskMB:     envFloat("MIN_FREE_DISK_MB", 512),
		Logger:            logger,
	}

	if useDump {
		cfg.Mode = "dump"
		s := syncer.New(cfg)
		if flags.once {
			result, err := s.SyncDump(context.Background())
			if err != nil {
				logger.Error("[sync] dump sync failed", "err", err)
				os.Exit(1)
			}
			fmt.Printf("[sync] Dump sync complete: %s\n", result)
			return
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		fmt.Printf("[sync] Starting periodic dump sync dumpUrl=%s db=%s\n", flags.dumpURL, db.Path())
		s.Start(ctx)
		<-ctx.Done()
		s.Stop()
		return
	}

	cfg.Mode = "once"
	s := syncer.New(cfg)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startIndex := syncer.ParseHexPrefix(flags.start, 0)
	endIndex := syncer.ParseHexPrefix(flags.end, syncer.TotalPrefixes-1)
	var endpoints []string
	if flags.endpoint != "" {
		endpoints = []string{flags.endpoint}
	}
	fmt.Printf("[sync] Starting one-time prefix pass upstream=%s db=%s range=%s-%s rate=%g/s\n",
		flags.upstream, db.Path(), syncer.PrefixName(startIndex), syncer.PrefixName(endIndex), flags.rate)
	if err := s.RunPass(ctx, syncer.RunOptions{
		Endpoints:     endpoints,
		StartIndex:    startIndex,
		EndIndex:      endIndex,
		ExplicitRange: true,
	}); err != nil && err != context.Canceled {
		logger.Error("[sync] prefix pass failed", "err", err)
		os.Exit(1)
	}
	stats, err := db.Stats()
	if err != nil {
		logger.Error("[sync] stats failed", "err", err)
		os.Exit(1)
	}
	encoded, _ := json.Marshal(stats.Endpoints)
	fmt.Printf("[sync] Complete: %s\n", encoded)
}

func importCommand(args []string) {
	dbPath := defaultDBPath()
	inputPath := ""
	for i := 0; i < len(args); i++ {
		if args[i] == "--db" {
			i++
			if i < len(args) {
				dbPath = args[i]
			}
		} else if !strings.HasPrefix(args[i], "-") && inputPath == "" {
			inputPath = args[i]
		}
	}
	if inputPath == "" {
		fmt.Fprintln(os.Stderr, "Usage: bsb-mirror import <dir-or-database.zip> [--db ./data/bsb-mirror.sqlite]")
		os.Exit(1)
	}
	logger := api.NewLogger(os.Getenv("LOG_LEVEL"), os.Stderr)
	db, err := store.Open(dbPath, store.EnvTuning())
	if err != nil {
		logger.Error("[import] failed to open database", "err", err)
		os.Exit(1)
	}
	defer db.Close()

	summary, err := importer.ImportPath(inputPath, db)
	if err != nil {
		logger.Error("[import] failed", "err", err)
		os.Exit(1)
	}
	stats, err := db.Stats()
	if err != nil {
		logger.Error("[import] stats failed", "err", err)
		os.Exit(1)
	}
	output := map[string]any{"ok": true}
	raw, _ := json.Marshal(summary)
	var fields map[string]any
	_ = json.Unmarshal(raw, &fields)
	for key, value := range fields {
		output[key] = value
	}
	output["dbBytes"] = stats.DBBytes
	encoded, _ := json.MarshalIndent(output, "", "  ")
	fmt.Println(string(encoded))
}

func defaultDBPath() string {
	dataDir := strings.TrimSpace(os.Getenv("DATA_DIR"))
	if dataDir == "" {
		dataDir = "./data"
	}
	return filepath.Join(dataDir, "bsb-mirror.sqlite")
}

func envFloat(name string, fallback float64) float64 {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return fallback
	}
	return value
}

func parseFloat(raw string, fallback float64) float64 {
	value, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil {
		return fallback
	}
	return value
}
