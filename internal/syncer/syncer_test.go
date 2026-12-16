package syncer

import (
	"archive/zip"
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wufeng5702/bsb-mirror/internal/store"
)

func openTestDB(t *testing.T) *store.DB {
	t.Helper()
	db, err := store.Open(filepath.Join(t.TempDir(), "sync.sqlite"),
		store.ResolveTuning(func(string) string { return "" }))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestRunPassRequiresUpstream(t *testing.T) {
	db := openTestDB(t)
	s := New(Config{DB: db, Logger: discardLogger()})
	if err := s.RunPass(context.Background(), RunOptions{}); err == nil {
		t.Fatal("expected error without upstream")
	}
}

func TestSyncPrefixRevalidatesWithStrongEtag(t *testing.T) {
	var mu sync.Mutex
	var received []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/skipSegments/0000" {
			inm := r.Header.Get("If-None-Match")
			mu.Lock()
			received = append(received, inm)
			mu.Unlock()
			if inm == `"skipSegmentsHash;0000;YouTube;999;sig"` {
				w.Header().Set("ETag", `"skipSegmentsHash;0000;YouTube;999;sig"`)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("ETag", `W/"skipSegmentsHash;0000;YouTube;999;sig"`)
			_, _ = w.Write([]byte(`[{"videoID":"BV1000","segments":[]}]`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()

	db := openTestDB(t)
	s := New(Config{
		DB:             db,
		UpstreamOrigin: server.URL,
		RatePerSec:     100,
		Concurrency:    1,
		Logger:         discardLogger(),
	})
	opts := RunOptions{Endpoints: []string{"skipSegments"}, StartIndex: 0, EndIndex: 1, ExplicitRange: true}
	start := time.Now()
	if err := s.RunPass(context.Background(), opts); err != nil {
		t.Fatalf("first pass: %v", err)
	}
	t.Logf("first pass: %v", time.Since(start))
	start = time.Now()
	if err := s.RunPass(context.Background(), opts); err != nil {
		t.Fatalf("second pass: %v", err)
	}
	t.Logf("second pass: %v", time.Since(start))

	mu.Lock()
	defer mu.Unlock()
	if len(received) < 2 {
		t.Fatalf("received %d requests", len(received))
	}
	if received[0] != "" {
		t.Fatalf("first If-None-Match = %q, want empty", received[0])
	}
	if received[1] != `"skipSegmentsHash;0000;YouTube;999;sig"` {
		t.Fatalf("second If-None-Match = %q", received[1])
	}
	if got := db.GetMeta("sync_304_count", "0"); got != "1" {
		t.Fatalf("sync_304_count = %s", got)
	}
}

func TestSyncDumpConditional(t *testing.T) {
	var mu sync.Mutex
	var conditional []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/database.zip" {
			http.NotFound(w, r)
			return
		}
		inm := r.Header.Get("If-None-Match")
		mu.Lock()
		conditional = append(conditional, inm)
		mu.Unlock()
		if inm == `"dump-1"` {
			w.Header().Set("ETag", `"dump-1"`)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"dump-1"`)
		w.Header().Set("Content-Type", "application/zip")
		_, _ = w.Write(buildZip(t))
	}))
	defer server.Close()

	db := openTestDB(t)
	s := New(Config{
		DB:            db,
		DumpURL:       server.URL + "/database.zip",
		MinFreeDiskMB: 0,
		Logger:        discardLogger(),
	})
	first, err := s.SyncDump(context.Background())
	if err != nil {
		t.Fatalf("first dump: %v", err)
	}
	second, err := s.SyncDump(context.Background())
	if err != nil {
		t.Fatalf("second dump: %v", err)
	}
	if first != "200" || second != "304" {
		t.Fatalf("results = %q, %q", first, second)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(conditional) != 2 || conditional[0] != "" || conditional[1] != `"dump-1"` {
		t.Fatalf("conditional = %v", conditional)
	}
	if db.GetMeta("dump_etag", "") != `"dump-1"` {
		t.Fatalf("dump_etag = %q", db.GetMeta("dump_etag", ""))
	}
	if db.GetMeta("sync_200_count", "0") != "1" || db.GetMeta("sync_304_count", "0") != "1" {
		t.Fatalf("counters = %s / %s", db.GetMeta("sync_200_count", "0"), db.GetMeta("sync_304_count", "0"))
	}
	snap, err := db.GetPrefixSnapshot("skipSegments", store.VideoPrefix4("BV1DumpVideo"))
	if err != nil || snap == nil || len(snap.Items) != 1 {
		t.Fatalf("imported snapshot = %+v, %v", snap, err)
	}
}

func TestOnceModeSkipsAfterFullSync(t *testing.T) {
	db := openTestDB(t)
	if err := db.SetMeta("last_full_sync_at", "123"); err != nil {
		t.Fatal(err)
	}
	var calls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		_, _ = w.Write([]byte("[]"))
	}))
	defer server.Close()

	s := New(Config{
		DB:             db,
		UpstreamOrigin: server.URL,
		Mode:           "once",
		Logger:         discardLogger(),
	})
	s.Start(context.Background())
	s.Stop()
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("once mode fetched %d times after last_full_sync_at", got)
	}
}

func TestParseHexPrefix(t *testing.T) {
	if got := ParseHexPrefix("00ff", 0); got != 255 {
		t.Fatalf("got %d", got)
	}
	if got := ParseHexPrefix("zzzz", 7); got != 7 {
		t.Fatalf("invalid should fall back, got %d", got)
	}
	if got := ParseHexPrefix("", 9); got != 9 {
		t.Fatalf("empty should fall back, got %d", got)
	}
}

func buildZip(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	entry, err := zw.Create("database/sponsorTimes.csv")
	if err != nil {
		t.Fatal(err)
	}
	video := "BV1DumpVideo"
	line := "videoID,cid,startTime,endTime,votes,UUID,category,actionType,hidden,shadowHidden,hashedVideoID\n" +
		video + ",1,1,2,0," + repeat("a", 65) + ",sponsor,skip,0,0,\n"
	if _, err := entry.Write([]byte(line)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func repeat(value string, count int) string {
	out := ""
	for i := 0; i < count; i++ {
		out += value
	}
	return out
}
