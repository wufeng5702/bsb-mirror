package store

import (
	"path/filepath"
	"testing"
)

func openTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "test.sqlite"), ResolveTuning(func(string) string { return "" }))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestResolveTuning(t *testing.T) {
	env := func(values map[string]string) func(string) string {
		return func(key string) string { return values[key] }
	}
	defaults := ResolveTuning(env(nil))
	if defaults.CacheSizeKB != 8000 || defaults.Synchronous != "NORMAL" ||
		defaults.WALAutocheckpoint != 500 || defaults.BusyTimeoutMs != 5000 {
		t.Fatalf("defaults = %+v", defaults)
	}
	overridden := ResolveTuning(env(map[string]string{
		"SQLITE_CACHE_SIZE_KB":      "4000",
		"SQLITE_SYNCHRONOUS":        "full",
		"SQLITE_WAL_AUTOCHECKPOINT": "1000",
		"SQLITE_BUSY_TIMEOUT_MS":    "2000",
	}))
	if overridden.CacheSizeKB != 4000 || overridden.Synchronous != "FULL" ||
		overridden.WALAutocheckpoint != 1000 || overridden.BusyTimeoutMs != 2000 {
		t.Fatalf("overridden = %+v", overridden)
	}
	// Invalid or injected values never reach the PRAGMA statements.
	bad := ResolveTuning(env(map[string]string{
		"SQLITE_CACHE_SIZE_KB":      "8000; DROP TABLE x",
		"SQLITE_SYNCHRONOUS":        "NORMAL; PRAGMA x",
		"SQLITE_WAL_AUTOCHECKPOINT": "1",
		"SQLITE_BUSY_TIMEOUT_MS":    "abc",
	}))
	if bad.CacheSizeKB != 8000 || bad.Synchronous != "NORMAL" ||
		bad.WALAutocheckpoint != 100 || bad.BusyTimeoutMs != 5000 {
		t.Fatalf("bad = %+v", bad)
	}
}

func TestSnapshotRoundTripAndWeakEtag(t *testing.T) {
	db := openTestDB(t)
	raw := `[{"videoID":"BV1xx","segments":[{"UUID":"abc","votes":1}]}]`
	if _, err := db.PutPrefixSnapshot("skipSegments", "ABCD", raw, `W/"etag-1"`, 1000); err != nil {
		t.Fatalf("put: %v", err)
	}
	snap, err := db.GetPrefixSnapshot("skipSegments", "abcd")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if snap == nil {
		t.Fatal("expected snapshot")
	}
	if snap.Etag != `"etag-1"` {
		t.Fatalf("etag = %q, want strong etag", snap.Etag)
	}
	if snap.ItemCount != 1 || len(snap.Items) != 1 {
		t.Fatalf("item count = %d, items = %d", snap.ItemCount, len(snap.Items))
	}
	if err := db.TouchPrefixSnapshot("skipSegments", "abcd", "", 2000); err != nil {
		t.Fatalf("touch: %v", err)
	}
	snap, _ = db.GetPrefixSnapshot("skipSegments", "abcd")
	if snap.UpdatedAt != 2000 || snap.Etag != `"etag-1"` {
		t.Fatalf("after touch: %+v", snap)
	}

	empty, err := db.PutPrefixSnapshot("skipSegments", "0000", "[]", "", 3000)
	if err != nil {
		t.Fatalf("put empty: %v", err)
	}
	if empty.ItemCount != 0 {
		t.Fatalf("empty item count = %d", empty.ItemCount)
	}
	snap, _ = db.GetPrefixSnapshot("skipSegments", "0000")
	if snap == nil || len(snap.Items) != 0 {
		t.Fatalf("empty snapshot = %+v", snap)
	}
}

func putKV(t *testing.T, db *DB, key string, at int64) {
	t.Helper()
	if err := db.PutKVCache(key, 200, "application/json", []byte("{}"), "", at); err != nil {
		t.Fatalf("put kv %s: %v", key, err)
	}
}

func TestKVPrunePerPath(t *testing.T) {
	db := openTestDB(t)
	for i := 0; i < 5; i++ {
		putKV(t, db, "/api/x?n="+itoa(i), 1000)
	}
	putKV(t, db, "/api/x", 1)
	for i := 0; i < 5; i++ {
		putKV(t, db, "/api/x/list?n="+itoa(i), int64(i))
	}

	removed, err := db.PruneKVPath("/api/x", 2)
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if removed != 3 {
		t.Fatalf("removed = %d, want 3", removed)
	}
	for _, key := range []string{"/api/x?n=4", "/api/x?n=3", "/api/x"} {
		if entry, _ := db.GetKVCache(key); entry == nil {
			t.Fatalf("%s should survive", key)
		}
	}
	if entry, _ := db.GetKVCache("/api/x?n=2"); entry != nil {
		t.Fatal("/api/x?n=2 should be evicted")
	}
	if entry, _ := db.GetKVCache("/api/x/list?n=0"); entry == nil {
		t.Fatal("neighbouring path must not be touched")
	}

	stats, err := db.Stats()
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.KVEntries != 8 {
		t.Fatalf("kv entries = %d, want 8", stats.KVEntries)
	}
	if removed, _ := db.PruneKVPath("/api/x", 2); removed != 0 {
		t.Fatalf("second prune removed = %d", removed)
	}
}

func TestPlanAndRunKVPrune(t *testing.T) {
	db := openTestDB(t)
	for i := 0; i < 12; i++ {
		putKV(t, db, "/api/x?n="+itoa(i), int64(i))
	}
	planned, err := db.PlanKVPrune(2, nil)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if planned != 10 {
		t.Fatalf("planned = %d, want 10", planned)
	}
	// A row refreshed after planning must survive.
	putKV(t, db, "/api/x?n=0", 100)

	total := int64(0)
	batches := 0
	for {
		removed, done, err := db.RunKVPrunePlan(4)
		if err != nil {
			t.Fatalf("run plan: %v", err)
		}
		total += removed
		batches++
		if done {
			break
		}
	}
	if batches != 3 || total != 9 {
		t.Fatalf("batches = %d, total = %d, want 3 and 9", batches, total)
	}
	for _, key := range []string{"/api/x?n=0", "/api/x?n=11", "/api/x?n=10"} {
		if entry, _ := db.GetKVCache(key); entry == nil {
			t.Fatalf("%s should survive", key)
		}
	}
	if entry, _ := db.GetKVCache("/api/x?n=9"); entry != nil {
		t.Fatal("/api/x?n=9 should be evicted")
	}
	if planned, _ := db.PlanKVPrune(1000, nil); planned != 0 {
		t.Fatalf("final planned = %d", planned)
	}
}

func TestKVPruneRejectsBadArguments(t *testing.T) {
	db := openTestDB(t)
	for _, limit := range []int64{0, -1} {
		if _, err := db.PruneKVPath("/api/x", limit); err == nil {
			t.Fatalf("limit %d should fail", limit)
		}
		if _, err := db.PlanKVPrune(limit, nil); err == nil {
			t.Fatalf("plan limit %d should fail", limit)
		}
	}
	for _, path := range []string{"", "api/x", "/api/x?a=1"} {
		if _, err := db.PruneKVPath(path, 2); err == nil {
			t.Fatalf("path %q should fail", path)
		}
	}
	if _, err := db.PlanKVPrune(2, map[string]int64{"/api/y": 0}); err == nil {
		t.Fatal("bad per-path limit should fail")
	}
	if _, _, err := db.RunKVPrunePlan(0); err == nil {
		t.Fatal("batch 0 should fail")
	}
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for v > 0 {
		i--
		digits[i] = byte('0' + v%10)
		v /= 10
	}
	return string(digits[i:])
}
