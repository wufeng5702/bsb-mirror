package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wufeng5702/bsb-mirror/internal/store"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type testServer struct {
	*Server
	baseURL string
}

func startTestServer(t *testing.T, cfg Config) *testServer {
	t.Helper()
	if cfg.DataDir == "" {
		cfg.DataDir = filepath.Join(t.TempDir(), "data")
	}
	cfg.Host = "127.0.0.1"
	cfg.Port = 0
	cfg.ProbeInterval = time.Hour
	if cfg.Logger == nil {
		cfg.Logger = discardLogger()
	}
	server, err := New(cfg)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	addr, err := server.Start()
	if err != nil {
		t.Fatalf("start server: %v", err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
	})
	return &testServer{Server: server, baseURL: "http://" + addr.String()}
}

func (s *testServer) get(t *testing.T, path string) (*http.Response, []byte) {
	t.Helper()
	res, err := http.Get(s.baseURL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return res, body
}

func (s *testServer) post(t *testing.T, path, contentType string, payload any) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	switch value := payload.(type) {
	case nil:
		reader = nil
	case []byte:
		reader = bytes.NewReader(value)
	case string:
		reader = strings.NewReader(value)
	default:
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("marshal payload: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequest(http.MethodPost, s.baseURL+path, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return res, body
}

func decodeJSON[T any](t *testing.T, body []byte) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode %s: %v", string(body), err)
	}
	return out
}

func baseConfig(t *testing.T) Config {
	t.Helper()
	cfg := DefaultConfig()
	cfg.DataDir = filepath.Join(t.TempDir(), "data")
	cfg.Logger = discardLogger()
	cfg.SyncEnabled = false
	return cfg
}

func TestStandaloneServer(t *testing.T) {
	cfg := baseConfig(t)
	cfg.UpstreamPrimary = ""
	cfg.SyncEnabled = true
	cfg.SurvivalWrites = true
	ts := startTestServer(t, cfg)

	res, _ := ts.get(t, "/api/ready")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("/api/ready = %d", res.StatusCode)
	}

	res, body := ts.get(t, "/api/status/uptime")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("/api/status/uptime = %d", res.StatusCode)
	}
	if contentType := res.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "text/plain") {
		t.Fatalf("uptime content-type = %q", contentType)
	}
	if res.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatal("missing CORS header")
	}
	if !regexp.MustCompile(`^\d+\.\d{3}$`).MatchString(string(body)) {
		t.Fatalf("uptime body = %q", body)
	}

	res, body = ts.get(t, "/api/status/db")
	if res.StatusCode != http.StatusOK || string(body) != "47" {
		t.Fatalf("/api/status/db = %d %q", res.StatusCode, body)
	}

	res, body = ts.get(t, "/api/status")
	status := decodeJSON[map[string]any](t, body)
	if status["db"] != float64(47) {
		t.Fatalf("status db = %v", status["db"])
	}
	if _, ok := status["uptime"].(float64); !ok {
		t.Fatalf("status uptime = %v", status["uptime"])
	}
	if _, ok := status["loadavg"].([]any); !ok {
		t.Fatalf("status loadavg = %v", status["loadavg"])
	}

	_, body = ts.get(t, "/api/capabilities")
	capabilities := decodeJSON[map[string]any](t, body)
	if capabilities["upstreamConfigured"] != false || capabilities["dataSource"] != "local" ||
		capabilities["writePolicy"] != "local-survival" {
		t.Fatalf("capabilities = %v", capabilities)
	}

	video := "BV1StandaloneOnly"
	res, body = ts.post(t, "/api/skipSegments", "application/json", map[string]any{
		"videoID": video,
		"cid":     "12345",
		"segments": []any{
			map[string]any{"segment": []any{5, 20}, "category": "sponsor", "actionType": "skip"},
		},
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("POST skipSegments = %d %s", res.StatusCode, body)
	}
	created := decodeJSON[[]map[string]any](t, body)
	if len(created) != 1 {
		t.Fatalf("created = %v", created)
	}
	if !regexp.MustCompile(`^[a-f0-9]{65}$`).MatchString(created[0]["UUID"].(string)) {
		t.Fatalf("UUID = %v", created[0]["UUID"])
	}

	prefix := store.VideoPrefix4(video)
	_, body = ts.get(t, "/api/skipSegments/"+prefix)
	list := decodeJSON[[]map[string]any](t, body)
	if len(list) != 1 || list[0]["videoID"] != video {
		t.Fatalf("prefix list = %v", list)
	}
}

func TestOnlineReadThroughFilteringAndSurvival(t *testing.T) {
	bv1 := "BV1TestVideoAlpha"
	bv2 := "BV1TestVideoBeta"
	hash1 := store.HashHex(bv1)
	prefix4 := hash1[:4]

	mockData := map[string]any{
		"skipSegments": []any{
			map[string]any{"videoID": bv1, "segments": []any{
				map[string]any{"cid": "1001", "category": "sponsor", "actionType": "skip",
					"segment": []any{10, 25}, "UUID": strings.Repeat("a", 65), "videoDuration": 120,
					"locked": 0, "votes": 2, "description": "ad"},
				map[string]any{"cid": "1002", "category": "intro", "actionType": "skip",
					"segment": []any{0, 8}, "UUID": strings.Repeat("b", 65), "videoDuration": 120,
					"locked": 0, "votes": 0, "description": "op"},
			}},
			map[string]any{"videoID": bv2, "segments": []any{
				map[string]any{"cid": "2001", "category": "sponsor", "actionType": "skip",
					"segment": []any{5, 15}, "UUID": strings.Repeat("c", 65), "videoDuration": 90,
					"locked": 0, "votes": 0, "description": "other"},
			}},
		},
		"videoLabels": []any{map[string]any{"videoID": bv1, "segments": []any{map[string]any{"category": "exclusive_access"}}}},
		"lockCategories": []any{map[string]any{"videoID": bv1, "hash": hash1, "reason": "locked",
			"categories": []any{"sponsor"}, "actionTypes": []any{"skip"}}},
		"portVideo": []any{map[string]any{"bvID": bv1, "cid": "1001", "ytbID": "dQw4w9WgXcQ",
			"UUID": strings.Repeat("d", 65), "votes": 3, "locked": 0}},
	}

	var closeOnce sync.Once
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		path := r.URL.Path
		query := r.URL.Query()
		switch {
		case path == "/api/skipSegments/"+prefix4:
			_ = json.NewEncoder(w).Encode(mockData["skipSegments"])
		case path == "/api/videoLabels/"+prefix4:
			_ = json.NewEncoder(w).Encode(mockData["videoLabels"])
		case path == "/api/lockCategories/"+prefix4:
			_ = json.NewEncoder(w).Encode(mockData["lockCategories"])
		case path == "/api/portVideo/"+prefix4:
			_ = json.NewEncoder(w).Encode(mockData["portVideo"])
		case path == "/api/overview":
			_, _ = w.Write([]byte(`{"apiVersion":1,"totals":{"segments":3}}`))
		case path == "/api/contentLabels":
			_ = json.NewEncoder(w).Encode(map[string]any{"videoID": query.Get("videoID")})
		case path == "/api/leaderboard":
			sort := query.Get("sort")
			if sort == "" {
				sort = "submissions"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"sort": sort})
		case path == "/api/ready":
			_, _ = w.Write([]byte("OK"))
		default:
			http.NotFound(w, r)
		}
	}))
	closeUpstream := func() { closeOnce.Do(upstream.Close) }
	t.Cleanup(closeUpstream)

	cfg := baseConfig(t)
	cfg.UpstreamPrimary = upstream.URL
	cfg.KVMaxEntries = 100
	cfg.SurvivalWrites = true
	cfg.ServeStrategy = "local-first"
	ts := startTestServer(t, cfg)

	res, body := ts.get(t, "/api/skipSegments/"+prefix4)
	if res.StatusCode != http.StatusOK || res.Header.Get("X-BSB-Data-Source") != "upstream-live" {
		t.Fatalf("skip = %d %q %s", res.StatusCode, res.Header.Get("X-BSB-Data-Source"), body)
	}
	if list := decodeJSON[[]map[string]any](t, body); len(list) != 2 {
		t.Fatalf("skip list = %v", list)
	}
	for _, path := range []string{"/api/videoLabels/" + prefix4, "/api/lockCategories/" + prefix4, "/api/portVideo/" + prefix4, "/api/overview"} {
		if res, _ := ts.get(t, path); res.StatusCode != http.StatusOK {
			t.Fatalf("%s = %d", path, res.StatusCode)
		}
	}

	_, body = ts.get(t, "/api/leaderboard?sort=skips")
	if decoded := decodeJSON[map[string]any](t, body); decoded["sort"] != "skips" {
		t.Fatalf("leaderboard sort = %v", decoded)
	}
	_, body = ts.get(t, "/api/leaderboard")
	if decoded := decodeJSON[map[string]any](t, body); decoded["sort"] != "submissions" {
		t.Fatalf("leaderboard default = %v", decoded)
	}

	labelKey := "/api/contentLabels?videoID=" + bv1
	if res, _ := ts.get(t, labelKey); res.StatusCode != http.StatusOK {
		t.Fatalf("contentLabels = %d", res.StatusCode)
	}
	for i := 0; i < 250; i++ {
		if res, _ := ts.get(t, "/api/overview?junk="+itoa(i)); res.StatusCode != http.StatusOK {
			t.Fatalf("overview junk %d = %d", i, res.StatusCode)
		}
	}
	stats, err := ts.DB().Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.KVEntries >= 220 {
		t.Fatalf("kv entries = %d, expected pruning", stats.KVEntries)
	}
	if entry, _ := ts.DB().GetKVCache("/api/overview"); entry == nil {
		t.Fatal("/api/overview was evicted")
	}
	if entry, _ := ts.DB().GetKVCache(labelKey); entry == nil {
		t.Fatal("content label was evicted")
	}

	res, body = ts.get(t, "/api/skipSegments/"+hash1[:8]+"?categories="+urlEncode(`["sponsor"]`))
	if res.Header.Get("X-BSB-Data-Source") != "local-sqlite" {
		t.Fatalf("long prefix source = %q", res.Header.Get("X-BSB-Data-Source"))
	}
	longList := decodeJSON[[]map[string]any](t, body)
	if len(longList) != 1 || longList[0]["videoID"] != bv1 {
		t.Fatalf("long prefix = %v", longList)
	}
	segments := longList[0]["segments"].([]any)
	if len(segments) != 1 || segments[0].(map[string]any)["category"] != "sponsor" {
		t.Fatalf("long prefix segments = %v", segments)
	}

	_, body = ts.get(t, "/api/skipSegments?videoID="+bv1+"&cid=1002")
	byVideo := decodeJSON[[]map[string]any](t, body)
	if len(byVideo) != 1 || byVideo[0]["category"] != "intro" {
		t.Fatalf("cid filter = %v", byVideo)
	}

	closeUpstream()

	if res, _ := ts.get(t, "/api/ready"); res.StatusCode != http.StatusOK {
		t.Fatalf("ready after upstream death = %d", res.StatusCode)
	}
	for _, path := range []string{
		"/api/skipSegments/" + prefix4,
		"/api/videoLabels?videoID=" + bv1,
		"/api/portVideo?videoID=" + bv1 + "&cid=1001",
		"/api/overview",
	} {
		if res, _ := ts.get(t, path); res.StatusCode != http.StatusOK {
			t.Fatalf("%s after upstream death = %d", path, res.StatusCode)
		}
	}
	res, body = ts.get(t, "/api/lockCategories?videoID="+bv1)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("lock after death = %d", res.StatusCode)
	}
	lock := decodeJSON[map[string]any](t, body)
	if categories := lock["categories"].([]any); len(categories) != 1 || categories[0] != "sponsor" {
		t.Fatalf("lock categories = %v", lock)
	}

	res, body = ts.post(t, "/api/skipSegments", "application/json", map[string]any{
		"videoID":       bv1,
		"cid":           "1001",
		"userID":        "local-test-user-id-1234567890123456",
		"videoDuration": 120,
		"segments": []any{map[string]any{
			"segment": []any{40, 55}, "category": "selfpromo", "actionType": "skip", "description": "survival write",
		}},
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("survival POST = %d %s", res.StatusCode, body)
	}
	created := decodeJSON[[]map[string]any](t, body)
	if len(created) != 1 || !regexp.MustCompile(`^[a-f0-9]{65}$`).MatchString(created[0]["UUID"].(string)) {
		t.Fatalf("created = %v", created)
	}

	_, body = ts.get(t, "/api/skipSegments?videoID="+bv1)
	afterWrite := decodeJSON[[]map[string]any](t, body)
	found := false
	for _, segment := range afterWrite {
		if segment["UUID"] == created[0]["UUID"] && segment["category"] == "selfpromo" {
			found = true
		}
	}
	if !found {
		t.Fatalf("survival write not visible: %v", afterWrite)
	}

	voteTarget := strings.Repeat("b", 65)
	for i := 0; i < 2; i++ {
		res, _ := ts.post(t, "/api/voteOnSponsorTime?UUID="+voteTarget+"&type=0", "", nil)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("vote %d = %d", i, res.StatusCode)
		}
	}
	_, body = ts.get(t, "/api/skipSegments?videoID="+bv1)
	afterDownvote := decodeJSON[[]map[string]any](t, body)
	for _, segment := range afterDownvote {
		if segment["UUID"] == voteTarget {
			t.Fatal("downvoted segment should be hidden")
		}
	}

	if res, _ := ts.post(t, "/api/viewedVideoSponsorTime?UUID="+created[0]["UUID"].(string), "", nil); res.StatusCode != http.StatusOK {
		t.Fatalf("viewed = %d", res.StatusCode)
	}
	_, body = ts.get(t, "/api/capabilities")
	capabilities := decodeJSON[map[string]any](t, body)
	if capabilities["role"] != "mirror" || capabilities["readOnly"] != false {
		t.Fatalf("capabilities after outage = %v", capabilities)
	}
}

func TestStartupPrune(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	dbPath := filepath.Join(dir, "bsb-mirror.sqlite")
	db, err := store.Open(dbPath, store.ResolveTuning(func(string) string { return "" }))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 150; i++ {
		_ = db.PutKVCache("/api/overview?n="+itoa(i), 200, "application/json", []byte("{}"), "", int64(i))
	}
	_ = db.PutKVCache("/api/overview", 200, "application/json", []byte("{}"), "", 0)
	for i := 0; i < 150; i++ {
		_ = db.PutKVCache("/api/contentLabels?videoID=BV"+itoa(i), 200, "application/json", []byte("{}"), "", int64(i))
	}
	_ = db.Close()

	var logs bytes.Buffer
	cfg := baseConfig(t)
	cfg.DataDir = dir
	cfg.KVMaxEntries = 100
	cfg.Logger = NewLogger("info", &logs)
	ts := startTestServer(t, cfg)
	if res, _ := ts.get(t, "/api/ready"); res.StatusCode != http.StatusOK {
		t.Fatalf("ready = %d", res.StatusCode)
	}
	if removed := ts.WaitForStartupPrune(); removed != 50 {
		t.Fatalf("startup prune removed = %d, want 50 (logs: %s)", removed, logs.String())
	}
	stats, err := ts.DB().Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.KVEntries != 251 {
		t.Fatalf("kv entries = %d, want 251", stats.KVEntries)
	}
	for _, key := range []string{"/api/contentLabels?videoID=BV0", "/api/overview", "/api/overview?n=149"} {
		if entry, _ := ts.DB().GetKVCache(key); entry == nil {
			t.Fatalf("%s should survive", key)
		}
	}
	if entry, _ := ts.DB().GetKVCache("/api/overview?n=49"); entry != nil {
		t.Fatal("/api/overview?n=49 should be pruned")
	}
	if !strings.Contains(logs.String(), "pruned") {
		t.Fatalf("expected prune log, got %q", logs.String())
	}
}

func TestOnDemandSWRAndMirrorETag(t *testing.T) {
	video := "BV1OnDemandOnly"
	prefix4 := store.VideoPrefix4(video)
	var mu sync.Mutex
	var ifNoneMatch []string

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/skipSegments/"+prefix4 {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		ifNoneMatch = append(ifNoneMatch, r.Header.Get("If-None-Match"))
		mu.Unlock()
		if r.Header.Get("If-None-Match") == `"etag-ondemand-1"` {
			w.Header().Set("ETag", `"etag-ondemand-1"`)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("ETag", `W/"etag-ondemand-1"`)
		_, _ = w.Write([]byte(`[{"videoID":"` + video + `","segments":[{"cid":"3001","category":"sponsor","actionType":"skip","segment":[10,20],"UUID":"` + strings.Repeat("9", 65) + `","videoDuration":100,"locked":0,"votes":1,"description":"on-demand"}]}]`))
	}))
	defer upstream.Close()

	cfg := baseConfig(t)
	cfg.UpstreamPrimary = upstream.URL
	cfg.CacheTTL = 50 * time.Millisecond
	cfg.ServeStrategy = "local-first"
	ts := startTestServer(t, cfg)

	// Nothing scans the 65,536 prefixes in the background.
	time.Sleep(120 * time.Millisecond)
	mu.Lock()
	if len(ifNoneMatch) != 0 {
		mu.Unlock()
		t.Fatalf("unexpected prefix scan: %v", ifNoneMatch)
	}
	mu.Unlock()

	_, body := ts.get(t, "/api/status")
	status := decodeJSON[map[string]any](t, body)
	if status["sync"].(map[string]any)["mode"] != "on-demand" {
		t.Fatalf("sync mode = %v", status["sync"])
	}

	res, body := ts.get(t, "/api/skipSegments/"+prefix4)
	if res.Header.Get("X-BSB-Data-Source") != "upstream-live" {
		t.Fatalf("first source = %q", res.Header.Get("X-BSB-Data-Source"))
	}
	if list := decodeJSON[[]map[string]any](t, body); len(list) != 1 {
		t.Fatalf("first list = %v", list)
	}
	etag := res.Header.Get("ETag")
	if etag == "" {
		t.Fatal("missing mirror ETag")
	}

	req, _ := http.NewRequest(http.MethodGet, ts.baseURL+"/api/skipSegments/"+prefix4, nil)
	req.Header.Set("If-None-Match", etag)
	conditional, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	conditional.Body.Close()
	if conditional.StatusCode != http.StatusNotModified {
		t.Fatalf("conditional status = %d", conditional.StatusCode)
	}

	res, _ = ts.get(t, "/api/skipSegments/"+prefix4)
	if res.Header.Get("X-BSB-Data-Source") != "local-sqlite" {
		t.Fatalf("second source = %q", res.Header.Get("X-BSB-Data-Source"))
	}
	mu.Lock()
	count := len(ifNoneMatch)
	mu.Unlock()
	if count != 1 {
		t.Fatalf("upstream calls after cached read = %d", count)
	}

	time.Sleep(70 * time.Millisecond)
	_, _ = ts.get(t, "/api/skipSegments/"+prefix4)
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		count = len(ifNoneMatch)
		last := ""
		if count > 1 {
			last = ifNoneMatch[1]
		}
		mu.Unlock()
		if count >= 2 {
			if last != `"etag-ondemand-1"` {
				t.Fatalf("SWR If-None-Match = %q", last)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background SWR refresh did not run")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestLoggerLevels(t *testing.T) {
	var buffer bytes.Buffer
	logger := NewLogger("error", &buffer)
	logger.Info("info-msg")
	logger.Warn("warn-msg")
	logger.Error("error-msg")
	output := buffer.String()
	if strings.Contains(output, "info-msg") || strings.Contains(output, "warn-msg") {
		t.Fatalf("error level leaked lower levels: %s", output)
	}
	if !strings.Contains(output, "error-msg") {
		t.Fatalf("error message missing: %s", output)
	}

	buffer.Reset()
	NewLogger("silent", &buffer).Error("silent-msg")
	if buffer.Len() != 0 {
		t.Fatalf("silent logger wrote %q", buffer.String())
	}

	buffer.Reset()
	NewLogger("bogus", &buffer).Info("fallback-msg")
	if !strings.Contains(buffer.String(), "fallback-msg") {
		t.Fatalf("unknown level should fall back to info: %s", buffer.String())
	}
}

func TestUpstreamFirstMirrorETagIsStable(t *testing.T) {
	video := "BV1StableEtag"
	prefix4 := store.VideoPrefix4(video)
	var mu sync.Mutex
	var seen []string

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/skipSegments/"+prefix4 {
			http.NotFound(w, r)
			return
		}
		inm := r.Header.Get("If-None-Match")
		mu.Lock()
		seen = append(seen, inm)
		mu.Unlock()
		if inm == `"stable-etag"` {
			w.Header().Set("ETag", `"stable-etag"`)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `W/"stable-etag"`)
		_, _ = w.Write([]byte(`[{"videoID":"` + video + `","segments":[{"UUID":"` + strings.Repeat("a", 65) + `","category":"sponsor","actionType":"skip","segment":[1,2],"votes":0}]}]`))
	}))
	defer upstream.Close()

	cfg := baseConfig(t)
	cfg.UpstreamPrimary = upstream.URL
	ts := startTestServer(t, cfg)

	res, _ := ts.get(t, "/api/skipSegments/"+prefix4)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("first status = %d", res.StatusCode)
	}
	etag := res.Header.Get("ETag")
	if etag == "" {
		t.Fatal("missing ETag")
	}

	req, _ := http.NewRequest(http.MethodGet, ts.baseURL+"/api/skipSegments/"+prefix4, nil)
	req.Header.Set("If-None-Match", etag)
	conditional, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	conditional.Body.Close()
	if conditional.StatusCode != http.StatusNotModified {
		t.Fatalf("conditional status = %d, want 304 (etag %s)", conditional.StatusCode, etag)
	}

	res, _ = ts.get(t, "/api/skipSegments/"+prefix4)
	if again := res.Header.Get("ETag"); again != etag {
		t.Fatalf("ETag changed across revalidations: %s -> %s", etag, again)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) < 2 || seen[0] != "" || seen[1] != `"stable-etag"` {
		t.Fatalf("upstream If-None-Match sequence = %v", seen)
	}
}

func TestResolveKVLimit(t *testing.T) {
	logger := discardLogger()
	cases := map[string]int64{
		"":       defaultKVMaxEntries,
		"0":      defaultKVMaxEntries,
		"1e20":   defaultKVMaxEntries,
		"0.5":    defaultKVMaxEntries,
		"150.9":  defaultKVMaxEntries,
		"0x1388": defaultKVMaxEntries,
		"5e3":    defaultKVMaxEntries,
		"-200":   defaultKVMaxEntries,
		"abc":    defaultKVMaxEntries,
		"50":     minKVMaxEntries,
		"100":    100,
		"12000":  12000,
	}
	for raw, want := range cases {
		if got := resolveKvLimit("KV_MAX_ENTRIES", raw, defaultKVMaxEntries, logger); got != want {
			t.Fatalf("resolveKvLimit(%q) = %d, want %d", raw, got, want)
		}
	}
}

func itoa(value int) string {
	return strconv.Itoa(value)
}

func urlEncode(raw string) string {
	return url.QueryEscape(raw)
}
