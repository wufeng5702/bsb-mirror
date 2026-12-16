package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/wufeng5702/bsb-mirror/internal/store"
)

var kvCacheablePaths = map[string]bool{
	"/api/overview":                 true,
	"/api/communityStats":           true,
	"/api/leaderboard":              true,
	"/api/contentLabels/categories": true,
	"/api/contentLabels/list":       true,
	"/api/contentLabels":            true,
}

type trackingWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (w *trackingWriter) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(status)
}

func (w *trackingWriter) Write(body []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(body)
}

// ServeHTTP implements the mirror API.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	tw := &trackingWriter{ResponseWriter: w}
	defer func() {
		if recovered := recover(); recovered != nil {
			s.logger.Error("[server] unhandled panic", "panic", recovered)
			if !tw.wroteHeader {
				s.sendJSON(tw, r, http.StatusInternalServerError, map[string]any{"ok": false, "error": "internal_error"}, nil)
			}
		}
	}()
	s.handle(tw, r)
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	method := strings.ToUpper(r.Method)
	isHead := method == http.MethodHead
	path := r.URL.Path

	if method == http.MethodOptions {
		applyHeaders(w, corsHeaders(nil))
		w.WriteHeader(http.StatusNoContent)
		return
	}

	if (method == http.MethodGet || isHead) && path == "/api/ready" {
		if err := s.db.HealthCheck(); err == nil {
			s.sendText(w, r, http.StatusOK, "OK", map[string]string{"X-BSB-Data-Source": "local-sqlite"})
		} else {
			s.sendText(w, r, http.StatusServiceUnavailable, "DB unavailable", nil)
		}
		return
	}

	if (method == http.MethodGet || isHead) && path == "/api/capabilities" {
		survival := s.isSurvivalMode()
		writePolicy := "upstream-proxy"
		if survival {
			if s.cfg.SurvivalWrites {
				writePolicy = "local-survival"
			} else {
				writePolicy = "disabled"
			}
		}
		dataSource := "mirror"
		if !s.hasUpstream {
			dataSource = "local"
		}
		s.sendJSON(w, r, http.StatusOK, map[string]any{
			"apiVersion":         1,
			"role":               "mirror",
			"readOnly":           survival && !s.cfg.SurvivalWrites,
			"writePolicy":        writePolicy,
			"dataSource":         dataSource,
			"upstreamConfigured": s.hasUpstream,
			"upstreamHealthy":    !survival,
			"survivalMode":       survival,
			"cidReplacement": map[string]any{
				"reporting":      false,
				"endpoint":       "/api/cidReplacement",
				"requiresVIP":    true,
				"singlePartOnly": true,
			},
			"contentLabels": map[string]any{
				"enabled":            true,
				"categoriesEndpoint": "/api/contentLabels/categories",
				"labelEndpoint":      "/api/contentLabels",
				"feedEndpoint":       "/api/contentLabels/list",
				"voteEndpoint":       "/api/contentLabels/vote",
			},
		}, map[string]string{"X-BSB-Data-Source": "mirror-capabilities"})
		return
	}

	if (method == http.MethodGet || isHead) && (path == "/api/status" || strings.HasPrefix(path, "/api/status/")) {
		payload := s.statusPayload()
		field := strings.TrimPrefix(path, "/api/status/")
		if path == "/api/status" {
			field = ""
		}
		if field != "" {
			if value, ok := payload[field]; ok {
				if field == "uptime" {
					s.sendText(w, r, http.StatusOK, fmt.Sprintf("%.3f", toFloat(value)),
						map[string]string{"X-BSB-Data-Source": "mirror-status"})
					return
				}
				switch value.(type) {
				case map[string]any, []float64, []any:
					s.sendJSON(w, r, http.StatusOK, value, map[string]string{"X-BSB-Data-Source": "mirror-status"})
				default:
					encoded, _ := json.Marshal(value)
					s.sendText(w, r, http.StatusOK, string(encoded),
						map[string]string{"X-BSB-Data-Source": "mirror-status"})
				}
				return
			}
		}
		s.sendJSON(w, r, http.StatusOK, payload, map[string]string{"X-BSB-Data-Source": "mirror-status"})
		return
	}

	if (method == http.MethodGet || isHead) && (path == "/" || path == "/mirror" || path == "/mirror/") {
		payload := s.statusPayload()
		payload["service"] = "BilibiliSponsorBlock Standalone VPS Mirror"
		s.sendJSON(w, r, http.StatusOK, payload, map[string]string{"X-BSB-Data-Source": "mirror-status"})
		return
	}

	if method == http.MethodGet || isHead {
		switch {
		case path == "/api/skipSegments":
			s.handleSkipSegmentsGet(w, r, "", false)
			return
		case strings.HasPrefix(path, "/api/skipSegments/"):
			s.handleSkipSegmentsGet(w, r, strings.TrimPrefix(path, "/api/skipSegments/"), true)
			return
		}
		for _, endpoint := range []string{"videoLabels", "lockCategories", "portVideo"} {
			if path == "/api/"+endpoint {
				s.handleSecondaryPrefixGet(w, r, endpoint, "", false)
				return
			}
			if strings.HasPrefix(path, "/api/"+endpoint+"/") {
				s.handleSecondaryPrefixGet(w, r, endpoint, strings.TrimPrefix(path, "/api/"+endpoint+"/"), true)
				return
			}
		}
		if kvCacheablePaths[path] {
			s.handleKVGet(w, r)
			return
		}
	}

	var body []byte
	if method != http.MethodGet && !isHead {
		var ok bool
		if body, ok = s.readBody(w, r); !ok {
			return
		}
	}

	if method == http.MethodPost && path == "/api/skipSegments" {
		s.handlePostSkipSegments(w, r, body)
		return
	}
	if (method == http.MethodGet || method == http.MethodPost) && path == "/api/voteOnSponsorTime" {
		s.handleVote(w, r, method, body)
		return
	}
	if (method == http.MethodGet || method == http.MethodPost) && path == "/api/viewedVideoSponsorTime" {
		s.handleViewed(w, r, method, body)
		return
	}

	if !s.isUpstreamBlocked() {
		_, wrote, _ := s.proxyUpstreamRequest(w, r, method, body)
		if wrote {
			return
		}
	}

	if (method == http.MethodGet || isHead) && path == "/api/segmentInfo" {
		if s.handleSegmentInfo(w, r) {
			return
		}
	}

	s.sendJSON(w, r, http.StatusServiceUnavailable, map[string]any{
		"ok":           false,
		"error":        "upstream_offline",
		"survivalMode": true,
	}, map[string]string{"X-BSB-Data-Source": "local-survival"})
}

func (s *Server) readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	limited := http.MaxBytesReader(w, r.Body, maxBodyBytes)
	body, err := io.ReadAll(limited)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			s.sendText(w, r, http.StatusRequestEntityTooLarge, "Payload too large", nil)
			return nil, false
		}
		s.sendText(w, r, http.StatusBadRequest, err.Error(), nil)
		return nil, false
	}
	return body, true
}

func skipCacheRequested(r *http.Request) bool {
	value := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Skip-Cache")))
	return value == "1" || value == "true"
}

func (s *Server) handleSkipSegmentsGet(w http.ResponseWriter, r *http.Request, prefixParam string, hasPrefix bool) {
	query := r.URL.Query()
	skipCache := skipCacheRequested(r)
	categories, err := parseArrayParam(query, "category", "categories")
	if err != nil {
		s.sendText(w, r, http.StatusBadRequest, "Invalid query parameter format.", nil)
		return
	}
	actionTypes, err := parseArrayParam(query, "actionType", "actionTypes")
	if err != nil {
		s.sendText(w, r, http.StatusBadRequest, "Invalid query parameter format.", nil)
		return
	}

	if hasPrefix {
		if !prefixRegex.MatchString(prefixParam) {
			s.sendText(w, r, http.StatusBadRequest, "Hash prefix does not match format requirements.", nil)
			return
		}
		fullPrefix := strings.ToLower(prefixParam)
		prefix4 := fullPrefix[:4]
		result := s.resolvePrefixSnapshot("skipSegments", prefix4, skipCache)
		localRev := s.db.GetMeta("local_revision", "0")
		etag := fmt.Sprintf("\"mirror-skipSegments;%s;%s;%s\"", prefix4, snapshotVersion(result.Snapshot), localRev)

		if !skipCache && r.Header.Get("If-None-Match") == etag {
			applyHeaders(w, corsHeaders(map[string]string{"X-BSB-Data-Source": result.Source}))
			w.Header().Set("ETag", etag)
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusNotModified)
			return
		}

		output := s.mergeAndFilterSkipSegments(result.Snapshot.Items, prefix4, fullPrefix, "", "", categories, actionTypes)
		encoded, err := json.Marshal(output)
		if err != nil {
			s.sendJSON(w, r, http.StatusInternalServerError, map[string]any{"ok": false, "error": "internal_error"}, nil)
			return
		}
		cacheControl := "no-cache"
		if skipCache {
			cacheControl = "no-store"
		}
		applyHeaders(w, corsHeaders(map[string]string{"X-BSB-Data-Source": result.Source}))
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", cacheControl)
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(encoded)
		}
		return
	}

	videoID := query.Get("videoID")
	if videoID == "" {
		s.sendText(w, r, http.StatusBadRequest, "videoID not specified", nil)
		return
	}
	cid := query.Get("cid")
	prefix4 := store.VideoPrefix4(videoID)
	result := s.resolvePrefixSnapshot("skipSegments", prefix4, skipCache)
	output := s.mergeAndFilterSkipSegments(result.Snapshot.Items, prefix4, "", videoID, cid, categories, actionTypes)
	segments := any([]any{})
	if len(output) > 0 {
		segments = output[0]["segments"]
	}
	s.sendJSON(w, r, http.StatusOK, segments, map[string]string{"X-BSB-Data-Source": result.Source})
}

func (s *Server) handleSecondaryPrefixGet(w http.ResponseWriter, r *http.Request, endpoint, prefixParam string, hasPrefix bool) {
	query := r.URL.Query()
	skipCache := skipCacheRequested(r)
	var actionTypes []string
	if endpoint == "lockCategories" {
		parsed, err := parseArrayParam(query, "actionType", "actionTypes")
		if err != nil {
			s.sendText(w, r, http.StatusBadRequest, "Invalid actionTypes parameter.", nil)
			return
		}
		actionTypes = parsed
		if actionTypes == nil {
			actionTypes = []string{"skip", "mute"}
		}
	}

	if hasPrefix {
		if !prefixRegex.MatchString(prefixParam) {
			s.sendText(w, r, http.StatusBadRequest, "Hash prefix does not match format requirements.", nil)
			return
		}
		fullPrefix := strings.ToLower(prefixParam)
		prefix4 := fullPrefix[:4]
		result := s.resolvePrefixSnapshot(endpoint, prefix4, skipCache)
		filtered := make([]any, 0, len(result.Snapshot.Items))
		for _, raw := range result.Snapshot.Items {
			item, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			videoID, _ := item["videoID"].(string)
			if videoID == "" {
				videoID, _ = item["bvID"].(string)
			}
			if videoID == "" {
				continue
			}
			if len(fullPrefix) > 4 && !strings.HasPrefix(store.HashHex(videoID), fullPrefix) {
				continue
			}
			if endpoint == "lockCategories" {
				if values, ok := item["actionTypes"].([]any); ok && !containsAny(values, actionTypes) {
					continue
				}
			}
			filtered = append(filtered, item)
		}
		s.sendJSON(w, r, http.StatusOK, filtered, map[string]string{"X-BSB-Data-Source": result.Source})
		return
	}

	videoID := query.Get("videoID")
	if videoID == "" {
		s.sendText(w, r, http.StatusBadRequest, "videoID not specified", nil)
		return
	}
	prefix4 := store.VideoPrefix4(videoID)
	result := s.resolvePrefixSnapshot(endpoint, prefix4, skipCache)
	cid := query.Get("cid")

	find := func(match func(map[string]any) bool) map[string]any {
		for _, raw := range result.Snapshot.Items {
			item, ok := raw.(map[string]any)
			if ok && match(item) {
				return item
			}
		}
		return nil
	}

	switch endpoint {
	case "videoLabels":
		match := find(func(item map[string]any) bool { return item["videoID"] == videoID })
		var segments any = []any{}
		if match != nil {
			if value, ok := match["segments"]; ok && value != nil {
				segments = value
			}
		}
		s.sendJSON(w, r, http.StatusOK, segments, map[string]string{"X-BSB-Data-Source": result.Source})
	case "lockCategories":
		match := find(func(item map[string]any) bool { return item["videoID"] == videoID })
		var categories []any
		if match != nil {
			categories, _ = match["categories"].([]any)
		}
		if len(categories) == 0 {
			s.sendText(w, r, http.StatusNotFound, "Not Found", map[string]string{"X-BSB-Data-Source": result.Source})
			return
		}
		reason, _ := match["reason"].(string)
		s.sendJSON(w, r, http.StatusOK, map[string]any{
			"reason":      reason,
			"categories":  categories,
			"actionTypes": actionTypes,
		}, map[string]string{"X-BSB-Data-Source": result.Source})
	case "portVideo":
		match := find(func(item map[string]any) bool {
			itemVideoID, _ := item["bvID"].(string)
			if itemVideoID == "" {
				itemVideoID, _ = item["videoID"].(string)
			}
			return itemVideoID == videoID && (cid == "" || stringOf(item["cid"]) == cid)
		})
		if match == nil {
			s.sendText(w, r, http.StatusNotFound, "Not Found", map[string]string{"X-BSB-Data-Source": result.Source})
			return
		}
		s.sendJSON(w, r, http.StatusOK, match, map[string]string{"X-BSB-Data-Source": result.Source})
	}
}

func (s *Server) handleKVGet(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Path
	if r.URL.RawQuery != "" {
		key += "?" + r.URL.RawQuery
	}
	cached, err := s.db.GetKVCache(key)
	if err != nil {
		s.logger.Warn("[db] kv cache read failed", "err", err)
		cached = nil
	}
	shouldTryUpstream := !s.isUpstreamBlocked() &&
		(s.serveStrategy == "upstream-first" || cached == nil ||
			timeSince(cached.UpdatedAt) > s.cfg.KVTTL)

	if shouldTryUpstream {
		headers := map[string]string{"Accept": "application/json"}
		if cached != nil && cached.Etag != "" {
			headers["If-None-Match"] = cached.Etag
		}
		res, fetchErr := s.fetchFromUpstream(r.Context(), http.MethodGet, key, headers, nil)
		if fetchErr == nil {
			defer res.Body.Close()
			if res.StatusCode == http.StatusNotModified && cached != nil {
				etag := store.NormalizeStrongEtag(res.Header.Get("ETag"))
				if etag == "" {
					etag = cached.Etag
				}
				if err := s.db.PutKVCache(key, cached.Status, cached.ContentType, cached.Body, etag, store.Now()); err != nil {
					s.logger.Warn("[db] kv cache write failed", "err", err)
				}
				applyHeaders(w, corsHeaders(map[string]string{"X-BSB-Data-Source": "local-kv-304"}))
				w.Header().Set("Content-Type", cached.ContentType)
				w.Header().Set("Cache-Control", "public, max-age=60")
				w.WriteHeader(cached.Status)
				if r.Method != http.MethodHead {
					_, _ = w.Write(cached.Body)
				}
				return
			}
			if res.StatusCode >= 200 && res.StatusCode < 300 {
				body, readErr := io.ReadAll(res.Body)
				if readErr == nil {
					contentType := res.Header.Get("Content-Type")
					if contentType == "" {
						contentType = "application/json; charset=utf-8"
					}
					if err := s.db.PutKVCache(key, res.StatusCode, contentType, body, res.Header.Get("ETag"), store.Now()); err != nil {
						s.logger.Warn("[db] kv cache write failed", "err", err)
					}
					applyHeaders(w, corsHeaders(map[string]string{"X-BSB-Data-Source": "upstream-live"}))
					w.Header().Set("Content-Type", contentType)
					w.Header().Set("Cache-Control", "public, max-age=60")
					w.WriteHeader(res.StatusCode)
					if r.Method != http.MethodHead {
						_, _ = w.Write(body)
					}
					s.afterKVWrite(r.URL.Path, r.URL.RawQuery != "")
					return
				}
			}
		}
	}

	if cached != nil {
		applyHeaders(w, corsHeaders(map[string]string{"X-BSB-Data-Source": "local-kv-fallback"}))
		w.Header().Set("Content-Type", cached.ContentType)
		w.Header().Set("Cache-Control", "public, max-age=30")
		w.WriteHeader(cached.Status)
		if r.Method != http.MethodHead {
			_, _ = w.Write(cached.Body)
		}
		return
	}

	s.sendJSON(w, r, http.StatusServiceUnavailable, map[string]any{
		"ok":    false,
		"error": "upstream_unavailable_no_cache",
	}, map[string]string{"X-BSB-Data-Source": "local-survival"})
}

func (s *Server) afterKVWrite(pathname string, hasQuery bool) {
	s.kvMu.Lock()
	if hasQuery {
		s.kvDirtyPaths[pathname] = struct{}{}
	}
	s.kvPutsSincePrune++
	if s.kvPutsSincePrune < 100 {
		s.kvMu.Unlock()
		return
	}
	s.kvPutsSincePrune = 0
	paths := make([]string, 0, len(s.kvDirtyPaths))
	for path := range s.kvDirtyPaths {
		paths = append(paths, path)
	}
	s.kvDirtyPaths = map[string]struct{}{}
	s.kvMu.Unlock()

	for _, path := range paths {
		limit := s.cfg.KVMaxEntries
		if path == "/api/contentLabels" {
			limit = s.cfg.KVMaxEntriesContentLabels
		}
		if _, err := s.db.PruneKVPath(path, limit); err != nil {
			s.logger.Warn("[kv] pruneKvPath failed", "err", err)
		}
	}
}

func (s *Server) proxyUpstreamRequest(w http.ResponseWriter, r *http.Request, method string, body []byte) (int, bool, error) {
	forwarded := map[string]string{}
	for _, name := range []string{
		"accept", "accept-language", "authorization", "content-type", "user-agent", "x-ext-version",
	} {
		if value := r.Header.Get(name); value != "" {
			forwarded[name] = value
		}
	}
	target := r.URL.RequestURI()
	var upstreamBody []byte
	if method != http.MethodGet && method != http.MethodHead && len(body) > 0 {
		upstreamBody = body
	}
	res, err := s.fetchFromUpstream(r.Context(), method, target, forwarded, upstreamBody)
	if err != nil {
		return 0, false, err
	}
	defer res.Body.Close()
	if res.StatusCode >= 500 {
		return res.StatusCode, false, fmt.Errorf("upstream HTTP %d", res.StatusCode)
	}
	respBody, err := io.ReadAll(res.Body)
	if err != nil {
		return res.StatusCode, false, err
	}
	contentType := res.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/json; charset=utf-8"
	}
	applyHeaders(w, corsHeaders(map[string]string{"X-BSB-Data-Source": "upstream-proxy"}))
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(res.StatusCode)
	if r.Method != http.MethodHead && res.StatusCode != http.StatusNotModified {
		_, _ = w.Write(respBody)
	}
	return res.StatusCode, true, nil
}

func generateSegmentUUID() string {
	random := make([]byte, 32)
	_, _ = rand.Read(random)
	return hex.EncodeToString(random) + "0"
}

func (s *Server) handlePostSkipSegments(w http.ResponseWriter, r *http.Request, body []byte) {
	if !s.isUpstreamBlocked() {
		status, wrote, _ := s.proxyUpstreamRequest(w, r, http.MethodPost, body)
		if wrote {
			if status >= 200 && status < 300 {
				var parsed map[string]any
				if err := json.Unmarshal(body, &parsed); err == nil {
					videoID := stringOf(parsed["videoID"])
					if videoID == "" {
						videoID = r.URL.Query().Get("videoID")
					}
					if videoID != "" {
						s.scheduleBackgroundRefresh("skipSegments", store.VideoPrefix4(videoID))
					}
				}
			}
			return
		}
	}

	if !s.cfg.SurvivalWrites {
		s.sendJSON(w, r, http.StatusServiceUnavailable, map[string]any{
			"ok":    false,
			"error": "mirror_read_only_offline",
		}, nil)
		return
	}

	parsed := map[string]any{}
	if len(body) > 0 {
		var raw any
		if err := json.Unmarshal(body, &raw); err != nil {
			s.sendText(w, r, http.StatusBadRequest, "Invalid JSON body.", nil)
			return
		}
		if object, ok := raw.(map[string]any); ok {
			parsed = object
		}
	}

	query := r.URL.Query()
	videoID := strings.TrimSpace(firstNonEmpty(stringOf(parsed["videoID"]), query.Get("videoID")))
	cid := firstNonEmpty(stringOf(parsed["cid"]), query.Get("cid"))
	userID := firstNonEmpty(stringOf(parsed["userID"]), query.Get("userID"))
	videoDuration := 0.0
	if value, ok := parsed["videoDuration"]; ok && value != nil {
		videoDuration = toFloat(value)
	} else if raw := query.Get("videoDuration"); raw != "" {
		videoDuration = toFloat(raw)
	}
	if math.IsNaN(videoDuration) || math.IsInf(videoDuration, 0) {
		videoDuration = 0
	}

	var rawSegments []any
	if values, ok := parsed["segments"].([]any); ok {
		rawSegments = values
	} else if query.Has("startTime") && query.Has("endTime") {
		rawSegments = []any{map[string]any{
			"segment":     []any{toFloat(query.Get("startTime")), toFloat(query.Get("endTime"))},
			"category":    defaultString(query.Get("category"), "sponsor"),
			"actionType":  defaultString(query.Get("actionType"), "skip"),
			"description": query.Get("description"),
		}}
	}

	if videoID == "" || len(rawSegments) == 0 {
		s.sendText(w, r, http.StatusBadRequest, "Invalid submission payload.", nil)
		return
	}

	created := make([]map[string]any, 0, len(rawSegments))
	prefix4 := store.VideoPrefix4(videoID)
	for _, rawSegment := range rawSegments {
		item, ok := rawSegment.(map[string]any)
		if !ok {
			s.sendText(w, r, http.StatusBadRequest, "Invalid segment tuple.", nil)
			return
		}
		tuple, ok := item["segment"].([]any)
		if !ok || len(tuple) != 2 {
			s.sendText(w, r, http.StatusBadRequest, "Invalid segment tuple.", nil)
			return
		}
		startTime := toFloat(tuple[0])
		endTime := toFloat(tuple[1])
		category := strings.TrimSpace(stringOf(item["category"]))
		actionType := strings.TrimSpace(defaultString(stringOf(item["actionType"]), "skip"))
		if math.IsNaN(startTime) || math.IsInf(startTime, 0) ||
			math.IsNaN(endTime) || math.IsInf(endTime, 0) ||
			startTime < 0 || endTime < startTime || category == "" {
			s.sendText(w, r, http.StatusBadRequest, "Invalid segment bounds or category.", nil)
			return
		}

		uuid := generateSegmentUUID()
		hashedUser := ""
		if userID != "" {
			hashedUser = store.HashHex(userID)
		}
		description, _ := item["description"].(string)
		if err := s.db.InsertLocalSegment(store.LocalSegment{
			UUID:          uuid,
			Prefix:        prefix4,
			VideoID:       videoID,
			CID:           cid,
			Category:      category,
			ActionType:    actionType,
			StartTime:     startTime,
			EndTime:       endTime,
			VideoDuration: videoDuration,
			Locked:        0,
			Votes:         0,
			Description:   description,
			UserID:        hashedUser,
			TimeSubmitted: store.Now(),
			Hidden:        0,
		}); err != nil {
			s.logger.Error("[db] local segment insert failed", "err", err)
			s.sendJSON(w, r, http.StatusInternalServerError, map[string]any{"ok": false, "error": "internal_error"}, nil)
			return
		}
		created = append(created, map[string]any{
			"UUID":     uuid,
			"category": category,
			"segment":  []float64{startTime, endTime},
		})
	}
	s.sendJSON(w, r, http.StatusOK, created, map[string]string{"X-BSB-Data-Source": "local-survival"})
}

func (s *Server) handleVote(w http.ResponseWriter, r *http.Request, method string, body []byte) {
	if !s.isUpstreamBlocked() {
		_, wrote, _ := s.proxyUpstreamRequest(w, r, method, body)
		if wrote {
			return
		}
	}

	if !s.cfg.SurvivalWrites {
		s.sendJSON(w, r, http.StatusServiceUnavailable, map[string]any{
			"ok":    false,
			"error": "mirror_read_only_offline",
		}, nil)
		return
	}

	parsed := map[string]any{}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &parsed); err != nil {
			parsed = map[string]any{}
		}
	}
	query := r.URL.Query()
	uuid := strings.TrimSpace(firstNonEmpty(stringOf(parsed["UUID"]), query.Get("UUID")))

	var rawType any
	hasType := false
	if value, ok := parsed["type"]; ok && value != nil {
		rawType, hasType = value, true
	} else if values, ok := query["type"]; ok {
		rawType, hasType = values[0], true
	}
	voteType := math.NaN()
	if hasType {
		voteType = toFloat(rawType)
	}
	valid := voteType == 0 || voteType == 1 || voteType == 20
	if uuid == "" || !valid {
		s.sendText(w, r, http.StatusBadRequest, "Invalid vote parameters.", nil)
		return
	}
	if _, _, err := s.db.ApplyLocalVote(uuid, int(voteType), store.Now()); err != nil {
		s.logger.Error("[db] local vote failed", "err", err)
		s.sendJSON(w, r, http.StatusInternalServerError, map[string]any{"ok": false, "error": "internal_error"}, nil)
		return
	}
	s.sendText(w, r, http.StatusOK, "OK", map[string]string{"X-BSB-Data-Source": "local-survival"})
}

func (s *Server) handleViewed(w http.ResponseWriter, r *http.Request, method string, body []byte) {
	if !s.isUpstreamBlocked() {
		_, wrote, _ := s.proxyUpstreamRequest(w, r, method, body)
		if wrote {
			return
		}
	}
	s.sendText(w, r, http.StatusOK, "OK", map[string]string{"X-BSB-Data-Source": "local-survival"})
}

// handleSegmentInfo returns true when a response was written.
func (s *Server) handleSegmentInfo(w http.ResponseWriter, r *http.Request) bool {
	query := r.URL.Query()
	var uuids []string
	if values, ok := query["UUIDs"]; ok {
		raw := ""
		if len(values) > 0 {
			raw = values[0]
		}
		var parsed []any
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			s.sendText(w, r, http.StatusBadRequest, "Invalid UUIDs parameter.", nil)
			return true
		}
		for _, item := range parsed {
			uuids = append(uuids, stringOf(item))
		}
	} else {
		uuids = query["UUID"]
	}

	found := make([]map[string]any, 0, len(uuids))
	for _, uuid := range uuids {
		row, err := s.db.GetLocalSegmentByUUID(uuid)
		if err != nil || row == nil {
			continue
		}
		found = append(found, map[string]any{
			"videoID":       row.VideoID,
			"cid":           row.CID,
			"startTime":     row.StartTime,
			"endTime":       row.EndTime,
			"votes":         row.Votes,
			"locked":        row.Locked,
			"UUID":          row.UUID,
			"userID":        row.UserID,
			"timeSubmitted": row.TimeSubmitted,
			"category":      row.Category,
			"actionType":    row.ActionType,
			"videoDuration": row.VideoDuration,
			"description":   row.Description,
		})
	}
	if len(found) > 0 {
		s.sendJSON(w, r, http.StatusOK, found, map[string]string{"X-BSB-Data-Source": "local-survival"})
		return true
	}
	return false
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func defaultString(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func timeSince(ms int64) time.Duration {
	return time.Duration(store.Now()-ms) * time.Millisecond
}
