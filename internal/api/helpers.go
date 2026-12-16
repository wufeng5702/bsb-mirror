package api

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/wufeng5702/bsb-mirror/internal/store"
)

func corsHeaders(extra map[string]string) map[string]string {
	headers := map[string]string{
		"Access-Control-Allow-Origin":  "*",
		"Access-Control-Allow-Methods": "GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS",
		"Access-Control-Allow-Headers": "*, Authorization, Content-Type, X-Ext-Version, X-SKIP-CACHE",
		"Access-Control-Max-Age":       "86400",
		"X-BSB-Mirror":                 "bsb-mirror",
	}
	for key, value := range extra {
		headers[key] = value
	}
	return headers
}

func applyHeaders(w http.ResponseWriter, headers map[string]string) {
	for key, value := range headers {
		w.Header().Set(key, value)
	}
}

func (s *Server) sendJSON(w http.ResponseWriter, r *http.Request, status int, data any, extra map[string]string) {
	body, err := json.Marshal(data)
	if err != nil {
		s.logger.Error("[server] JSON encode failed", "err", err)
		s.sendTextRaw(w, r, http.StatusInternalServerError, []byte("Internal Server Error"), nil)
		return
	}
	headers := corsHeaders(extra)
	headers["Content-Type"] = "application/json; charset=utf-8"
	headers["Cache-Control"] = "no-store"
	applyHeaders(w, headers)
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

func (s *Server) sendText(w http.ResponseWriter, r *http.Request, status int, text string, extra map[string]string) {
	s.sendTextRaw(w, r, status, []byte(text), extra)
}

func (s *Server) sendTextRaw(w http.ResponseWriter, r *http.Request, status int, body []byte, extra map[string]string) {
	headers := corsHeaders(extra)
	headers["Content-Type"] = "text/plain; charset=utf-8"
	headers["Cache-Control"] = "no-store"
	applyHeaders(w, headers)
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

// parseArrayParam mirrors the extension's category/actionType encoding: the
// plural form is a JSON array, the singular form may be repeated.
func parseArrayParam(query url.Values, singular, plural string) ([]string, error) {
	if values, ok := query[plural]; ok {
		raw := ""
		if len(values) > 0 {
			raw = values[0]
		}
		var parsed []any
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			return nil, fmt.Errorf("invalid %s", plural)
		}
		out := make([]string, 0, len(parsed))
		for _, item := range parsed {
			text, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("invalid %s", plural)
			}
			out = append(out, text)
		}
		return out, nil
	}
	if values := query[singular]; len(values) > 0 {
		return values, nil
	}
	return nil, nil
}

func toFloat(value any) float64 {
	switch v := value.(type) {
	case nil:
		return 0
	case float64:
		return v
	case float32:
		return float64(v)
	case int:
		return float64(v)
	case int64:
		return float64(v)
	case json.Number:
		f, _ := v.Float64()
		return f
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return 0
		}
		f, err := strconv.ParseFloat(trimmed, 64)
		if err != nil {
			return math.NaN()
		}
		return f
	case bool:
		if v {
			return 1
		}
		return 0
	default:
		return math.NaN()
	}
}

func stringOf(value any) string {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(v)
	default:
		return fmt.Sprint(v)
	}
}

func containsString(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// snapshotVersion is the stable part of the mirror ETag. A 304 upstream
// revalidation only touches updated_at, so using it directly would change the
// ETag on every request and defeat client revalidation.
func snapshotVersion(snapshot *store.Snapshot) string {
	version := strings.Trim(strings.TrimSpace(snapshot.Etag), `"`)
	version = strings.ReplaceAll(version, `"`, "")
	if version == "" {
		version = fmt.Sprintf("%d", snapshot.UpdatedAt)
	}
	return version
}

func containsAny(values []any, wanted []string) bool {
	for _, value := range values {
		if text, ok := value.(string); ok && containsString(wanted, text) {
			return true
		}
	}
	return false
}

type videoGroup struct {
	segments []any
}

// mergeAndFilterSkipSegments merges cached upstream items with local survival
// writes, applies vote deltas, and filters by cid/category/actionType.
func (s *Server) mergeAndFilterSkipSegments(items []any, prefix4, fullPrefix, exactVideoID, cid string, categories, actionTypes []string) []map[string]any {
	byVideo := map[string]*videoGroup{}
	var order []string
	seen := map[string]bool{}

	addSegment := func(videoID string, segment any) {
		group := byVideo[videoID]
		if group == nil {
			group = &videoGroup{}
			byVideo[videoID] = group
			order = append(order, videoID)
		}
		group.segments = append(group.segments, segment)
	}

	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		videoID, _ := item["videoID"].(string)
		if videoID == "" {
			continue
		}
		if exactVideoID != "" && videoID != exactVideoID {
			continue
		}
		if fullPrefix != "" && len(fullPrefix) > 4 && !strings.HasPrefix(store.HashHex(videoID), fullPrefix) {
			continue
		}
		segments, ok := item["segments"].([]any)
		if !ok {
			continue
		}
		for _, rawSegment := range segments {
			if segment, ok := rawSegment.(map[string]any); ok {
				if uuid, ok := segment["UUID"].(string); ok && uuid != "" {
					seen[uuid] = true
				}
			}
			addSegment(videoID, rawSegment)
		}
	}

	var localRows []store.LocalSegment
	var err error
	if exactVideoID != "" {
		localRows, err = s.db.GetLocalSegmentsByVideo(exactVideoID)
	} else {
		localRows, err = s.db.GetLocalSegmentsByPrefix(prefix4)
	}
	if err != nil {
		s.logger.Warn("[db] local segment read failed", "err", err)
	}
	for _, row := range localRows {
		if fullPrefix != "" && len(fullPrefix) > 4 && !strings.HasPrefix(store.HashHex(row.VideoID), fullPrefix) {
			continue
		}
		if seen[row.UUID] {
			continue
		}
		seen[row.UUID] = true
		addSegment(row.VideoID, map[string]any{
			"cid":           row.CID,
			"category":      row.Category,
			"actionType":    row.ActionType,
			"segment":       []float64{row.StartTime, row.EndTime},
			"UUID":          row.UUID,
			"videoDuration": row.VideoDuration,
			"locked":        row.Locked,
			"votes":         row.Votes,
			"description":   row.Description,
		})
	}

	uuids := make([]string, 0, len(seen))
	for uuid := range seen {
		uuids = append(uuids, uuid)
	}
	votesMap, err := s.db.GetLocalVotesMap(uuids)
	if err != nil {
		s.logger.Warn("[db] local vote read failed", "err", err)
		votesMap = map[string]int64{}
	}

	output := make([]map[string]any, 0, len(order))
	for _, videoID := range order {
		group := byVideo[videoID]
		filtered := make([]any, 0, len(group.segments))
		for _, rawSegment := range group.segments {
			segment, ok := rawSegment.(map[string]any)
			if !ok {
				continue
			}
			uuid, _ := segment["UUID"].(string)
			delta := votesMap[uuid]
			effectiveVotes := toFloat(segment["votes"]) + float64(delta)
			if effectiveVotes <= -2 {
				continue
			}
			if cid != "" && stringOf(segment["cid"]) != cid {
				continue
			}
			if categories != nil {
				category, _ := segment["category"].(string)
				if !containsString(categories, category) {
					continue
				}
			}
			if actionTypes != nil {
				actionType, _ := segment["actionType"].(string)
				if !containsString(actionTypes, actionType) {
					continue
				}
			}
			if delta != 0 {
				copied := make(map[string]any, len(segment)+1)
				for key, value := range segment {
					copied[key] = value
				}
				if math.IsNaN(effectiveVotes) || math.IsInf(effectiveVotes, 0) {
					copied["votes"] = nil
				} else {
					copied["votes"] = effectiveVotes
				}
				segment = copied
			}
			filtered = append(filtered, segment)
		}
		if len(filtered) > 0 {
			output = append(output, map[string]any{"videoID": videoID, "segments": filtered})
		}
	}
	return output
}
