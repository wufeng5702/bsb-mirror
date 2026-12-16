// Package importer seeds the mirror from an official database.zip or from a
// directory containing sponsorTimes.csv / lockCategories.csv.
package importer

import (
	"archive/zip"
	"bufio"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/wufeng5702/bsb-mirror/internal/store"
)

// Summary mirrors the JSON printed by the old import-csv CLI.
type Summary struct {
	SegmentsRead     int64 `json:"segmentsRead"`
	SegmentsImported int64 `json:"segmentsImported"`
	SegmentPrefixes  int64 `json:"segmentPrefixes"`
	VideosImported   int64 `json:"videosImported"`
	LocksRead        int64 `json:"locksRead"`
	LocksImported    int64 `json:"locksImported"`
	LockPrefixes     int64 `json:"lockPrefixes"`
}

const shardCount = 16

var shardNames = [...]string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "a", "b", "c", "d", "e", "f"}

type segmentRecord struct {
	Prefix4 string         `json:"prefix4"`
	VideoID string         `json:"videoID"`
	Segment map[string]any `json:"segment"`
}

type lockRecord struct {
	Prefix4    string `json:"prefix4"`
	VideoID    string `json:"videoID"`
	Hash       string `json:"hash"`
	Category   string `json:"category"`
	ActionType string `json:"actionType"`
	Reason     string `json:"reason"`
}

// ImportPath imports a .zip archive or a CSV directory into db.
func ImportPath(inputPath string, db *store.DB) (Summary, error) {
	resolved, err := filepath.Abs(inputPath)
	if err != nil {
		return Summary{}, err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return Summary{}, fmt.Errorf("input path does not exist: %s", resolved)
	}

	var summary Summary
	if info.IsDir() {
		summary, err = importDirectory(resolved, db)
	} else {
		if !strings.HasSuffix(strings.ToLower(resolved), ".zip") {
			return Summary{}, errors.New("input file must be a .zip archive or a directory containing CSV files")
		}
		summary, err = importZip(resolved, db)
	}
	if err != nil {
		return summary, err
	}
	if err := db.SetMeta("last_csv_import_at", strconv.FormatInt(store.Now(), 10)); err != nil {
		return summary, err
	}
	if err := db.Checkpoint(); err != nil {
		return summary, err
	}
	return summary, nil
}

func importDirectory(dir string, db *store.DB) (Summary, error) {
	var summary Summary
	sponsor, err := findCSVFile(dir, "sponsorTimes.csv")
	if err != nil {
		return summary, err
	}
	lock, err := findCSVFile(dir, "lockCategories.csv")
	if err != nil {
		return summary, err
	}
	if sponsor == "" && lock == "" {
		return summary, fmt.Errorf("no sponsorTimes.csv or lockCategories.csv found under %s", dir)
	}
	if sponsor != "" {
		file, err := os.Open(sponsor)
		if err != nil {
			return summary, err
		}
		defer file.Close()
		if err := importSegments(file, db, &summary); err != nil {
			return summary, err
		}
	}
	if lock != "" {
		file, err := os.Open(lock)
		if err != nil {
			return summary, err
		}
		defer file.Close()
		if err := importLocks(file, db, &summary); err != nil {
			return summary, err
		}
	}
	return summary, nil
}

func importZip(zipPath string, db *store.DB) (Summary, error) {
	var summary Summary
	reader, err := zip.OpenReader(zipPath)
	if err != nil {
		return summary, fmt.Errorf("open zip: %w", err)
	}
	defer reader.Close()

	var sponsor, lock *zip.File
	for _, file := range reader.File {
		if file.FileInfo().IsDir() {
			continue
		}
		switch strings.ToLower(filepath.Base(file.Name)) {
		case "sponsortimes.csv":
			if sponsor == nil {
				sponsor = file
			}
		case "lockcategories.csv":
			if lock == nil {
				lock = file
			}
		}
	}
	if sponsor == nil && lock == nil {
		return summary, fmt.Errorf("no sponsorTimes.csv or lockCategories.csv found in %s", zipPath)
	}
	if sponsor != nil {
		file, err := sponsor.Open()
		if err != nil {
			return summary, err
		}
		defer file.Close()
		if err := importSegments(file, db, &summary); err != nil {
			return summary, err
		}
	}
	if lock != nil {
		file, err := lock.Open()
		if err != nil {
			return summary, err
		}
		defer file.Close()
		if err := importLocks(file, db, &summary); err != nil {
			return summary, err
		}
	}
	return summary, nil
}

// findCSVFile prefers an exact direct child, then walks the tree
// case-insensitively.
func findCSVFile(dir, target string) (string, error) {
	direct := filepath.Join(dir, target)
	if info, err := os.Stat(direct); err == nil && info.Mode().IsRegular() {
		return direct, nil
	}
	var found string
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if found != "" {
			return nil
		}
		if entry.Type().IsRegular() && strings.EqualFold(entry.Name(), target) {
			found = path
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return found, nil
}

// readCSVRows streams a CSV file and calls fn for every data row, keyed by
// header name. A UTF-8 BOM on the header is stripped and short rows are padded.
func readCSVRows(reader io.Reader, fn func(map[string]string) error) error {
	csvReader := csv.NewReader(bufio.NewReaderSize(reader, 64*1024))
	csvReader.FieldsPerRecord = -1
	csvReader.ReuseRecord = false

	headers, err := csvReader.Read()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	for i := range headers {
		headers[i] = strings.TrimSpace(strings.TrimPrefix(headers[i], "\uFEFF"))
	}
	for {
		record, err := csvReader.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		row := make(map[string]string, len(headers))
		for i, header := range headers {
			if i < len(record) {
				row[header] = record[i]
			} else {
				row[header] = ""
			}
		}
		if err := fn(row); err != nil {
			return err
		}
	}
}

type shardWriter struct {
	files  [shardCount]*os.File
	bufs   [shardCount]*bufio.Writer
	closed bool
}

func newShardWriter(dir string) (*shardWriter, error) {
	w := &shardWriter{}
	for i, name := range shardNames {
		file, err := os.Create(filepath.Join(dir, name+".ndjson"))
		if err != nil {
			w.close()
			return nil, err
		}
		w.files[i] = file
		w.bufs[i] = bufio.NewWriterSize(file, 64*1024)
	}
	return w, nil
}

func (w *shardWriter) write(prefix4 string, value any) error {
	if prefix4 == "" {
		return nil
	}
	index := strings.IndexByte("0123456789abcdef", prefix4[0])
	if index < 0 {
		return nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	_, err = w.bufs[index].Write(encoded)
	return err
}

func (w *shardWriter) close() {
	if w == nil || w.closed {
		return
	}
	w.closed = true
	for i := range w.bufs {
		if w.bufs[i] != nil {
			_ = w.bufs[i].Flush()
		}
	}
	for i := range w.files {
		if w.files[i] != nil {
			_ = w.files[i].Close()
		}
	}
}

func withStageDir(prefix string, fn func(dir string) error) error {
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	return fn(dir)
}

func importSegments(reader io.Reader, db *store.DB, summary *Summary) error {
	return withStageDir("bsb-stage-seg-", func(stageDir string) error {
		shards, err := newShardWriter(stageDir)
		if err != nil {
			return err
		}
		err = readCSVRows(reader, func(row map[string]string) error {
			summary.SegmentsRead++
			videoID := strings.TrimSpace(row["videoID"])
			uuid := strings.TrimSpace(row["UUID"])
			if videoID == "" || uuid == "" {
				return nil
			}
			if jsNumber(row["hidden"]) != 0 || jsNumber(row["shadowHidden"]) != 0 || jsNumber(row["votes"]) <= -2 {
				return nil
			}
			startTime := jsNumber(row["startTime"])
			endTime := jsNumber(row["endTime"])
			if math.IsNaN(startTime) || math.IsInf(startTime, 0) || math.IsNaN(endTime) || math.IsInf(endTime, 0) {
				return nil
			}
			summary.SegmentsImported++
			prefix4 := computePrefix4(videoID, row["hashedVideoID"])
			return shards.write(prefix4, segmentRecord{
				Prefix4: prefix4,
				VideoID: videoID,
				Segment: map[string]any{
					"cid":           row["cid"],
					"category":      defaultString(row["category"], "sponsor"),
					"actionType":    defaultString(row["actionType"], "skip"),
					"segment":       []float64{startTime, endTime},
					"UUID":          uuid,
					"videoDuration": jsNumber(row["videoDuration"]),
					"locked":        jsNumber(row["locked"]),
					"votes":         jsNumber(row["votes"]),
					"description":   row["description"],
				},
			})
		})
		shards.close()
		if err != nil {
			return err
		}
		return flushSegmentShards(stageDir, db, summary)
	})
}

type orderedVideos struct {
	order  []string
	videos map[string][]any
}

func flushSegmentShards(stageDir string, db *store.DB, summary *Summary) error {
	now := store.Now()
	for _, name := range shardNames {
		path := filepath.Join(stageDir, name+".ndjson")
		info, err := os.Stat(path)
		if err != nil || info.Size() == 0 {
			continue
		}
		grouped := map[string]*orderedVideos{}
		var prefixOrder []string
		err = readNDJSON(path, func(line []byte) error {
			var record segmentRecord
			if err := json.Unmarshal(line, &record); err != nil {
				return err
			}
			group := grouped[record.Prefix4]
			if group == nil {
				group = &orderedVideos{videos: map[string][]any{}}
				grouped[record.Prefix4] = group
				prefixOrder = append(prefixOrder, record.Prefix4)
			}
			if _, ok := group.videos[record.VideoID]; !ok {
				group.order = append(group.order, record.VideoID)
			}
			group.videos[record.VideoID] = append(group.videos[record.VideoID], record.Segment)
			return nil
		})
		if err != nil {
			return err
		}

		batch := make([]store.BatchEntry, 0, 512)
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			err := db.PutPrefixSnapshotsBatch(batch)
			batch = batch[:0]
			return err
		}
		for _, prefix4 := range prefixOrder {
			group := grouped[prefix4]
			items := make([]any, 0, len(group.order))
			for _, videoID := range group.order {
				items = append(items, map[string]any{"videoID": videoID, "segments": group.videos[videoID]})
				summary.VideosImported++
			}
			batch = append(batch, store.BatchEntry{
				Endpoint: "skipSegments",
				Prefix4:  prefix4,
				Items:    items,
				Now:      now,
			})
			summary.SegmentPrefixes++
			if len(batch) >= 512 {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}
	return nil
}

func importLocks(reader io.Reader, db *store.DB, summary *Summary) error {
	return withStageDir("bsb-stage-lock-", func(stageDir string) error {
		shards, err := newShardWriter(stageDir)
		if err != nil {
			return err
		}
		err = readCSVRows(reader, func(row map[string]string) error {
			summary.LocksRead++
			videoID := strings.TrimSpace(row["videoID"])
			category := strings.TrimSpace(row["category"])
			if videoID == "" || category == "" {
				return nil
			}
			hash := strings.ToLower(strings.TrimSpace(row["hashedVideoID"]))
			if hash == "" {
				hash = store.HashHex(videoID)
			}
			summary.LocksImported++
			return shards.write(hash[:4], lockRecord{
				Prefix4:    hash[:4],
				VideoID:    videoID,
				Hash:       hash,
				Category:   category,
				ActionType: defaultString(strings.TrimSpace(row["actionType"]), "skip"),
				Reason:     row["reason"],
			})
		})
		shards.close()
		if err != nil {
			return err
		}
		return flushLockShards(stageDir, db, summary)
	})
}

type lockEntry struct {
	VideoID     string   `json:"videoID"`
	Hash        string   `json:"hash"`
	Reason      string   `json:"reason"`
	Categories  []string `json:"categories"`
	ActionTypes []string `json:"actionTypes"`
}

func flushLockShards(stageDir string, db *store.DB, summary *Summary) error {
	now := store.Now()
	for _, name := range shardNames {
		path := filepath.Join(stageDir, name+".ndjson")
		info, err := os.Stat(path)
		if err != nil || info.Size() == 0 {
			continue
		}
		grouped := map[string]map[string]*lockEntry{}
		var prefixOrder []string
		var videoOrder map[string][]string = map[string][]string{}
		err = readNDJSON(path, func(line []byte) error {
			var record lockRecord
			if err := json.Unmarshal(line, &record); err != nil {
				return err
			}
			videos := grouped[record.Prefix4]
			if videos == nil {
				videos = map[string]*lockEntry{}
				grouped[record.Prefix4] = videos
				prefixOrder = append(prefixOrder, record.Prefix4)
			}
			entry := videos[record.VideoID]
			if entry == nil {
				entry = &lockEntry{
					VideoID:     record.VideoID,
					Hash:        record.Hash,
					Reason:      record.Reason,
					Categories:  []string{},
					ActionTypes: []string{},
				}
				videos[record.VideoID] = entry
				videoOrder[record.Prefix4] = append(videoOrder[record.Prefix4], record.VideoID)
			}
			if len(record.Reason) > len(entry.Reason) {
				entry.Reason = record.Reason
			}
			if !contains(entry.Categories, record.Category) {
				entry.Categories = append(entry.Categories, record.Category)
			}
			if record.ActionType != "" && !contains(entry.ActionTypes, record.ActionType) {
				entry.ActionTypes = append(entry.ActionTypes, record.ActionType)
			}
			return nil
		})
		if err != nil {
			return err
		}

		batch := make([]store.BatchEntry, 0, 512)
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			err := db.PutPrefixSnapshotsBatch(batch)
			batch = batch[:0]
			return err
		}
		for _, prefix4 := range prefixOrder {
			videos := grouped[prefix4]
			items := make([]any, 0, len(videos))
			for _, videoID := range videoOrder[prefix4] {
				items = append(items, videos[videoID])
			}
			batch = append(batch, store.BatchEntry{
				Endpoint: "lockCategories",
				Prefix4:  prefix4,
				Items:    items,
				Now:      now,
			})
			summary.LockPrefixes++
			if len(batch) >= 512 {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}
	return nil
}

func readNDJSON(path string, fn func([]byte) error) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	reader := bufio.NewReaderSize(file, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := strings.TrimSpace(string(line))
			if trimmed != "" {
				if err := fn([]byte(trimmed)); err != nil {
					return err
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func computePrefix4(videoID, rawHashed string) string {
	trimmed := strings.TrimSpace(rawHashed)
	if len(trimmed) >= 4 && isHex(trimmed) {
		return strings.ToLower(trimmed[:4])
	}
	return strings.ToLower(store.VideoPrefix4(videoID))
}

func isHex(value string) bool {
	for _, ch := range value {
		if !strings.ContainsRune("0123456789abcdefABCDEF", ch) {
			return false
		}
	}
	return true
}

// jsNumber mimics Number(value): empty input is 0, invalid input is NaN.
func jsNumber(raw string) float64 {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0
	}
	value, err := strconv.ParseFloat(trimmed, 64)
	if err != nil {
		return math.NaN()
	}
	return value
}

func defaultString(raw, fallback string) string {
	if raw == "" {
		return fallback
	}
	return raw
}

func contains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}
