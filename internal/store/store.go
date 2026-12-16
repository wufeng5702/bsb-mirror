// Package store is the SQLite persistence layer of the standalone VPS mirror.
//
// The schema and the meta keys are intentionally identical to the previous
// Node.js implementation, so an existing data/bsb-mirror.sqlite can be reused
// in place after upgrading.
package store

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// HashHex returns the lowercase SHA-256 hex digest used for k-anonymity prefixes.
func HashHex(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// VideoPrefix4 is the 4-hex-character k-anonymity prefix of a video ID.
func VideoPrefix4(videoID string) string {
	return HashHex(videoID)[:4]
}

// NormalizeStrongEtag strips a weak validator prefix; the mirror revalidates
// with strong ETags only.
func NormalizeStrongEtag(etag string) string {
	trimmed := strings.TrimSpace(etag)
	if trimmed == "" {
		return ""
	}
	if len(trimmed) >= 2 && (trimmed[0] == 'W' || trimmed[0] == 'w') && trimmed[1] == '/' {
		return trimmed[2:]
	}
	return trimmed
}

// Tuning holds the SQLite knobs exposed through the environment.
type Tuning struct {
	CacheSizeKB       int
	Synchronous       string
	WALAutocheckpoint int
	BusyTimeoutMs     int
}

var synchronousModes = map[string]bool{
	"OFF": true, "NORMAL": true, "FULL": true, "EXTRA": true,
}

func intSetting(raw string, defaultValue, min, max int) int {
	if strings.TrimSpace(raw) == "" {
		return defaultValue
	}
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return defaultValue
	}
	if value < min {
		return min
	}
	if value > max {
		return max
	}
	return value
}

// ResolveTuning parses SQLite tuning values, falling back to defaults instead
// of failing startup.
func ResolveTuning(getenv func(string) string) Tuning {
	synchronous := strings.ToUpper(strings.TrimSpace(getenv("SQLITE_SYNCHRONOUS")))
	if synchronous == "" {
		synchronous = "NORMAL"
	}
	if !synchronousModes[synchronous] {
		synchronous = "NORMAL"
	}
	return Tuning{
		CacheSizeKB:       intSetting(getenv("SQLITE_CACHE_SIZE_KB"), 8000, 512, 262144),
		Synchronous:       synchronous,
		WALAutocheckpoint: intSetting(getenv("SQLITE_WAL_AUTOCHECKPOINT"), 500, 100, 100000),
		BusyTimeoutMs:     intSetting(getenv("SQLITE_BUSY_TIMEOUT_MS"), 5000, 0, 60000),
	}
}

// EnvTuning resolves tuning from the process environment.
func EnvTuning() Tuning { return ResolveTuning(os.Getenv) }

// Snapshot is a gzip-compressed upstream response for one endpoint/prefix.
type Snapshot struct {
	Items     []any
	Etag      string
	UpdatedAt int64
	ItemCount int64
}

// PutResult describes what was stored for a snapshot.
type PutResult struct {
	ItemCount int64
	Etag      string
	UpdatedAt int64
}

// BatchEntry is one item of a batched snapshot write.
type BatchEntry struct {
	Endpoint string
	Prefix4  string
	Items    any
	Etag     string
	Now      int64
}

// LocalSegment is a row of local_segments.
type LocalSegment struct {
	UUID          string
	Prefix        string
	VideoID       string
	CID           string
	Category      string
	ActionType    string
	StartTime     float64
	EndTime       float64
	VideoDuration float64
	Locked        int64
	Votes         int64
	Description   string
	UserID        string
	TimeSubmitted int64
	Hidden        int64
}

// KVCacheEntry is a cached upstream response.
type KVCacheEntry struct {
	Status      int
	ContentType string
	Body        []byte
	Etag        string
	UpdatedAt   int64
}

// EndpointStat is the per-endpoint prefix/item count.
type EndpointStat struct {
	Prefixes int64
	Items    int64
}

// Stats is the aggregate database state exposed by /api/status.
type Stats struct {
	DBPath        string
	DBDir         string
	DBBytes       int64
	WALBytes      int64
	LocalSegments int64
	KVEntries     int64
	Endpoints     map[string]EndpointStat
	Meta          map[string]string
}

const schemaSQL = `
PRAGMA journal_mode = WAL;

CREATE TABLE IF NOT EXISTS prefix_snapshots (
	endpoint TEXT NOT NULL,
	prefix TEXT NOT NULL,
	payload_gz BLOB,
	etag TEXT,
	updated_at INTEGER NOT NULL,
	item_count INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (endpoint, prefix)
);

CREATE TABLE IF NOT EXISTS local_segments (
	uuid TEXT PRIMARY KEY,
	prefix TEXT NOT NULL,
	video_id TEXT NOT NULL,
	cid TEXT NOT NULL,
	category TEXT NOT NULL,
	action_type TEXT NOT NULL,
	start_time REAL NOT NULL,
	end_time REAL NOT NULL,
	video_duration REAL NOT NULL DEFAULT 0,
	locked INTEGER NOT NULL DEFAULT 0,
	votes INTEGER NOT NULL DEFAULT 0,
	description TEXT NOT NULL DEFAULT '',
	user_id TEXT NOT NULL DEFAULT '',
	time_submitted INTEGER NOT NULL,
	hidden INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_local_segments_prefix ON local_segments(prefix);
CREATE INDEX IF NOT EXISTS idx_local_segments_video ON local_segments(video_id);

CREATE TABLE IF NOT EXISTS local_votes (
	uuid TEXT PRIMARY KEY,
	delta INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS kv_cache (
	cache_key TEXT PRIMARY KEY,
	status INTEGER NOT NULL,
	content_type TEXT NOT NULL,
	payload_gz BLOB NOT NULL,
	etag TEXT,
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
	key TEXT PRIMARY KEY,
	value TEXT NOT NULL
);
`

const putSnapSQL = `
INSERT INTO prefix_snapshots (endpoint, prefix, payload_gz, etag, updated_at, item_count)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(endpoint, prefix) DO UPDATE SET
	payload_gz = excluded.payload_gz,
	etag = excluded.etag,
	updated_at = excluded.updated_at,
	item_count = excluded.item_count
`

// kvOverLimitSQL ranks query-bearing cache keys per path and returns the ones
// above their limit. Path limits come from a JSON object; unspecified paths use
// the default limit.
const kvOverLimitSQL = `
SELECT cache_key, updated_at FROM (
	SELECT cache_key, updated_at,
		substr(cache_key, 1, instr(cache_key, '?') - 1) AS kv_path,
		ROW_NUMBER() OVER (
			PARTITION BY substr(cache_key, 1, instr(cache_key, '?') - 1)
			ORDER BY updated_at DESC, cache_key DESC
		) AS rn
	FROM kv_cache WHERE instr(cache_key, '?') > 0
)
WHERE rn > COALESCE((SELECT value FROM json_each(?) WHERE key = kv_path), ?)
`

// DB wraps the SQLite connection pool and the prepared statements.
type DB struct {
	sql    *sql.DB
	path   string
	dir    string
	tuning Tuning

	writeMu sync.Mutex

	// The prune plan lives in a TEMP table, which is per-connection, so the
	// plan and its batches must run on one dedicated connection.
	pruneConn     *sql.Conn
	stmtClearPlan *sql.Stmt
	stmtFillPlan  *sql.Stmt
	stmtRunPlan   *sql.Stmt
	stmtShiftPlan *sql.Stmt

	stmtGetSnap       *sql.Stmt
	stmtPutSnap       *sql.Stmt
	stmtTouchSnap     *sql.Stmt
	stmtInsLocalSeg   *sql.Stmt
	stmtLocalByPrefix *sql.Stmt
	stmtLocalByVideo  *sql.Stmt
	stmtLocalByUUID   *sql.Stmt
	stmtGetVote       *sql.Stmt
	stmtUpsertVote    *sql.Stmt
	stmtUpdateVotes   *sql.Stmt
	stmtGetKV         *sql.Stmt
	stmtPutKV         *sql.Stmt
	stmtCountKVPath   *sql.Stmt
	stmtPruneKVPath   *sql.Stmt
	stmtGetMeta       *sql.Stmt
	stmtSetMeta       *sql.Stmt
	stmtHealth        *sql.Stmt
	stmtCountSnaps    *sql.Stmt
	stmtCountLocal    *sql.Stmt
	stmtCountKV       *sql.Stmt
	stmtAllMeta       *sql.Stmt

	closeOnce sync.Once
}

// Open opens (and initializes) the mirror database.
func Open(dbPath string, tuning Tuning) (*DB, error) {
	resolved, err := filepath.Abs(dbPath)
	if err != nil {
		return nil, fmt.Errorf("resolve db path: %w", err)
	}
	dir := filepath.Dir(resolved)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create db dir: %w", err)
	}

	dsn := filepath.ToSlash(resolved) +
		"?_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(" + tuning.Synchronous + ")" +
		"&_pragma=cache_size(-" + strconv.Itoa(tuning.CacheSizeKB) + ")" +
		"&_pragma=temp_store(FILE)" +
		"&_pragma=mmap_size(0)" +
		"&_pragma=wal_autocheckpoint(" + strconv.Itoa(tuning.WALAutocheckpoint) + ")" +
		"&_pragma=busy_timeout(" + strconv.Itoa(tuning.BusyTimeoutMs) + ")"

	sqlDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	sqlDB.SetMaxOpenConns(8)
	sqlDB.SetMaxIdleConns(4)
	sqlDB.SetConnMaxLifetime(0)

	if _, err := sqlDB.Exec(schemaSQL); err != nil {
		sqlDB.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}

	d := &DB{sql: sqlDB, path: resolved, dir: dir, tuning: tuning}
	if err := d.prepare(); err != nil {
		sqlDB.Close()
		return nil, err
	}
	return d, nil
}

func (d *DB) prepare() error {
	prepare := func(query string) (*sql.Stmt, error) {
		stmt, err := d.sql.Prepare(query)
		if err != nil {
			return nil, fmt.Errorf("prepare %q: %w", firstLine(query), err)
		}
		return stmt, nil
	}
	var err error
	for _, item := range []struct {
		dst   **sql.Stmt
		query string
	}{
		{&d.stmtGetSnap, "SELECT payload_gz, etag, updated_at, item_count FROM prefix_snapshots WHERE endpoint = ? AND prefix = ?"},
		{&d.stmtPutSnap, putSnapSQL},
		{&d.stmtTouchSnap, "UPDATE prefix_snapshots SET updated_at = ?, etag = COALESCE(?, etag) WHERE endpoint = ? AND prefix = ?"},
		{&d.stmtInsLocalSeg, `INSERT INTO local_segments (
			uuid, prefix, video_id, cid, category, action_type,
			start_time, end_time, video_duration, locked, votes,
			description, user_id, time_submitted, hidden
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(uuid) DO NOTHING`},
		{&d.stmtLocalByPrefix, "SELECT * FROM local_segments WHERE prefix = ? AND hidden = 0 ORDER BY time_submitted ASC"},
		{&d.stmtLocalByVideo, "SELECT * FROM local_segments WHERE video_id = ? AND hidden = 0 ORDER BY time_submitted ASC"},
		{&d.stmtLocalByUUID, "SELECT * FROM local_segments WHERE uuid = ?"},
		{&d.stmtGetVote, "SELECT delta FROM local_votes WHERE uuid = ?"},
		{&d.stmtUpsertVote, `INSERT INTO local_votes (uuid, delta, updated_at) VALUES (?, ?, ?)
			ON CONFLICT(uuid) DO UPDATE SET delta = excluded.delta, updated_at = excluded.updated_at`},
		{&d.stmtUpdateVotes, "UPDATE local_segments SET votes = votes + ? WHERE uuid = ?"},
		{&d.stmtGetKV, "SELECT status, content_type, payload_gz, etag, updated_at FROM kv_cache WHERE cache_key = ?"},
		{&d.stmtPutKV, `INSERT INTO kv_cache (cache_key, status, content_type, payload_gz, etag, updated_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(cache_key) DO UPDATE SET
				status = excluded.status, content_type = excluded.content_type,
				payload_gz = excluded.payload_gz, etag = excluded.etag,
				updated_at = excluded.updated_at`},
		{&d.stmtCountKVPath, "SELECT COUNT(*) FROM kv_cache WHERE cache_key >= ? AND cache_key < ?"},
		{&d.stmtPruneKVPath, `DELETE FROM kv_cache WHERE rowid IN (
			SELECT rowid FROM kv_cache WHERE cache_key >= ? AND cache_key < ?
			ORDER BY updated_at ASC, cache_key ASC LIMIT ?)`},
		{&d.stmtGetMeta, "SELECT value FROM meta WHERE key = ?"},
		{&d.stmtSetMeta, `INSERT INTO meta (key, value) VALUES (?, ?)
			ON CONFLICT(key) DO UPDATE SET value = excluded.value`},
		{&d.stmtHealth, "SELECT 1"},
		{&d.stmtCountSnaps, "SELECT endpoint, COUNT(*), COALESCE(SUM(item_count), 0) FROM prefix_snapshots GROUP BY endpoint"},
		{&d.stmtCountLocal, "SELECT COUNT(*) FROM local_segments WHERE hidden = 0"},
		{&d.stmtCountKV, "SELECT COUNT(*) FROM kv_cache"},
		{&d.stmtAllMeta, "SELECT key, value FROM meta"},
	} {
		*item.dst, err = prepare(item.query)
		if err != nil {
			return err
		}
	}

	conn, err := d.sql.Conn(context.Background())
	if err != nil {
		return fmt.Errorf("acquire prune connection: %w", err)
	}
	d.pruneConn = conn
	if _, err := conn.ExecContext(context.Background(),
		// Plan by cache_key, not rowid: kv_cache has a TEXT primary key and
		// rowids can be renumbered by VACUUM.
		"CREATE TEMP TABLE IF NOT EXISTS kv_prune_plan (seq INTEGER PRIMARY KEY, cache_key TEXT NOT NULL, updated_at INTEGER NOT NULL)"); err != nil {
		return fmt.Errorf("create prune plan table: %w", err)
	}
	for _, item := range []struct {
		dst   **sql.Stmt
		query string
	}{
		{&d.stmtClearPlan, "DELETE FROM kv_prune_plan"},
		{&d.stmtFillPlan, "INSERT INTO kv_prune_plan (cache_key, updated_at) " + kvOverLimitSQL},
		{&d.stmtRunPlan, `DELETE FROM kv_cache WHERE cache_key IN (
			SELECT p.cache_key FROM (
				SELECT cache_key, updated_at FROM kv_prune_plan ORDER BY seq LIMIT ?
			) AS p
			WHERE p.updated_at = (SELECT updated_at FROM kv_cache AS k WHERE k.cache_key = p.cache_key))`},
		{&d.stmtShiftPlan, "DELETE FROM kv_prune_plan WHERE seq IN (SELECT seq FROM kv_prune_plan ORDER BY seq LIMIT ?)"},
	} {
		*item.dst, err = conn.PrepareContext(context.Background(), item.query)
		if err != nil {
			return fmt.Errorf("prepare prune statement: %w", err)
		}
	}
	return nil
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// Path is the absolute database file path.
func (d *DB) Path() string { return d.path }

// Dir is the directory holding the database.
func (d *DB) Dir() string { return d.dir }

// Tuning returns the effective SQLite tuning.
func (d *DB) Tuning() Tuning { return d.tuning }

// GetMeta reads a meta value.
func (d *DB) GetMeta(key, defaultValue string) string {
	var value string
	if err := d.stmtGetMeta.QueryRow(key).Scan(&value); err != nil {
		return defaultValue
	}
	return value
}

// SetMeta writes a meta value.
func (d *DB) SetMeta(key, value string) error {
	_, err := d.stmtSetMeta.Exec(key, value)
	return err
}

func setMetaTx(tx *sql.Tx, key, value string) error {
	_, err := tx.Exec(`INSERT INTO meta (key, value) VALUES (?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, value)
	return err
}

func getMetaTx(tx *sql.Tx, key, defaultValue string) (string, error) {
	var value string
	err := tx.QueryRow("SELECT value FROM meta WHERE key = ?", key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return defaultValue, nil
	}
	if err != nil {
		return "", err
	}
	return value, nil
}

// IncrementMeta atomically adds delta to a numeric meta value.
func (d *DB) IncrementMeta(key string, delta int64) (int64, error) {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	tx, err := d.sql.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	next, err := incrementMetaTx(tx, key, delta)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return next, nil
}

func incrementMetaTx(tx *sql.Tx, key string, delta int64) (int64, error) {
	raw, err := getMetaTx(tx, key, "0")
	if err != nil {
		return 0, err
	}
	current, _ := strconv.ParseInt(raw, 10, 64)
	next := current + delta
	if err := setMetaTx(tx, key, strconv.FormatInt(next, 10)); err != nil {
		return 0, err
	}
	return next, nil
}

// BumpLocalRevision increments the revision used in mirror ETags.
func (d *DB) BumpLocalRevision() (int64, error) {
	return d.IncrementMeta("local_revision", 1)
}

func gzipBytes(raw []byte, level int) ([]byte, error) {
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, level)
	if err != nil {
		return nil, err
	}
	if _, err := zw.Write(raw); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func gunzipBytes(raw []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	return io.ReadAll(zr)
}

// EncodeSnapshotPayload validates the payload and compresses it. Empty arrays
// are stored as NULL, matching the previous implementation.
func EncodeSnapshotPayload(itemsOrRawJSON any) (gz []byte, itemCount int64, err error) {
	var rawString string
	switch value := itemsOrRawJSON.(type) {
	case nil:
		rawString = "[]"
	case string:
		rawString = strings.TrimSpace(value)
		if rawString == "" {
			rawString = "[]"
		}
	case []any:
		encoded, marshalErr := json.Marshal(value)
		if marshalErr != nil {
			return nil, 0, marshalErr
		}
		rawString = string(encoded)
	case []map[string]any:
		encoded, marshalErr := json.Marshal(value)
		if marshalErr != nil {
			return nil, 0, marshalErr
		}
		rawString = string(encoded)
	default:
		encoded, marshalErr := json.Marshal(value)
		if marshalErr != nil {
			return nil, 0, marshalErr
		}
		rawString = string(encoded)
	}

	var parsed any
	if err := json.Unmarshal([]byte(rawString), &parsed); err != nil {
		return nil, 0, fmt.Errorf("invalid snapshot JSON: %w", err)
	}
	if list, ok := parsed.([]any); ok {
		itemCount = int64(len(list))
		if len(list) == 0 {
			return nil, 0, nil
		}
	} else {
		itemCount = 1
	}
	gz, err = gzipBytes([]byte(rawString), 4)
	return gz, itemCount, err
}

// GetPrefixSnapshot returns nil when the prefix has never been cached.
func (d *DB) GetPrefixSnapshot(endpoint, prefix4 string) (*Snapshot, error) {
	var payload []byte
	var etag sql.NullString
	var updatedAt, itemCount int64
	err := d.stmtGetSnap.QueryRow(endpoint, strings.ToLower(prefix4)).
		Scan(&payload, &etag, &updatedAt, &itemCount)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	items := []any{}
	if len(payload) > 0 {
		raw, err := gunzipBytes(payload)
		if err != nil {
			return nil, fmt.Errorf("gunzip snapshot %s/%s: %w", endpoint, prefix4, err)
		}
		var parsed any
		if err := json.Unmarshal(raw, &parsed); err != nil {
			return nil, fmt.Errorf("parse snapshot %s/%s: %w", endpoint, prefix4, err)
		}
		// Upstream normally returns an array. Tolerate a single object instead
		// of failing the whole prefix on the next read.
		if list, ok := parsed.([]any); ok {
			items = list
		} else if parsed != nil {
			items = []any{parsed}
		}
	}
	return &Snapshot{
		Items:     items,
		Etag:      etag.String,
		UpdatedAt: updatedAt,
		ItemCount: itemCount,
	}, nil
}

// PutPrefixSnapshot stores a snapshot payload.
func (d *DB) PutPrefixSnapshot(endpoint, prefix4 string, itemsOrRawJSON any, etag string, now int64) (PutResult, error) {
	gz, itemCount, err := EncodeSnapshotPayload(itemsOrRawJSON)
	if err != nil {
		return PutResult{}, err
	}
	normalizedEtag := NormalizeStrongEtag(etag)
	var etagArg any
	if normalizedEtag != "" {
		etagArg = normalizedEtag
	}
	if _, err := d.stmtPutSnap.Exec(endpoint, strings.ToLower(prefix4), gz, etagArg, now, itemCount); err != nil {
		return PutResult{}, err
	}
	return PutResult{ItemCount: itemCount, Etag: normalizedEtag, UpdatedAt: now}, nil
}

// PutPrefixSnapshotsBatch writes several snapshots in one transaction.
func (d *DB) PutPrefixSnapshotsBatch(entries []BatchEntry) error {
	if len(entries) == 0 {
		return nil
	}
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	tx, err := d.sql.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, entry := range entries {
		gz, itemCount, err := EncodeSnapshotPayload(entry.Items)
		if err != nil {
			return err
		}
		var etagArg any
		if normalized := NormalizeStrongEtag(entry.Etag); normalized != "" {
			etagArg = normalized
		}
		if _, err := tx.Exec(putSnapSQL, entry.Endpoint, strings.ToLower(entry.Prefix4), gz, etagArg, entry.Now, itemCount); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// TouchPrefixSnapshot refreshes updated_at (and optionally the ETag) after a 304.
func (d *DB) TouchPrefixSnapshot(endpoint, prefix4, etag string, now int64) error {
	var etagArg any
	if normalized := NormalizeStrongEtag(etag); normalized != "" {
		etagArg = normalized
	}
	_, err := d.stmtTouchSnap.Exec(now, etagArg, endpoint, strings.ToLower(prefix4))
	return err
}

// InsertLocalSegment adds a locally submitted segment and bumps the revision.
func (d *DB) InsertLocalSegment(seg LocalSegment) error {
	prefix := seg.Prefix
	if prefix == "" {
		prefix = VideoPrefix4(seg.VideoID)
	}
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	tx, err := d.sql.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Stmt(d.stmtInsLocalSeg).Exec(
		seg.UUID, strings.ToLower(prefix), seg.VideoID, seg.CID, seg.Category, seg.ActionType,
		seg.StartTime, seg.EndTime, seg.VideoDuration, seg.Locked, seg.Votes,
		seg.Description, seg.UserID, seg.TimeSubmitted, seg.Hidden,
	); err != nil {
		return err
	}
	if _, err := incrementMetaTx(tx, "local_revision", 1); err != nil {
		return err
	}
	return tx.Commit()
}

func scanLocalSegment(scan func(...any) error) (LocalSegment, error) {
	var seg LocalSegment
	err := scan(
		&seg.UUID, &seg.Prefix, &seg.VideoID, &seg.CID, &seg.Category, &seg.ActionType,
		&seg.StartTime, &seg.EndTime, &seg.VideoDuration, &seg.Locked, &seg.Votes,
		&seg.Description, &seg.UserID, &seg.TimeSubmitted, &seg.Hidden,
	)
	return seg, err
}

func (d *DB) localSegments(stmt *sql.Stmt, arg any) ([]LocalSegment, error) {
	rows, err := stmt.Query(arg)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LocalSegment
	for rows.Next() {
		seg, err := scanLocalSegment(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, seg)
	}
	return out, rows.Err()
}

// GetLocalSegmentsByPrefix returns visible local segments for a 4-char prefix.
func (d *DB) GetLocalSegmentsByPrefix(prefix4 string) ([]LocalSegment, error) {
	return d.localSegments(d.stmtLocalByPrefix, strings.ToLower(prefix4))
}

// GetLocalSegmentsByVideo returns visible local segments for a video.
func (d *DB) GetLocalSegmentsByVideo(videoID string) ([]LocalSegment, error) {
	return d.localSegments(d.stmtLocalByVideo, videoID)
}

// GetLocalSegmentByUUID returns one local segment or nil.
func (d *DB) GetLocalSegmentByUUID(uuid string) (*LocalSegment, error) {
	seg, err := scanLocalSegment(d.stmtLocalByUUID.QueryRow(uuid).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &seg, nil
}

// ApplyLocalVote records a vote (1 up, 0 down, 20 undo) and bumps the revision.
func (d *DB) ApplyLocalVote(uuid string, voteType int, now int64) (delta int64, changed bool, err error) {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	tx, err := d.sql.Begin()
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()

	var existing int64
	err = tx.QueryRow("SELECT delta FROM local_votes WHERE uuid = ?", uuid).Scan(&existing)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, false, err
	}
	next := existing
	var step int64
	switch voteType {
	case 1:
		next++
		step = 1
	case 0:
		next--
		step = -1
	case 20:
		step = -next
		next = 0
	default:
		return existing, false, nil
	}
	if _, err := tx.Exec(`INSERT INTO local_votes (uuid, delta, updated_at) VALUES (?, ?, ?)
		ON CONFLICT(uuid) DO UPDATE SET delta = excluded.delta, updated_at = excluded.updated_at`,
		uuid, next, now); err != nil {
		return 0, false, err
	}
	if step != 0 {
		if _, err := tx.Exec("UPDATE local_segments SET votes = votes + ? WHERE uuid = ?", step, uuid); err != nil {
			return 0, false, err
		}
	}
	if _, err := incrementMetaTx(tx, "local_revision", 1); err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return next, true, nil
}

// GetLocalVotesMap returns the vote deltas for the given UUIDs.
func (d *DB) GetLocalVotesMap(uuids []string) (map[string]int64, error) {
	out := map[string]int64{}
	seen := map[string]bool{}
	unique := make([]string, 0, len(uuids))
	for _, uuid := range uuids {
		if uuid == "" || seen[uuid] {
			continue
		}
		seen[uuid] = true
		unique = append(unique, uuid)
	}
	const chunkSize = 200
	for i := 0; i < len(unique); i += chunkSize {
		end := i + chunkSize
		if end > len(unique) {
			end = len(unique)
		}
		chunk := unique[i:end]
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		args := make([]any, len(chunk))
		for j, uuid := range chunk {
			args[j] = uuid
		}
		rows, err := d.sql.Query("SELECT uuid, delta FROM local_votes WHERE uuid IN ("+placeholders+")", args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var uuid string
			var delta int64
			if err := rows.Scan(&uuid, &delta); err != nil {
				rows.Close()
				return nil, err
			}
			out[uuid] = delta
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return out, nil
}

// GetKVCache returns nil when the key is not cached.
func (d *DB) GetKVCache(key string) (*KVCacheEntry, error) {
	var entry KVCacheEntry
	var payload []byte
	var etag sql.NullString
	err := d.stmtGetKV.QueryRow(key).Scan(&entry.Status, &entry.ContentType, &payload, &etag, &entry.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	body, err := gunzipBytes(payload)
	if err != nil {
		return nil, err
	}
	entry.Body = body
	entry.Etag = etag.String
	return &entry, nil
}

// PutKVCache stores a response body.
func (d *DB) PutKVCache(key string, status int, contentType string, body []byte, etag string, now int64) error {
	gz, err := gzipBytes(body, 4)
	if err != nil {
		return err
	}
	if contentType == "" {
		contentType = "application/json; charset=utf-8"
	}
	var etagArg any
	if normalized := NormalizeStrongEtag(etag); normalized != "" {
		etagArg = normalized
	}
	_, err = d.stmtPutKV.Exec(key, status, contentType, gz, etagArg, now)
	return err
}

func assertPositiveInt(name string, value int64) error {
	if value < 1 {
		return fmt.Errorf("%s must be a positive integer, got %d", name, value)
	}
	return nil
}

// PruneKVPath keeps only the newest limit entries for one query-bearing path.
func (d *DB) PruneKVPath(pathname string, limit int64) (int64, error) {
	if !strings.HasPrefix(pathname, "/") || strings.Contains(pathname, "?") {
		return 0, fmt.Errorf("pathname must be a path without query, got %q", pathname)
	}
	if err := assertPositiveInt("limit", limit); err != nil {
		return 0, err
	}
	lo, hi := pathname+"?", pathname+"@"
	var count int64
	if err := d.stmtCountKVPath.QueryRow(lo, hi).Scan(&count); err != nil {
		return 0, err
	}
	excess := count - limit
	if excess <= 0 {
		return 0, nil
	}
	res, err := d.stmtPruneKVPath.Exec(lo, hi, excess)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func kvLimitArgs(maxEntries int64, pathLimits map[string]int64) (string, int64, error) {
	if err := assertPositiveInt("maxEntries", maxEntries); err != nil {
		return "", 0, err
	}
	for path, limit := range pathLimits {
		if err := assertPositiveInt("pathLimits["+path+"]", limit); err != nil {
			return "", 0, err
		}
	}
	encoded, err := json.Marshal(pathLimits)
	if err != nil {
		return "", 0, err
	}
	return string(encoded), maxEntries, nil
}

// PlanKVPrune sorts the cache once and records the entries over their limits.
func (d *DB) PlanKVPrune(maxEntries int64, pathLimits map[string]int64) (int64, error) {
	limitsJSON, fallback, err := kvLimitArgs(maxEntries, pathLimits)
	if err != nil {
		return 0, err
	}
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	if _, err := d.stmtClearPlan.Exec(); err != nil {
		return 0, err
	}
	res, err := d.stmtFillPlan.Exec(limitsJSON, fallback)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// RunKVPrunePlan deletes up to batchSize planned entries.
func (d *DB) RunKVPrunePlan(batchSize int64) (removed int64, done bool, err error) {
	if err := assertPositiveInt("batchSize", batchSize); err != nil {
		return 0, false, err
	}
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	tx, err := d.pruneConn.BeginTx(context.Background(), nil)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()
	res, err := tx.Stmt(d.stmtRunPlan).Exec(batchSize)
	if err != nil {
		return 0, false, err
	}
	removed, _ = res.RowsAffected()
	shifted, err := tx.Stmt(d.stmtShiftPlan).Exec(batchSize)
	if err != nil {
		return 0, false, err
	}
	shiftedCount, _ := shifted.RowsAffected()
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return removed, shiftedCount < batchSize, nil
}

// HealthCheck verifies that SQLite still answers queries.
func (d *DB) HealthCheck() error {
	var one int
	if err := d.stmtHealth.QueryRow().Scan(&one); err != nil {
		return err
	}
	if one != 1 {
		return errors.New("unexpected health check result")
	}
	return nil
}

// Checkpoint folds the WAL back into the main database file.
func (d *DB) Checkpoint() error {
	_, err := d.sql.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	return err
}

// Stats aggregates database state for /api/status.
func (d *DB) Stats() (Stats, error) {
	stats := Stats{
		DBPath: d.path,
		DBDir:  d.dir,
		Endpoints: map[string]EndpointStat{
			"skipSegments":   {},
			"videoLabels":    {},
			"lockCategories": {},
			"portVideo":      {},
		},
		Meta: map[string]string{},
	}
	rows, err := d.stmtCountSnaps.Query()
	if err != nil {
		return stats, err
	}
	for rows.Next() {
		var endpoint string
		var count, items int64
		if err := rows.Scan(&endpoint, &count, &items); err != nil {
			rows.Close()
			return stats, err
		}
		stats.Endpoints[endpoint] = EndpointStat{Prefixes: count, Items: items}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return stats, err
	}
	rows.Close()

	if info, err := os.Stat(d.path); err == nil {
		stats.DBBytes = info.Size()
	}
	if info, err := os.Stat(d.path + "-wal"); err == nil {
		stats.WALBytes = info.Size()
	}
	if err := d.stmtCountLocal.QueryRow().Scan(&stats.LocalSegments); err != nil {
		return stats, err
	}
	if err := d.stmtCountKV.QueryRow().Scan(&stats.KVEntries); err != nil {
		return stats, err
	}
	metaRows, err := d.stmtAllMeta.Query()
	if err != nil {
		return stats, err
	}
	defer metaRows.Close()
	for metaRows.Next() {
		var key, value string
		if err := metaRows.Scan(&key, &value); err != nil {
			return stats, err
		}
		stats.Meta[key] = value
	}
	return stats, metaRows.Err()
}

// Close checkpoints and releases every connection.
func (d *DB) Close() error {
	var err error
	d.closeOnce.Do(func() {
		_ = d.Checkpoint()
		if d.pruneConn != nil {
			_ = d.pruneConn.Close()
		}
		err = d.sql.Close()
	})
	return err
}

// Now is the millisecond timestamp used throughout the schema.
func Now() int64 { return time.Now().UnixMilli() }
