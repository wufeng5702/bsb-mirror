package importer

import (
	"archive/zip"
	"os"
	"path/filepath"
	"testing"

	"github.com/wufeng5702/bsb-mirror/internal/store"
)

func openTestDB(t *testing.T, dir string) *store.DB {
	t.Helper()
	db, err := store.Open(filepath.Join(dir, "data", "bsb-mirror.sqlite"),
		store.ResolveTuning(func(string) string { return "" }))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

const sponsorHeader = "videoID,cid,startTime,endTime,votes,locked,UUID,userID,timeSubmitted,views,category,actionType,service,videoDuration,hidden,shadowHidden,hashedVideoID,description"

func TestImportCSVDirectory(t *testing.T) {
	root := t.TempDir()
	csvDir := filepath.Join(root, "csv")
	if err := os.MkdirAll(csvDir, 0o755); err != nil {
		t.Fatal(err)
	}
	visible := "BV1CsvVisible"
	hidden := "BV1CsvHidden"
	hash := store.HashHex(visible)

	sponsor := sponsorHeader + "\r\n" +
		visible + ",777,12.5,33.0,5,0," + repeat("e", 65) + ",user1,1700000000000,10,sponsor,skip,YouTube,300,0,0," + hash + ",\"quoted, desc\"\r\n" +
		hidden + ",888,1.0,5.0,-3,0," + repeat("f", 65) + ",user2,1700000000000,1,sponsor,skip,YouTube,100,0,0," + store.HashHex(hidden) + ",downvoted\r\n" +
		visible + ",777,40.0,50.0,1,0," + repeat("1", 65) + ",user3,1700000000000,2,intro,skip,YouTube,300,1,0," + hash + ",hidden\r\n"
	if err := os.WriteFile(filepath.Join(csvDir, "sponsorTimes.csv"), []byte("\uFEFF"+sponsor), 0o644); err != nil {
		t.Fatal(err)
	}
	lock := "videoID,category,actionType,reason,hashedVideoID\n" +
		visible + ",sponsor,skip,all marked," + hash + "\n"
	if err := os.WriteFile(filepath.Join(csvDir, "lockCategories.csv"), []byte(lock), 0o644); err != nil {
		t.Fatal(err)
	}

	db := openTestDB(t, root)
	summary, err := ImportPath(csvDir, db)
	if err != nil {
		t.Fatalf("import: %v", err)
	}
	if summary.SegmentsRead != 3 || summary.SegmentsImported != 1 {
		t.Fatalf("segment summary = %+v", summary)
	}
	if summary.LocksRead != 1 || summary.LocksImported != 1 || summary.LockPrefixes != 1 {
		t.Fatalf("lock summary = %+v", summary)
	}
	if summary.VideosImported != 1 || summary.SegmentPrefixes != 1 {
		t.Fatalf("flush summary = %+v", summary)
	}

	prefix := store.VideoPrefix4(visible)
	snap, err := db.GetPrefixSnapshot("skipSegments", prefix)
	if err != nil || snap == nil {
		t.Fatalf("skip snapshot: %+v, %v", snap, err)
	}
	if len(snap.Items) != 1 {
		t.Fatalf("skip items = %d", len(snap.Items))
	}
	video := snap.Items[0].(map[string]any)
	if video["videoID"] != visible {
		t.Fatalf("videoID = %v", video["videoID"])
	}
	segments := video["segments"].([]any)
	segment := segments[0].(map[string]any)
	if segment["description"] != "quoted, desc" {
		t.Fatalf("description = %v", segment["description"])
	}
	if segment["category"] != "sponsor" || segment["actionType"] != "skip" {
		t.Fatalf("segment = %+v", segment)
	}

	lockSnap, err := db.GetPrefixSnapshot("lockCategories", prefix)
	if err != nil || lockSnap == nil {
		t.Fatalf("lock snapshot: %+v, %v", lockSnap, err)
	}
	lockItem := lockSnap.Items[0].(map[string]any)
	categories := lockItem["categories"].([]any)
	if len(categories) != 1 || categories[0] != "sponsor" {
		t.Fatalf("categories = %v", categories)
	}
	if db.GetMeta("last_csv_import_at", "") == "" {
		t.Fatal("last_csv_import_at not set")
	}
}

func TestImportZipNested(t *testing.T) {
	root := t.TempDir()
	zipPath := filepath.Join(root, "database.zip")
	file, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(file)
	entry, err := zw.Create("database/sponsorTimes.csv")
	if err != nil {
		t.Fatal(err)
	}
	video := "BV1ZipVideo"
	content := sponsorHeader + "\n" +
		video + ",1,1.5,2.5,0,0," + repeat("a", 65) + ",u,1,0,sponsor,skip,YouTube,10,0,0,," + "zip description\n"
	if _, err := entry.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	db := openTestDB(t, root)
	summary, err := ImportPath(zipPath, db)
	if err != nil {
		t.Fatalf("import zip: %v", err)
	}
	if summary.SegmentsImported != 1 {
		t.Fatalf("summary = %+v", summary)
	}
	snap, _ := db.GetPrefixSnapshot("skipSegments", store.VideoPrefix4(video))
	if snap == nil || len(snap.Items) != 1 {
		t.Fatalf("snapshot = %+v", snap)
	}
}

func TestImportRejectsUnknownInput(t *testing.T) {
	root := t.TempDir()
	db := openTestDB(t, root)
	file := filepath.Join(root, "notes.txt")
	if err := os.WriteFile(file, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ImportPath(file, db); err == nil {
		t.Fatal("expected error for non-zip file")
	}
	empty := filepath.Join(root, "empty")
	if err := os.MkdirAll(empty, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := ImportPath(empty, db); err == nil {
		t.Fatal("expected error for empty directory")
	}
}

func repeat(value string, count int) string {
	out := make([]byte, 0, len(value)*count)
	for i := 0; i < count; i++ {
		out = append(out, value...)
	}
	return string(out)
}
