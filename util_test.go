package main

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
)

func TestRelKey(t *testing.T) {
	cases := []struct {
		key, prefix, rel string
		ok               bool
	}{
		{"a/b.zip", "", "a/b.zip", true},
		{"data", "data", "data", true}, // 单个对象
		{"dir/file.zip", "dir/file.zip", "file.zip", true},
		{"data/x/y", "data", "x/y", true},
		{"data2/x", "data", "", false}, // 前缀不在目录边界上
		{"data_bak", "data", "", false},
		{"other/x", "data", "", false},
	}
	for _, c := range cases {
		rel, ok := relKey(c.key, c.prefix)
		if rel != c.rel || ok != c.ok {
			t.Errorf("relKey(%q, %q) = %q, %v; want %q, %v", c.key, c.prefix, rel, ok, c.rel, c.ok)
		}
	}
}

func TestTargetKey(t *testing.T) {
	cases := map[[2]string]string{
		{"", "a/b"}:      "a/b",
		{"to", "a/b"}:    "to/a/b",
		{"to/", "f.zip"}: "to/f.zip",
	}
	for in, want := range cases {
		if got := targetKey(in[0], in[1]); got != want {
			t.Errorf("targetKey(%q, %q) = %q; want %q", in[0], in[1], got, want)
		}
	}
}

func TestSafeLocalPath(t *testing.T) {
	root := t.TempDir()
	if p, err := safeLocalPath(root, "a/b/c.txt"); err != nil || p != filepath.Join(root, "a", "b", "c.txt") {
		t.Errorf("normal path: %q, %v", p, err)
	}
	if p, err := safeLocalPath(root+string(os.PathSeparator), "x.txt"); err != nil || p != filepath.Join(root, "x.txt") {
		t.Errorf("root with separator: %q, %v", p, err)
	}
	for _, bad := range []string{"../evil", "a/../../evil", ".."} {
		if _, err := safeLocalPath(root, bad); err == nil {
			t.Errorf("safeLocalPath(%q) should fail", bad)
		}
	}
	// "..x" 不是上级目录
	if _, err := safeLocalPath(root, "..x/file"); err != nil {
		t.Errorf("..x should be allowed: %v", err)
	}
}

func TestSplitAndPartSize(t *testing.T) {
	const mb = 1024 * 1024
	fi := FileInfo{Size: 12 * mb}
	idx, chunk := split(fi, 5*mb)
	if len(idx) != 3 || chunk != 5*mb {
		t.Fatalf("split = %v, %d", idx, chunk)
	}
	var total int64
	for i := range idx {
		total += partSize(idx, i, chunk, fi.Size)
	}
	if total != fi.Size {
		t.Errorf("sum of parts %d != size %d", total, fi.Size)
	}
	if partSize(idx, 2, chunk, fi.Size) != 2*mb {
		t.Errorf("last part size wrong")
	}

	// 超过 10000 个分片时自动放大分片
	big := FileInfo{Size: 10001 * 5 * mb}
	idx, chunk = split(big, 5*mb)
	if len(idx) > 10000 {
		t.Errorf("too many parts: %d", len(idx))
	}
	total = 0
	for i := range idx {
		total += partSize(idx, i, chunk, big.Size)
	}
	if total != big.Size {
		t.Errorf("sum of parts %d != size %d", total, big.Size)
	}
}

func TestPartsMatch(t *testing.T) {
	const mb = 1024 * 1024
	fi := FileInfo{Size: 12 * mb}
	idx, chunk := split(fi, 5*mb)
	ok := []PartInfo{{PartNumber: 1, Size: 5 * mb}, {PartNumber: 3, Size: 2 * mb}}
	if !partsMatch(ok, idx, chunk, fi.Size) {
		t.Error("matching parts reported as mismatch")
	}
	// chunk-size 改变过：已有分片大小不一致
	if partsMatch([]PartInfo{{PartNumber: 1, Size: 8 * mb}}, idx, chunk, fi.Size) {
		t.Error("different part size should not match")
	}
	// 分片编号超出范围
	if partsMatch([]PartInfo{{PartNumber: 4, Size: 5 * mb}}, idx, chunk, fi.Size) {
		t.Error("out of range part number should not match")
	}
}

func TestIgnoreList(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "ignore.txt")
	if err := os.WriteFile(p, []byte("test2/\n\n  \n/test1\n"), 0644); err != nil {
		t.Fatal(err)
	}
	old := cfg.IgnoreListPath
	cfg.IgnoreListPath = p
	defer func() { cfg.IgnoreListPath = old }()

	list := getIgnoreList()
	if len(list) != 2 {
		t.Fatalf("blank lines must be skipped, got %d entries", len(list))
	}
	for _, k := range []string{"test2/abc.zip", "test1", "test1.zip", "test1/abc", "test2/cde/efg"} {
		if !isIgnored(k, list) {
			t.Errorf("%q should be ignored", k)
		}
	}
	for _, k := range []string{"test3/test1", "test3/test2/", "abc"} {
		if isIgnored(k, list) {
			t.Errorf("%q should not be ignored", k)
		}
	}
}

func TestEncodeEventKeyRoundTrip(t *testing.T) {
	for _, k := range []string{"a b/c+d.txt", "100%/x", "中文/文件 1.zip", "a/b/c", "x?y=z&w"} {
		enc := encodeEventKey(k)
		dec, err := url.QueryUnescape(enc)
		if err != nil || dec != k {
			t.Errorf("round trip %q -> %q -> %q, %v", k, enc, dec, err)
		}
	}
}

func TestCompareS3Objects(t *testing.T) {
	obj := func(k string, size int64) *s3.Object { return &s3.Object{Key: aws.String(k), Size: aws.Int64(size)} }
	fromList := []*s3.Object{
		obj("src/a.txt", 1),
		obj("src/b c+.txt", 2),
		obj("src/same.txt", 3),
		obj("src/diff.txt", 4),
		obj("src/dir/", 0),
		obj("src/skip/x", 5),
		obj("src2/other.txt", 6), // 不在 src 目录下
	}
	toList := []*s3.Object{
		obj("dst/same.txt", 3),
		obj("dst/diff.txt", 40),
	}
	skip := "src/skip/"
	jobs, size := compareS3Objects(fromList, toList, []*string{&skip}, BInfo{bucket: "from", prefix: "src"}, BInfo{bucket: "to", prefix: "dst"})

	got := map[string]int64{}
	for _, j := range jobs {
		b, _ := json.Marshal(j)
		var m Message
		json.Unmarshal(b, &m)
		k, err := url.QueryUnescape(m.Records[0].S3.Object.Key)
		if err != nil {
			t.Fatal(err)
		}
		got[k] = m.Records[0].S3.Object.Size
	}
	want := map[string]int64{"src/a.txt": 1, "src/b c+.txt": 2, "src/diff.txt": 4}
	if len(got) != len(want) {
		t.Fatalf("jobs = %v; want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("job %q size %d; want %d", k, got[k], v)
		}
	}
	if size != 7 {
		t.Errorf("total size %d; want 7", size)
	}
}
