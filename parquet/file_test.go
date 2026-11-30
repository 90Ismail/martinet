package parquet

import (
	"bytes"
	"slices"
	"testing"
)

func TestFileReadsOneColumnWithoutTheOthers(t *testing.T) {
	ints, strs := intCases(), stringCases()
	cols := []Column{
		{Name: "attempted_at_ms", Ints: ints["sorted"]},
		{Name: "http_status", Ints: ints["few"]},
		{Name: "endpoint", Strings: strs["hosts"]},
		{Name: "delivery_id", Strings: strs["ids"]},
	}
	var buf bytes.Buffer
	metas, err := WriteFile(&buf, cols)
	if err != nil {
		t.Fatal(err)
	}
	if metas[0].Encoding != "DELTA_BINARY_PACKED" || metas[2].Encoding != "RLE_DICTIONARY" {
		t.Fatalf("unexpected picks: %+v", metas)
	}

	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	hosts, err := f.Strings("endpoint")
	if err != nil || !slices.Equal(hosts, strs["hosts"]) {
		t.Fatalf("endpoint: %v", err)
	}
	if f.BytesRead*4 > int64(buf.Len()) {
		t.Fatalf("read %d of %d bytes for one small column", f.BytesRead, buf.Len())
	}
	if ts, err := f.Ints("attempted_at_ms"); err != nil || !slices.Equal(ts, ints["sorted"]) {
		t.Fatalf("attempted_at_ms: %v", err)
	}
	if _, err := f.Ints("endpoint"); err == nil {
		t.Fatal("read a string column as ints")
	}

	b := buf.Bytes()
	b[metas[1].Offset] ^= 0x10 // flip a bit inside http_status
	f, _ = OpenFile(bytes.NewReader(b), int64(len(b)))
	if _, err := f.Ints("http_status"); err == nil {
		t.Fatal("corrupt column was not caught")
	}
}
