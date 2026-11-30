package parquet

// A column file is the smallest useful columnar layout:
//
//	"MCOL" | column 0 | column 1 | ... | footer (JSON) | uint32 footer size | "MCOL"
//
// Like Parquet, the footer goes last, so a writer can stream columns out
// without knowing their sizes up front. A reader seeks to the end, reads the
// footer, then fetches only the columns a query needs. Each column is
// encoded with whichever encoding came out smallest for it.

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
)

const magic = "MCOL"

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Column is one column of values; set exactly one of Ints or Strings.
type Column struct {
	Name    string
	Ints    []int64
	Strings []string
}

// ColumnMeta is a column's footer entry.
type ColumnMeta struct {
	Name     string `json:"name"`
	Kind     string `json:"kind"` // "int" or "string"
	Encoding string `json:"encoding"`
	Rows     int    `json:"rows"`
	Offset   int64  `json:"offset"`
	Size     int64  `json:"size"`
	CRC      uint32 `json:"crc"` // CRC32C of the encoded bytes
}

// Smallest encodes c with every encoding that fits its type and keeps the
// smallest result.
func Smallest(c Column) (ColumnMeta, []byte) {
	m := ColumnMeta{Name: c.Name, Kind: "int", Rows: len(c.Ints)}
	var best []byte
	keep := func(name string, b []byte) {
		if best == nil || len(b) < len(best) {
			m.Encoding, best = name, b
		}
	}
	if c.Strings != nil {
		m.Kind, m.Rows = "string", len(c.Strings)
		for _, e := range StringEncodings {
			keep(e.Name(), e.Encode(nil, c.Strings))
		}
	} else {
		for _, e := range IntEncodings {
			keep(e.Name(), e.Encode(nil, c.Ints))
		}
	}
	m.Size, m.CRC = int64(len(best)), crc32.Checksum(best, castagnoli)
	return m, best
}

// WriteFile writes cols as a column file and returns their footer entries.
func WriteFile(w io.Writer, cols []Column) ([]ColumnMeta, error) {
	if _, err := io.WriteString(w, magic); err != nil {
		return nil, err
	}
	off := int64(len(magic))
	metas := make([]ColumnMeta, 0, len(cols))
	for _, c := range cols {
		m, b := Smallest(c)
		m.Offset = off
		if _, err := w.Write(b); err != nil {
			return nil, err
		}
		off += m.Size
		metas = append(metas, m)
	}
	footer, _ := json.Marshal(metas)
	footer = binary.LittleEndian.AppendUint32(footer, uint32(len(footer)))
	if _, err := w.Write(append(footer, magic...)); err != nil {
		return nil, err
	}
	return metas, nil
}

// File reads a column file one column at a time.
type File struct {
	r         io.ReaderAt
	Columns   []ColumnMeta
	BytesRead int64 // footer plus every column fetched so far
}

func OpenFile(r io.ReaderAt, size int64) (*File, error) {
	tail := make([]byte, 8)
	if size < 2*int64(len(magic))+4 {
		return nil, ErrCorrupt
	}
	if _, err := r.ReadAt(tail, size-8); err != nil {
		return nil, err
	}
	n := int64(binary.LittleEndian.Uint32(tail))
	if string(tail[4:]) != magic || n > size-12 {
		return nil, ErrCorrupt
	}
	footer := make([]byte, n)
	if _, err := r.ReadAt(footer, size-8-n); err != nil {
		return nil, err
	}
	f := &File{r: r, BytesRead: n + 8}
	if err := json.Unmarshal(footer, &f.Columns); err != nil {
		return nil, ErrCorrupt
	}
	return f, nil
}

func (f *File) fetch(name, kind string) (ColumnMeta, []byte, error) {
	for _, m := range f.Columns {
		if m.Name != name {
			continue
		}
		if m.Kind != kind {
			return m, nil, fmt.Errorf("column %s holds %ss, not %ss", name, m.Kind, kind)
		}
		b := make([]byte, m.Size)
		if _, err := f.r.ReadAt(b, m.Offset); err != nil {
			return m, nil, err
		}
		f.BytesRead += m.Size
		if crc32.Checksum(b, castagnoli) != m.CRC {
			return m, nil, fmt.Errorf("column %s: %w (checksum)", name, ErrCorrupt)
		}
		return m, b, nil
	}
	return ColumnMeta{}, nil, fmt.Errorf("no column %q", name)
}

func (f *File) Ints(name string) ([]int64, error) {
	m, b, err := f.fetch(name, "int")
	if err != nil {
		return nil, err
	}
	for _, e := range IntEncodings {
		if e.Name() == m.Encoding {
			return e.Decode(b, m.Rows)
		}
	}
	return nil, fmt.Errorf("column %s: unknown encoding %s", name, m.Encoding)
}

func (f *File) Strings(name string) ([]string, error) {
	m, b, err := f.fetch(name, "string")
	if err != nil {
		return nil, err
	}
	for _, e := range StringEncodings {
		if e.Name() == m.Encoding {
			return e.Decode(b, m.Rows)
		}
	}
	return nil, fmt.Errorf("column %s: unknown encoding %s", name, m.Encoding)
}
