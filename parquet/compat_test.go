package parquet

// Is this really Parquet, or just something that round-trips with itself?
// Each test hands our bytes to parquet-go (an independent implementation)
// and decodes parquet-go's bytes with ours.

import (
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/delta"
	"github.com/parquet-go/parquet-go/encoding/plain"
	"github.com/parquet-go/parquet-go/encoding/rle"
)

// flat converts strings to parquet-go's layout: all bytes plus n+1 offsets.
func flat(v []string) ([]byte, []uint32) {
	var b []byte
	offs := []uint32{0}
	for _, s := range v {
		b = append(b, s...)
		offs = append(offs, uint32(len(b)))
	}
	return b, offs
}

func unflat(b []byte, offs []uint32) []string {
	out := []string{}
	for i := 1; i < len(offs); i++ {
		out = append(out, string(b[offs[i-1]:offs[i]]))
	}
	return out
}

type refInts interface {
	EncodeInt64(dst []byte, src []int64) ([]byte, error)
	DecodeInt64(dst []int64, src []byte) ([]int64, error)
}

type refStrings interface {
	EncodeByteArray(dst, src []byte, offsets []uint32) ([]byte, error)
	DecodeByteArray(dst, src []byte, offsets []uint32) ([]byte, []uint32, error)
}

func TestIntsMatchParquetGo(t *testing.T) {
	pairs := map[IntEncoding]refInts{PlainInt{}: &plain.Encoding{}, DeltaInt{}: &delta.BinaryPackedEncoding{}}
	for ours, ref := range pairs {
		for name, v := range intCases() {
			got, err := ref.DecodeInt64(nil, ours.Encode(nil, v))
			if err != nil || !slices.Equal(got, v) {
				t.Errorf("parquet-go reading our %s/%s: err=%v", ours.Name(), name, err)
			}
			theirs, _ := ref.EncodeInt64(nil, v)
			if got, err := ours.Decode(theirs, len(v)); err != nil || !slices.Equal(got, v) {
				t.Errorf("we read parquet-go's %s/%s: err=%v", ours.Name(), name, err)
			}
		}
	}
}

func TestStringsMatchParquetGo(t *testing.T) {
	pairs := map[StringEncoding]refStrings{
		PlainString{}:       &plain.Encoding{},
		DeltaLengthString{}: &delta.LengthByteArrayEncoding{},
		DeltaString{}:       &delta.ByteArrayEncoding{},
	}
	for ours, ref := range pairs {
		for name, v := range stringCases() {
			if len(v) == 0 {
				continue // parquet-go writes nothing at all for an empty page
			}
			b, offs, err := ref.DecodeByteArray(nil, ours.Encode(nil, v), nil)
			if err != nil || !slices.Equal(unflat(b, offs), v) {
				t.Errorf("parquet-go reading our %s/%s: err=%v", ours.Name(), name, err)
			}
			fb, fo := flat(v)
			theirs, _ := ref.EncodeByteArray(nil, fb, fo)
			if got, err := ours.Decode(theirs, len(v)); err != nil || !slices.Equal(got, v) {
				t.Errorf("we read parquet-go's %s/%s: err=%v", ours.Name(), name, err)
			}
		}
	}
}

// RLE_DICTIONARY's data page (bit width + hybrid indices) is the part with
// real format rules; the dictionary page itself is just PLAIN.
func TestDictionaryIndicesMatchParquetGo(t *testing.T) {
	ref := &rle.DictionaryEncoding{}
	for name, v := range intCases() {
		values, idx := buildDict(v)
		if len(v) == 0 {
			continue
		}
		idx32 := make([]int32, len(idx))
		for i, x := range idx {
			idx32[i] = int32(x)
		}
		got, err := ref.DecodeInt32(nil, appendIndices(nil, idx, len(values)))
		if err != nil || !slices.Equal(got[:len(v)], idx32) {
			t.Errorf("parquet-go reading our indices/%s: err=%v", name, err)
		}
		theirs, _ := ref.EncodeInt32(nil, idx32)
		if got, err := decodeIndices(theirs, len(v), len(values)); err != nil || !slices.Equal(got, idx) {
			t.Errorf("we read parquet-go's indices/%s: err=%v", name, err)
		}
	}
}
