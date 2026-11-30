// Package parquet implements the column encodings from the Apache Parquet
// spec from scratch, so they can be compared on Martinet's own data.
//
//	PLAIN                    ints, strings  the baseline: values as they are
//	RLE_DICTIONARY           ints, strings  each distinct value stored once
//	DELTA_BINARY_PACKED      ints           differences, bit-packed
//	DELTA_LENGTH_BYTE_ARRAY  strings        lengths delta-packed, bytes concatenated
//	DELTA_BYTE_ARRAY         strings        shared prefix with the previous value dropped
//
// Each encoding produces the bytes Parquet would put in one data page. The
// rest of the file format (page headers, Thrift metadata, compression) is
// left out; file.go has a much smaller container instead.
package parquet

import (
	"encoding/binary"
	"errors"
)

// ErrCorrupt means the input is truncated or not valid for the encoding.
var ErrCorrupt = errors.New("parquet: corrupt or truncated data")

// IntEncoding encodes a column of int64.
type IntEncoding interface {
	Name() string
	Encode(dst []byte, v []int64) []byte
	Decode(src []byte, n int) ([]int64, error)
}

// StringEncoding encodes a column of strings (Parquet's BYTE_ARRAY).
type StringEncoding interface {
	Name() string
	Encode(dst []byte, v []string) []byte
	Decode(src []byte, n int) ([]string, error)
}

// IntEncodings and StringEncodings list every encoding, PLAIN first.
var (
	IntEncodings    = []IntEncoding{PlainInt{}, DictInt{}, DeltaInt{}}
	StringEncodings = []StringEncoding{PlainString{}, DictString{}, DeltaLengthString{}, DeltaString{}}
)

// PlainInt: 8 bytes little-endian per value.
type PlainInt struct{}

func (PlainInt) Name() string { return "PLAIN" }

func (PlainInt) Encode(dst []byte, v []int64) []byte {
	for _, x := range v {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(x))
	}
	return dst
}

func (PlainInt) Decode(src []byte, n int) ([]int64, error) {
	if len(src) != 8*n {
		return nil, ErrCorrupt
	}
	out := make([]int64, n)
	for i := range out {
		out[i] = int64(binary.LittleEndian.Uint64(src[8*i:]))
	}
	return out, nil
}

// PlainString: a 4-byte little-endian length, then the bytes.
type PlainString struct{}

func (PlainString) Name() string { return "PLAIN" }

func (PlainString) Encode(dst []byte, v []string) []byte {
	for _, s := range v {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)))
		dst = append(dst, s...)
	}
	return dst
}

func (PlainString) Decode(src []byte, n int) ([]string, error) {
	out := make([]string, 0, n)
	for len(out) < n {
		if len(src) < 4 {
			return nil, ErrCorrupt
		}
		l := binary.LittleEndian.Uint32(src)
		if uint64(l) > uint64(len(src)-4) {
			return nil, ErrCorrupt
		}
		out = append(out, string(src[4:4+l]))
		src = src[4+l:]
	}
	if len(src) != 0 {
		return nil, ErrCorrupt
	}
	return out, nil
}

// DictInt and DictString store each distinct value once (the dictionary
// page, PLAIN) and every row as an index into it (the data page: one byte of
// bit width, then the indices in the RLE / bit-packing hybrid). Both pages
// go into one buffer here:
//
//	uvarint(distinct) | uvarint(len(dictionary page)) | dictionary page | data page
type DictInt struct{}

func (DictInt) Name() string { return "RLE_DICTIONARY" }

func (DictInt) Encode(dst []byte, v []int64) []byte {
	values, idx := buildDict(v)
	return appendDict(dst, len(values), PlainInt{}.Encode(nil, values), idx)
}

func (DictInt) Decode(src []byte, n int) ([]int64, error) {
	count, page, idx, err := splitDict(src, n)
	if err != nil {
		return nil, err
	}
	values, err := PlainInt{}.Decode(page, count)
	if err != nil {
		return nil, err
	}
	return lookup(values, idx), nil
}

type DictString struct{}

func (DictString) Name() string { return "RLE_DICTIONARY" }

func (DictString) Encode(dst []byte, v []string) []byte {
	values, idx := buildDict(v)
	return appendDict(dst, len(values), PlainString{}.Encode(nil, values), idx)
}

func (DictString) Decode(src []byte, n int) ([]string, error) {
	count, page, idx, err := splitDict(src, n)
	if err != nil {
		return nil, err
	}
	values, err := PlainString{}.Decode(page, count)
	if err != nil {
		return nil, err
	}
	return lookup(values, idx), nil
}

func buildDict[T comparable](v []T) (values []T, idx []uint64) {
	pos := make(map[T]uint64)
	idx = make([]uint64, len(v))
	for i, x := range v {
		p, ok := pos[x]
		if !ok {
			p = uint64(len(values))
			pos[x] = p
			values = append(values, x)
		}
		idx[i] = p
	}
	return values, idx
}

func appendDict(dst []byte, distinct int, page []byte, idx []uint64) []byte {
	dst = binary.AppendUvarint(dst, uint64(distinct))
	dst = binary.AppendUvarint(dst, uint64(len(page)))
	return appendIndices(append(dst, page...), idx, distinct)
}

// appendIndices is the RLE_DICTIONARY data page on its own.
func appendIndices(dst []byte, idx []uint64, distinct int) []byte {
	w := bitWidth(uint64(max(distinct, 1) - 1))
	return appendHybrid(append(dst, byte(w)), idx, w)
}

func decodeIndices(src []byte, n, distinct int) ([]uint64, error) {
	if n == 0 {
		return nil, nil
	}
	if len(src) == 0 || src[0] > 32 {
		return nil, ErrCorrupt
	}
	idx := make([]uint64, n)
	if err := decodeHybrid(src[1:], idx, uint(src[0])); err != nil {
		return nil, err
	}
	for _, i := range idx {
		if i >= uint64(distinct) {
			return nil, ErrCorrupt
		}
	}
	return idx, nil
}

func splitDict(src []byte, n int) (distinct int, page []byte, idx []uint64, err error) {
	r := reader{b: src}
	d, l := r.uvarint(), r.uvarint()
	page = r.next(l)
	if r.err != nil || d > uint64(len(page)) { // every value takes at least 4 bytes
		return 0, nil, nil, ErrCorrupt
	}
	idx, err = decodeIndices(r.b, n, int(d))
	return int(d), page, idx, err
}

func lookup[T any](values []T, idx []uint64) []T {
	out := make([]T, len(idx))
	for i, j := range idx {
		out[i] = values[j]
	}
	return out
}
