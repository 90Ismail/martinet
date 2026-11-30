package parquet

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// DeltaInt is DELTA_BINARY_PACKED. It stores the first value, then the
// difference between each value and the one before it. Differences are
// grouped into blocks of 128; each block subtracts its smallest difference
// (so everything is >= 0) and bit-packs the rest in 4 miniblocks of 32, each
// with just enough bits for its largest value.
//
//	header  uvarint(128) uvarint(4) uvarint(count) zigzag(first value)
//	block   zigzag(min delta) | 4 bit widths, 1 byte each | miniblocks
//
// Sorted timestamps 10ms apart cost ~4 bits each instead of 64.
type DeltaInt struct{}

const (
	blockSize      = 128
	miniblocks     = 4
	miniblockSize  = blockSize / miniblocks
	maxDecodeCount = 1 << 31
)

func (DeltaInt) Name() string { return "DELTA_BINARY_PACKED" }

func (DeltaInt) Encode(dst []byte, v []int64) []byte {
	dst = binary.AppendUvarint(dst, blockSize)
	dst = binary.AppendUvarint(dst, miniblocks)
	dst = binary.AppendUvarint(dst, uint64(len(v)))
	if len(v) == 0 {
		return binary.AppendVarint(dst, 0)
	}
	dst = binary.AppendVarint(dst, v[0])
	var deltas [blockSize]uint64
	for start := 1; start < len(v); start += blockSize {
		n := min(blockSize, len(v)-start)
		minDelta := int64(math.MaxInt64)
		for i := range n {
			minDelta = min(minDelta, v[start+i]-v[start+i-1]) // wraps on overflow, as the spec allows
		}
		for i := range n {
			deltas[i] = uint64(v[start+i] - v[start+i-1] - minDelta)
		}
		dst = binary.AppendVarint(dst, minDelta)
		widths := len(dst)
		dst = append(dst, zeros[:miniblocks]...) // unused miniblocks keep width 0 and no data
		for m := 0; m*miniblockSize < n; m++ {
			part := deltas[m*miniblockSize : min((m+1)*miniblockSize, n)]
			var or uint64
			for _, d := range part {
				or |= d
			}
			w := uint(bits.Len64(or))
			dst[widths+m] = byte(w)
			dst = appendPacked(dst, part, w)
			dst = append(dst, zeros[:miniblockSize*int(w)/8-(len(part)*int(w)+7)/8]...) // pad to a full miniblock
		}
	}
	return dst
}

func (DeltaInt) Decode(src []byte, n int) ([]int64, error) {
	v, rest, err := decodeDelta(src)
	if err != nil || len(v) != n || len(rest) != 0 {
		return nil, ErrCorrupt
	}
	return v, nil
}

// decodeDelta reads one DELTA_BINARY_PACKED run and returns what follows it.
func decodeDelta(src []byte) ([]int64, []byte, error) {
	r := reader{b: src}
	size, mbs, count, first := r.uvarint(), r.uvarint(), r.uvarint(), r.varint()
	if r.err != nil || size == 0 || size%128 != 0 || mbs == 0 || size%mbs != 0 || (size/mbs)%32 != 0 ||
		count > maxDecodeCount || size > 1<<16 {
		return nil, nil, ErrCorrupt
	}
	if count == 0 {
		return nil, r.b, nil
	}
	per := int(size / mbs)
	out := make([]int64, 1, min(count, 1<<16))
	out[0] = first
	buf := make([]uint64, per)
	for uint64(len(out)) < count {
		minDelta := r.varint()
		widths := r.next(mbs)
		if r.err != nil {
			return nil, nil, r.err
		}
		for m := 0; m < int(mbs) && uint64(len(out)) < count; m++ {
			w := uint(widths[m])
			if w > 64 {
				return nil, nil, ErrCorrupt
			}
			data := r.next(uint64(per) * uint64(w) / 8)
			if r.err != nil {
				return nil, nil, r.err
			}
			if err := unpack(data, buf, w); err != nil {
				return nil, nil, err
			}
			for _, d := range buf[:min(per, int(count)-len(out))] {
				out = append(out, out[len(out)-1]+minDelta+int64(d))
			}
		}
	}
	return out, r.b, nil
}

// DeltaLengthString is DELTA_LENGTH_BYTE_ARRAY: every length, delta-packed,
// then all the bytes back to back with nothing in between.
type DeltaLengthString struct{}

func (DeltaLengthString) Name() string { return "DELTA_LENGTH_BYTE_ARRAY" }

func (DeltaLengthString) Encode(dst []byte, v []string) []byte {
	lens := make([]int64, len(v))
	for i, s := range v {
		lens[i] = int64(len(s))
	}
	dst = DeltaInt{}.Encode(dst, lens)
	for _, s := range v {
		dst = append(dst, s...)
	}
	return dst
}

func (DeltaLengthString) Decode(src []byte, n int) ([]string, error) {
	out, rest, err := decodeDeltaLength(src, n)
	if err != nil || len(rest) != 0 {
		return nil, ErrCorrupt
	}
	return out, nil
}

func decodeDeltaLength(src []byte, n int) ([]string, []byte, error) {
	lens, rest, err := decodeDelta(src)
	if err != nil || len(lens) != n {
		return nil, nil, ErrCorrupt
	}
	var total uint64
	for _, l := range lens {
		if l < 0 {
			return nil, nil, ErrCorrupt
		}
		total += uint64(l)
	}
	if total > uint64(len(rest)) {
		return nil, nil, ErrCorrupt
	}
	all := string(rest[:total]) // one allocation; every value is a slice of it
	out := make([]string, n)
	for i, l := range lens {
		out[i], all = all[:l], all[l:]
	}
	return out, rest[total:], nil
}

// DeltaString is DELTA_BYTE_ARRAY (incremental encoding): for each value,
// how many leading bytes it shares with the previous one (delta-packed),
// then only the rest of it, as DELTA_LENGTH_BYTE_ARRAY. Sorted keys and ids
// with a common prefix shrink the most.
type DeltaString struct{}

func (DeltaString) Name() string { return "DELTA_BYTE_ARRAY" }

func (DeltaString) Encode(dst []byte, v []string) []byte {
	prefixes := make([]int64, len(v))
	suffixes := make([]string, len(v))
	prev := ""
	for i, s := range v {
		p := 0
		for p < len(s) && p < len(prev) && s[p] == prev[p] {
			p++
		}
		prefixes[i], suffixes[i], prev = int64(p), s[p:], s
	}
	return DeltaLengthString{}.Encode(DeltaInt{}.Encode(dst, prefixes), suffixes)
}

func (DeltaString) Decode(src []byte, n int) ([]string, error) {
	prefixes, rest, err := decodeDelta(src)
	if err != nil || len(prefixes) != n {
		return nil, ErrCorrupt
	}
	suffixes, rest, err := decodeDeltaLength(rest, n)
	if err != nil || len(rest) != 0 {
		return nil, ErrCorrupt
	}
	out := make([]string, n)
	prev := ""
	for i, p := range prefixes {
		if p < 0 || p > int64(len(prev)) {
			return nil, ErrCorrupt
		}
		out[i] = prev[:p] + suffixes[i]
		prev = out[i]
	}
	return out, nil
}
