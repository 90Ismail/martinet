package parquet

import (
	"encoding/binary"
	"math/bits"
)

var zeros [miniblockSize * 64 / 8]byte // padding, at most one full 64-bit miniblock

func bitWidth(maxValue uint64) uint { return uint(bits.Len64(maxValue)) }

// appendPacked packs each value into width bits, least significant bit
// first, and writes ceil(len(v)*width/8) bytes.
func appendPacked(dst []byte, v []uint64, width uint) []byte {
	if width == 0 {
		return dst
	}
	var acc uint64 // pending bits, oldest in the low end
	var n uint     // how many of them (always < 64)
	for _, x := range v {
		if width < 64 {
			x &= 1<<width - 1
		}
		acc |= x << n
		if n+width < 64 {
			n += width
			continue
		}
		dst = binary.LittleEndian.AppendUint64(dst, acc)
		acc = x >> (64 - n) // the part of x that did not fit (0 if it all did)
		n = n + width - 64
	}
	for ; n > 0; n -= min(n, 8) {
		dst = append(dst, byte(acc))
		acc >>= 8
	}
	return dst
}

// unpack is the inverse of appendPacked for len(out) values.
func unpack(src []byte, out []uint64, width uint) error {
	if len(src) < (len(out)*int(width)+7)/8 {
		return ErrCorrupt
	}
	if width == 0 {
		clear(out)
		return nil
	}
	var word [16]byte
	for i := range out {
		bit := uint(i) * width
		copy(word[:], src[bit/8:]) // up to 16 bytes: enough for any 64-bit value at any bit offset
		lo, hi := binary.LittleEndian.Uint64(word[:8]), binary.LittleEndian.Uint64(word[8:])
		s := bit % 8
		x := lo >> s
		if s > 0 {
			x |= hi << (64 - s)
		}
		if width < 64 {
			x &= 1<<width - 1
		}
		out[i] = x
	}
	return nil
}

// appendHybrid writes the RLE / bit-packing hybrid that Parquet uses for
// dictionary indices. A run of 8 or more equal values becomes one RLE run
// (a header and the value once); everything else is bit-packed in groups of
// 8. Only the very last group may be padded.
//
//	RLE run       uvarint(count << 1)       value in ceil(width/8) bytes
//	bit-packed    uvarint(groups << 1 | 1)  groups*8 values, width bits each
func appendHybrid(dst []byte, v []uint64, width uint) []byte {
	valueBytes := int(width+7) / 8
	for i := 0; i < len(v); {
		if r := runLen(v, i, len(v)); r >= 8 {
			dst = binary.AppendUvarint(dst, uint64(r)<<1)
			for b := range valueBytes {
				dst = append(dst, byte(v[i]>>(8*b)))
			}
			i += r
			continue
		}
		j := i + 8 // keep bit-packing until a long run starts on a group boundary
		for j < len(v) && runLen(v, j, j+8) < 8 {
			j += 8
		}
		group := v[i:min(j, len(v))]
		groups := (len(group) + 7) / 8
		dst = binary.AppendUvarint(dst, uint64(groups)<<1|1)
		dst = appendPacked(dst, group, width)
		dst = append(dst, zeros[:groups*int(width)-(len(group)*int(width)+7)/8]...)
		i += len(group)
	}
	return dst
}

// runLen counts equal values starting at v[i], looking no further than end.
func runLen(v []uint64, i, end int) int {
	end = min(end, len(v))
	j := i + 1
	for j < end && v[j] == v[i] {
		j++
	}
	return j - i
}

func decodeHybrid(src []byte, out []uint64, width uint) error {
	valueBytes := int(width+7) / 8
	for k := 0; k < len(out); {
		h, m := binary.Uvarint(src)
		if m <= 0 || h>>1 == 0 || h>>1 > 1<<28 {
			return ErrCorrupt
		}
		src = src[m:]
		if h&1 == 0 { // RLE run
			if len(src) < valueBytes {
				return ErrCorrupt
			}
			var x uint64
			for b := range valueBytes {
				x |= uint64(src[b]) << (8 * b)
			}
			src = src[valueBytes:]
			for r := int(h >> 1); r > 0 && k < len(out); r-- {
				out[k] = x
				k++
			}
			continue
		}
		groups := int(h >> 1)
		size := groups * int(width) // 8 values * width bits = width bytes per group
		if len(src) < size {
			return ErrCorrupt
		}
		take := min(groups*8, len(out)-k)
		if err := unpack(src[:size], out[k:k+take], width); err != nil {
			return err
		}
		k += take
		src = src[size:]
	}
	return nil
}

// reader consumes bytes and remembers the first error.
type reader struct {
	b   []byte
	err error
}

func (r *reader) uvarint() uint64 {
	x, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.b = r.b[n:]
	return x
}

func (r *reader) varint() int64 {
	x, n := binary.Varint(r.b) // zigzag, as Parquet's spec asks
	if n <= 0 {
		r.fail()
		return 0
	}
	r.b = r.b[n:]
	return x
}

func (r *reader) next(n uint64) []byte {
	if r.err != nil || n > uint64(len(r.b)) {
		r.fail()
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}

func (r *reader) fail() {
	r.err = ErrCorrupt
	r.b = nil
}
