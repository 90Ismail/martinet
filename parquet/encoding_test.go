package parquet

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// Shapes of data worth checking, including the awkward edges: empty, one
// value, extremes that overflow a naive delta, and sizes off a block edge.
func intCases() map[string][]int64 {
	r := rand.New(rand.NewPCG(1, 2))
	sorted, random, few := make([]int64, 1000), make([]int64, 1000), make([]int64, 1000)
	t := int64(1_763_000_000_000)
	for i := range sorted {
		t += r.Int64N(20)
		sorted[i], random[i], few[i] = t, r.Int64(), []int64{204, 503, 410}[r.IntN(3)]
	}
	return map[string][]int64{
		"empty": {}, "one": {42}, "negative": {-5, -1, -300, 7},
		"extremes":  {math.MinInt64, math.MaxInt64, 0, math.MinInt64, -1},
		"constant":  slices.Repeat([]int64{7}, 300),
		"sorted":    sorted,
		"random":    random,
		"few":       few,
		"block+1":   sorted[:129],
		"partial":   sorted[:33],
		"run-split": append(slices.Repeat([]int64{1}, 13), slices.Repeat([]int64{2}, 20)...),
	}
}

func stringCases() map[string][]string {
	r := rand.New(rand.NewPCG(3, 4))
	ids, hosts, random := make([]string, 500), make([]string, 500), make([]string, 500)
	for i := range ids {
		ids[i] = fmt.Sprintf("evt_0193a1b2c%04x%016x:sub_%03d", i, r.Uint64(), r.IntN(5))
		hosts[i] = fmt.Sprintf("hooks%d.example.com", r.IntN(7))
		b := make([]byte, r.IntN(40))
		for j := range b {
			b[j] = byte(r.UintN(256))
		}
		random[i] = string(b)
	}
	return map[string][]string{
		"empty": {}, "one": {"x"}, "blanks": {"", "", "a", ""},
		"ids": ids, "hosts": hosts, "random": random,
		"prefixes": {"a", "ab", "abc", "ab", "b", "", "bcd"},
	}
}

func TestIntRoundTrip(t *testing.T) {
	for _, enc := range IntEncodings {
		for name, v := range intCases() {
			got, err := enc.Decode(enc.Encode(nil, v), len(v))
			if err != nil || !slices.Equal(got, v) {
				t.Errorf("%s/%s: err=%v, got %v", enc.Name(), name, err, got)
			}
		}
	}
}

func TestStringRoundTrip(t *testing.T) {
	for _, enc := range StringEncodings {
		for name, v := range stringCases() {
			got, err := enc.Decode(enc.Encode(nil, v), len(v))
			if err != nil || !slices.Equal(got, v) {
				t.Errorf("%s/%s: err=%v, got %q", enc.Name(), name, err, got)
			}
		}
	}
}

// Every truncation of a valid encoding must fail cleanly, never panic.
func TestTruncatedInputIsAnError(t *testing.T) {
	v, s := intCases()["sorted"][:200], stringCases()["ids"][:50]
	for _, enc := range IntEncodings {
		b := enc.Encode(nil, v)
		for cut := range len(b) {
			if _, err := enc.Decode(b[:cut], len(v)); err == nil {
				t.Fatalf("%s: decoded %d of %d bytes without error", enc.Name(), cut, len(b))
			}
		}
	}
	for _, enc := range StringEncodings {
		b := enc.Encode(nil, s)
		for cut := range len(b) {
			if _, err := enc.Decode(b[:cut], len(s)); err == nil {
				t.Fatalf("%s: decoded %d of %d bytes without error", enc.Name(), cut, len(b))
			}
		}
	}
}

func TestEncodingsBeatPlainWhereTheyShould(t *testing.T) {
	ints, strs := intCases(), stringCases()
	plainInts := len(PlainInt{}.Encode(nil, ints["sorted"]))
	if d := len(DeltaInt{}.Encode(nil, ints["sorted"])); d*8 > plainInts {
		t.Errorf("delta on sorted timestamps: %d bytes vs plain %d", d, plainInts)
	}
	if d := len(DictString{}.Encode(nil, strs["hosts"])); d*5 > len(PlainString{}.Encode(nil, strs["hosts"])) {
		t.Errorf("dictionary on 7 hosts is only %d bytes smaller", d)
	}
	if d, l := len(DeltaString{}.Encode(nil, strs["ids"])), len(DeltaLengthString{}.Encode(nil, strs["ids"])); d >= l {
		t.Errorf("prefix sharing did not help ids: %d vs %d", d, l)
	}
}
