package pipeline

import (
	"fmt"
	"math"
	"math/bits"
	"sync/atomic"
	"unicode"
	"unicode/utf8"
)

// NearDupOptions configures near-duplicate removal.
type NearDupOptions struct {
	Columns   []string
	Threshold float64
	MemoryMB  int
	Shingle   int
}

// NearIndex is a MinHash LSH index of fixed size, safe to share between
// pipelines that dedupe against each other.
type NearIndex struct {
	bands, rows, shingle int
	tables               [][]atomic.Uint64
	mask                 uint64
	evicted              atomic.Int64
	sizeMB               int
}

func NewNearIndex(o NearDupOptions) (*NearIndex, error) {
	if o.Threshold <= 0 || o.Threshold > 1 {
		return nil, fmt.Errorf("near-duplicate threshold must be above 0 and at most 1, got %g", o.Threshold)
	}
	if o.MemoryMB <= 0 {
		o.MemoryMB = 256
	}
	if o.Shingle <= 0 {
		o.Shingle = 5
	}
	bands, rows := lshParams(o.Threshold)
	slots := uint64(1)
	for slots*2*8*uint64(bands) <= uint64(o.MemoryMB)<<20 {
		slots *= 2
	}
	ix := &NearIndex{bands: bands, rows: rows, shingle: o.Shingle, mask: slots - 1, sizeMB: o.MemoryMB}
	ix.tables = make([][]atomic.Uint64, bands)
	for b := range ix.tables {
		ix.tables[b] = make([]atomic.Uint64, slots)
	}
	return ix, nil
}

func lshParams(t float64) (bands, rows int) {
	best := math.Inf(1)
	for r := 1; r <= 32; r++ {
		b := 128 / r
		if b < 1 {
			break
		}
		if d := math.Abs(math.Pow(1/float64(b), 1/float64(r)) - t); d < best {
			best, bands, rows = d, b, r
		}
	}
	return bands, rows
}

const probe = 8

// Seen reports whether text is a near-duplicate of something already added,
// and adds it when it is not. Empty text is never a duplicate.
func (ix *NearIndex) Seen(text string) bool {
	sig, ok := ix.signature(text)
	return ok && ix.seenSig(sig)
}

func (ix *NearIndex) seenSig(sig []uint64) bool {
	keys := make([]uint64, ix.bands)
	for b := 0; b < ix.bands; b++ {
		h := hashSeed
		for _, m := range sig[b*ix.rows : (b+1)*ix.rows] {
			h = (h ^ m) * 1099511628211
		}
		if h = mix64(h); h == 0 {
			h = 1
		}
		keys[b] = h
		t := ix.tables[b]
		for p := uint64(0); p < probe; p++ {
			if v := t[(h+p)&ix.mask].Load(); v == h {
				return true
			} else if v == 0 {
				break
			}
		}
	}
	for b, h := range keys {
		t, placed := ix.tables[b], false
		for p := uint64(0); p < probe && !placed; p++ {
			slot := &t[(h+p)&ix.mask]
			placed = slot.CompareAndSwap(0, h)
			if !placed && slot.Load() == h {
				return true // another pipeline sharing the index just added a near-duplicate
			}
		}
		if !placed {
			t[h&ix.mask].Store(h)
			ix.evicted.Add(1)
		}
	}
	return false
}

func (ix *NearIndex) signature(text string) ([]uint64, bool) {
	const prime = 1099511628211
	k := ix.shingle
	leaving := uint64(1)
	for range k {
		leaving *= prime
	}
	recent := make([]uint64, k)
	shingles := make([]uint64, 0, len(text)/6)
	words, slot := 0, 0
	var w, h uint64
	inWord := false
	for i := 0; i <= len(text); {
		r, size, word := rune(0), 1, false
		if i < len(text) {
			if c := text[i]; c < utf8.RuneSelf {
				if c >= 'A' && c <= 'Z' {
					c |= 0x20
				}
				r, word = rune(c), c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
			} else {
				r, size = utf8.DecodeRuneInString(text[i:])
				word = unicode.IsLetter(r) || unicode.IsDigit(r)
				r = unicode.ToLower(r)
			}
		}
		if word {
			if !inWord {
				w, inWord = hashSeed, true
			}
			w = (w ^ uint64(r)) * prime
		} else if inWord {
			inWord = false
			// rolling hash of the last k words: the oldest drops out as the new one comes in
			h = h*prime - recent[slot]*leaving + w
			recent[slot] = w
			if slot++; slot == k {
				slot = 0
			}
			if words++; words >= k {
				shingles = append(shingles, h)
			}
		}
		i += size
	}
	if words == 0 {
		return nil, false
	}
	if words < k {
		shingles = append(shingles, h)
	}
	n := uint64(ix.bands * ix.rows)
	sig := make([]uint64, n)
	for i := range sig {
		sig[i] = math.MaxUint64
	}
	// Fast similarity sketching (Dahlgaard, Knudsen, Thorup 2017): a later round only wins a bin no earlier round reached.
	for round, empty := uint64(0), n; empty > 0; round++ {
		for _, h := range shingles {
			bin, v := bits.Mul64(mix64(h+round*0x9E3779B97F4A7C15), n)
			if round >= n {
				bin = round - n // from here on each round fills one bin, so the loop ends
			}
			if v = round<<55 | v>>9; v < sig[bin] { // bit 63 stays clear, so no value looks like an empty bin
				if sig[bin] == math.MaxUint64 {
					empty--
				}
				sig[bin] = v
			}
		}
	}
	return sig, true
}

func NearDedupe(in *Table, ix *NearIndex, columns []string) (*Table, error) {
	cols, err := textColumns(in.Header, columns, "-near-dupes")
	if err != nil {
		return nil, err
	}
	mon := in.monitor()
	dropped := mon.Counter("dropped:near-dupes")
	out, ch := in.child(in.Header)
	go func() {
		defer close(ch)
		ordered(in, nil, func(r Row) []uint64 {
			sig, _ := ix.signature(joinColumns(r, cols))
			return sig
		}, func(r Row, sig []uint64) bool {
			if sig != nil && ix.seenSig(sig) {
				bump(dropped, 1)
				return true
			}
			return out.send(ch, r)
		})
	}()
	return out, nil
}

// Note reports through mon when the index filled up and overwrote entries.
func (ix *NearIndex) Note(mon *Monitor) {
	if n := ix.evicted.Load(); n > 0 && mon != nil {
		mon.Note("near-duplicate index filled its %d MB; %s older entries were overwritten, so a few far-apart near-duplicates may remain. A larger -near-mem checks more.", ix.sizeMB, commas(n))
	}
}

// Params returns the LSH bands and rows the index uses.
func (ix *NearIndex) Params() (bands, rows int) { return ix.bands, ix.rows }
