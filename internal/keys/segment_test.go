package keys

import "testing"

func TestSegmentsCoverChainInOrder(t *testing.T) {
	ns := testNamespace().ID()
	for _, tc := range []struct{ blocks, g, wantSegs int }{
		{0, 16, 0},
		{1, 16, 1},
		{5, 1, 5},
		{16, 16, 1},
		{17, 16, 2},
		{32, 16, 2},
		{33, 16, 3},
		{64, 256, 1},
	} {
		chain := DeriveChain(ns, 16, tokens(0, tc.blocks*16))
		segs := Segments(chain, tc.g)
		if len(segs) != tc.wantSegs {
			t.Errorf("%d blocks, g=%d: %d segments, want %d", tc.blocks, tc.g, len(segs), tc.wantSegs)
			continue
		}
		depth := 0
		for j, s := range segs {
			if s.First != j*tc.g || s.First != depth {
				t.Errorf("%d blocks, g=%d: segment %d starts at %d, want %d", tc.blocks, tc.g, j, s.First, j*tc.g)
			}
			if len(s.Keys) == 0 || len(s.Keys) > tc.g {
				t.Errorf("%d blocks, g=%d: segment %d has %d keys", tc.blocks, tc.g, j, len(s.Keys))
			}
			for i, k := range s.Keys {
				if k != chain[s.First+i] {
					t.Errorf("%d blocks, g=%d: segment %d key %d is not chain key %d", tc.blocks, tc.g, j, i, s.First+i)
				}
				if SegmentStart(s.First+i, tc.g) != s.First {
					t.Errorf("SegmentStart(%d, %d) = %d, want %d", s.First+i, tc.g, SegmentStart(s.First+i, tc.g), s.First)
				}
			}
			depth += len(s.Keys)
		}
		if depth != len(chain) {
			t.Errorf("%d blocks, g=%d: segments cover %d keys", tc.blocks, tc.g, depth)
		}
	}
}

// Appending to a segment must not overwrite the next segment's keys.
func TestSegmentKeysCannotGrowIntoNextSegment(t *testing.T) {
	chain := DeriveChain(testNamespace().ID(), 16, tokens(0, 4*16))
	segs := Segments(chain, 2)
	next := segs[1].Keys[0]
	_ = append(segs[0].Keys, BlockKey{})
	if chain[2] != next {
		t.Fatal("append to segment 0 overwrote the chain")
	}
}

func TestSegmentArgumentsArePanicChecked(t *testing.T) {
	for name, f := range map[string]func(){
		"Segments g=0":       func() { Segments(nil, 0) },
		"SegmentStart g=0":   func() { SegmentStart(3, 0) },
		"SegmentStart depth": func() { SegmentStart(-1, 4) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s did not panic", name)
				}
			}()
			f()
		}()
	}
}

func TestReusableBlocksAlwaysLeavesOneTokenToCompute(t *testing.T) {
	for _, tc := range []struct{ tokens, want int }{{0, 0}, {1, 0}, {16, 0}, {17, 1}, {32, 1}, {33, 2}} {
		if got := ReusableBlocks(tc.tokens, 16); got != tc.want {
			t.Errorf("ReusableBlocks(%d, 16) = %d, want %d", tc.tokens, got, tc.want)
		}
	}
}
