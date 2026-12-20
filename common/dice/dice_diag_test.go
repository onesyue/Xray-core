package dice_test

import (
	"math"
	"math/rand"
	"testing"

	"github.com/xtls/xray-core/common/dice"
)

func TestRollSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bound int64
		want  dice.RollSnapshot
	}{
		{"minimum", math.MinInt64, dice.RollSnapshot{}},
		{"zero", 0, dice.RollSnapshot{}},
		{"one", 1, dice.RollSnapshot{Valid: true}},
		{"maximum", math.MaxInt64, dice.RollSnapshot{Valid: true, Max: math.MaxInt64 - 1, UsesRandomness: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := dice.Snapshot(tc.bound); got != tc.want {
				t.Errorf("Snapshot(%d) = %+v, want %+v", tc.bound, got, tc.want)
			}
		})
	}
}

func TestRollBoundaries(t *testing.T) {
	const seed = 42
	d := dice.NewDeterministicDice(seed)
	for _, n := range []int{1, 0, -1, math.MinInt} {
		if dice.Roll(n) != 0 || dice.RollInt63n(int64(n)) != 0 || dice.RollDeterministic(n, seed) != 0 || d.Roll(n) != 0 {
			t.Fatalf("expected all rolls with bound %d to return zero", n)
		}
	}
	if dice.RollInt63n(math.MinInt64) != 0 {
		t.Fatal("expected zero for minimum int64")
	}

	// The boundary calls above must not advance the deterministic sequence.
	want := rand.New(rand.NewSource(seed))
	for _, n := range []int{17, 2, math.MaxInt} {
		if got := d.Roll(n); got != want.Intn(n) {
			t.Fatalf("deterministic sequence changed for bound %d", n)
		}
		if got := dice.RollDeterministic(n, seed); got != rand.New(rand.NewSource(seed)).Intn(n) {
			t.Fatalf("seeded roll changed for bound %d", n)
		}
		if got := dice.Roll(n); got < 0 || got >= n {
			t.Fatalf("Roll(%d) = %d", n, got)
		}
		if got := dice.RollInt63n(int64(n)); got < 0 || got >= int64(n) {
			t.Fatalf("RollInt63n(%d) = %d", n, got)
		}
	}
}
