// Package dice contains common functions to generate random number.
// It also initialize math/rand with the time in seconds at launch time.
package dice // import "github.com/xtls/xray-core/common/dice"

import (
	"math/rand"
)

// RollSnapshot describes the inclusive upper limit and whether a bounded
// roll would draw a random number. An invalid bound always yields zero.
type RollSnapshot struct {
	Valid          bool
	Max            int64
	UsesRandomness bool
}

// Snapshot reports the behavior for bound n without touching any random source.
func Snapshot(n int64) RollSnapshot {
	if n <= 0 {
		return RollSnapshot{}
	}
	return RollSnapshot{Valid: true, Max: n - 1, UsesRandomness: n > 1}
}

// Roll returns a number in [0, n), or zero for n <= 1.
func Roll(n int) int {
	if n <= 1 {
		return 0
	}
	return rand.Intn(n)
}

// RollInt63n returns a number in [0, n), or zero for n <= 1.
func RollInt63n(n int64) int64 {
	if n <= 1 {
		return 0
	}
	return rand.Int63n(n)
}

// RollDeterministic returns a seeded number in [0, n), or zero for n <= 1.
func RollDeterministic(n int, seed int64) int {
	if n <= 1 {
		return 0
	}
	return rand.New(rand.NewSource(seed)).Intn(n)
}

// RollUint16 returns a random uint16 value.
func RollUint16() uint16 {
	return uint16(rand.Int63() >> 47)
}

func RollUint64() uint64 {
	return rand.Uint64()
}

func NewDeterministicDice(seed int64) *DeterministicDice {
	return &DeterministicDice{rand.New(rand.NewSource(seed))}
}

type DeterministicDice struct {
	*rand.Rand
}

// Roll returns zero without advancing the generator for n <= 1.
func (dd *DeterministicDice) Roll(n int) int {
	if n <= 1 {
		return 0
	}
	return dd.Intn(n)
}
