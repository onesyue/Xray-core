package drain

import (
	"io"
	"math"
	"reflect"

	"github.com/xtls/xray-core/common/dice"
	"github.com/xtls/xray-core/common/errors"
)

type BehaviorSeedLimitedDrainer struct {
	DrainSize int
}

// NewBehaviorSeedLimitedDrainer adds two bounded random offsets to a nonnegative
// foundation. Both bounds are exclusive and must be positive. Use 1 for a zero offset.
func NewBehaviorSeedLimitedDrainer(behaviorSeed int64, drainFoundation, maxBaseDrainSize, maxRandDrain int) (Drainer, error) {
	if drainFoundation < 0 || maxBaseDrainSize <= 0 || maxRandDrain <= 0 {
		return nil, errors.New("invalid drain size or bounds")
	}
	if drainFoundation > math.MaxInt-(maxBaseDrainSize-1)-(maxRandDrain-1) {
		return nil, errors.New("maximum drain size overflows int")
	}

	behaviorRand := dice.NewDeterministicDice(behaviorSeed)
	BaseDrainSize := behaviorRand.Roll(maxBaseDrainSize)
	RandDrainMax := behaviorRand.Roll(maxRandDrain) + 1
	RandDrainRolled := dice.Roll(RandDrainMax)
	DrainSize := drainFoundation + BaseDrainSize + RandDrainRolled
	return &BehaviorSeedLimitedDrainer{DrainSize: DrainSize}, nil
}

func (d *BehaviorSeedLimitedDrainer) AcknowledgeReceive(size int) {
	if d == nil || size <= 0 {
		return
	}
	if size >= d.DrainSize {
		d.DrainSize = 0
		return
	}
	d.DrainSize -= size
}

func (d *BehaviorSeedLimitedDrainer) Drain(reader io.Reader) error {
	if d != nil && d.DrainSize > 0 {
		err := drainReadN(reader, d.DrainSize)
		if err == nil {
			return errors.New("drained connection")
		}
		return errors.New("unable to drain connection").Base(err)
	}
	return nil
}

func drainReadN(reader io.Reader, n int) error {
	if nilPointer(reader) {
		return errors.New("nil drain reader")
	}
	_, err := io.CopyN(io.Discard, &progressReader{reader: reader}, int64(n))
	return err
}

// CopyN bounds the byte count but can otherwise spin forever on empty reads.
type progressReader struct {
	reader io.Reader
	empty  int
}

func (r *progressReader) Read(p []byte) (int, error) {
	const maxConsecutiveEmptyReads = 100 // Same tolerance as bufio.Reader.
	n, err := r.reader.Read(p)
	if n < 0 || n > len(p) {
		return 0, errors.New("invalid drain read count")
	}
	if n > 0 {
		r.empty = 0
	} else if err == nil {
		r.empty++
		if r.empty >= maxConsecutiveEmptyReads {
			return 0, io.ErrNoProgress
		}
	}
	return n, err
}

// An interface may hold a typed nil pointer, e.g. a missing *strings.Reader.
func nilPointer(v any) bool {
	rv := reflect.ValueOf(v)
	return v == nil || rv.Kind() == reflect.Pointer && rv.IsNil()
}

func WithError(drainer Drainer, reader io.Reader, err error) error {
	if nilPointer(drainer) {
		return err
	}
	drainErr := drainer.Drain(reader)
	if drainErr == nil {
		return err
	}
	// Base also treats a typed nil pointer as an absent cause.
	wrapped := errors.New(drainErr).Base(err)
	if wrapped.Unwrap() == nil {
		return drainErr
	}
	return wrapped
}

type NopDrainer struct{}

func (n NopDrainer) AcknowledgeReceive(size int) {
}

func (n NopDrainer) Drain(reader io.Reader) error {
	return nil
}

func NewNopDrainer() Drainer {
	return &NopDrainer{}
}
