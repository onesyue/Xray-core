package bitmask

// Byte is a bitmask in byte.
type Byte byte

// Has reports whether at least one bit in bb is set in b.
func (b Byte) Has(bb Byte) bool {
	return (b & bb) != 0
}

// Inspection compares the set bits with a requested mask.
type Inspection struct {
	Matched Byte // requested and set
	Missing Byte // requested but unset
	Extra   Byte // set outside the requested mask
}

// Inspect reports the overlap and differences without changing b.
func (b Byte) Inspect(mask Byte) Inspection {
	return Inspection{
		Matched: b & mask,
		Missing: mask &^ b,
		Extra:   b &^ mask,
	}
}

func (b *Byte) Set(bb Byte) {
	*b |= bb
}

func (b *Byte) Clear(bb Byte) {
	*b &= ^bb
}

func (b *Byte) Toggle(bb Byte) {
	*b ^= bb
}
