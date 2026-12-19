package bitmask_test

import (
	"testing"

	. "github.com/xtls/xray-core/common/bitmask"
)

func TestBitmaskByte(t *testing.T) {
	b := Byte(0)
	b.Set(Byte(1))
	if !b.Has(1) {
		t.Fatal("expected ", b, " to contain 1, but actually not")
	}

	b.Set(Byte(2))
	if !b.Has(2) {
		t.Fatal("expected ", b, " to contain 2, but actually not")
	}
	if !b.Has(1) {
		t.Fatal("expected ", b, " to contain 1, but actually not")
	}

	b.Clear(Byte(1))
	if !b.Has(2) {
		t.Fatal("expected ", b, " to contain 2, but actually not")
	}
	if b.Has(1) {
		t.Fatal("expected ", b, " to not contain 1, but actually did")
	}

	b.Toggle(Byte(2))
	if b.Has(2) {
		t.Fatal("expected ", b, " to not contain 2, but actually did")
	}
}

func TestInspect(t *testing.T) {
	t.Parallel()
	for value := range 256 {
		for request := range 256 {
			b, mask := Byte(value), Byte(request)
			got := b.Inspect(mask)
			if got.Matched|got.Missing != mask || got.Matched|got.Extra != b ||
				got.Missing&b != 0 || got.Extra&mask != 0 {
				t.Fatalf("位掩码 %08b 与请求 %08b 的分解不一致", b, mask)
			}
			if b.Has(mask) != (got.Matched != 0) {
				t.Fatalf("位掩码 %08b 与请求 %08b 的相交判断不一致", b, mask)
			}
		}
	}
}
