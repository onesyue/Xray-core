package signal_test

import (
	"sync"
	"testing"

	. "github.com/xtls/xray-core/common/signal"
)

func TestNotifierSignal(t *testing.T) {
	n := NewNotifier()

	w := n.Wait()
	n.Signal()

	select {
	case <-w:
	default:
		t.Fail()
	}
}

func TestNotifierSnapshot(t *testing.T) {
	n := NewNotifier()
	if got := n.Snapshot(); got != (NotifierStats{}) {
		t.Fatalf("初始状态异常：%+v", got)
	}
	const signals = 64
	var wg sync.WaitGroup
	for range signals {
		wg.Go(func() {
			n.Signal()
			if !n.Snapshot().Pending {
				t.Error("遗漏待处理通知")
			}
		})
	}
	wg.Wait()
	before := n.Snapshot()
	select {
	case <-n.Wait():
	default:
		t.Fatal("读取状态不应消费通知")
	}
	after := n.Snapshot()
	if !before.Pending || after.Pending || before.Coalesced != signals-1 || after.Coalesced != before.Coalesced {
		t.Fatalf("通知合并结果异常：%+v，%+v", before, after)
	}
}
