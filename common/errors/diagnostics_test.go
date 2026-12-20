package errors_test

import (
	"errors"
	"io"
	"testing"

	xerrors "github.com/xtls/xray-core/common/errors"
)

func TestSummarizeChain(t *testing.T) {
	var missing *xerrors.Error
	if xerrors.SummarizeChain(nil) != (xerrors.ChainSummary{}) || xerrors.SummarizeChain(missing) != (xerrors.ChainSummary{}) {
		t.Fatal("空错误应得到空摘要")
	}
	wrapper := new(countingError)
	joined := errors.Join(xerrors.Combine(wrapper, io.EOF), io.ErrClosedPipe)
	root := xerrors.New("测试口令").Base(joined)
	want := xerrors.ChainSummary{Nodes: 7, Leaves: 3, MaxDepth: 5}
	if got := xerrors.SummarizeChain(root); got != want || wrapper.calls != 1 {
		t.Fatalf("错误链摘要不符，得到 %+v，解包 %d 次", got, wrapper.calls)
	}
	if root.Unwrap() != joined {
		t.Fatal("诊断不应改写错误链")
	}
}

type joinedErrors []error

func (joinedErrors) Error() string     { panic("诊断不应格式化错误") }
func (e joinedErrors) Unwrap() []error { return e }

func TestChainSummaryBudget(t *testing.T) {
	cycle := make(joinedErrors, 1)
	cycle[0] = cycle
	if got := xerrors.SummarizeChain(cycle); !got.Truncated || got.Nodes != 64 || got.MaxDepth != 64 || got.Leaves != 0 {
		t.Fatalf("循环摘要不符，得到 %+v", got)
	}
	wide := make(joinedErrors, 63)
	for i := range wide {
		wide[i] = io.EOF
	}
	if got := xerrors.SummarizeChain(wide); got.Truncated || got.Leaves != 63 || got.MaxDepth != 2 {
		t.Fatalf("预算内的分支不应被截断，得到 %+v", got)
	}
	if got := xerrors.SummarizeChain(append(wide, io.EOF)); !got.Truncated || got.Leaves != 63 {
		t.Fatalf("超出预算时应标记截断，得到 %+v", got)
	}
}
