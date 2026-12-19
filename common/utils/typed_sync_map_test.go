package utils_test

import (
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/utils"
)

func TestTypedSyncMapNilRange(t *testing.T) {
	m := utils.NewTypedSyncMap[any, any]()
	m.Store(nil, nil)
	m.Store("key", (*int)(nil))
	seen := make(map[any]any)
	m.Range(func(k, v any) bool {
		seen[k] = v
		return true
	})
	if len(seen) != 2 || seen[nil] != nil || seen["key"] != (*int)(nil) {
		t.Fatal("遍历丢失了空键或空值的类型信息")
	}
	var workers sync.WaitGroup
	for i := range 8 {
		workers.Go(func() {
			m.Store(i, nil)
			calls := 0
			m.Range(func(k, v any) bool {
				calls++
				return false
			})
			if calls != 1 {
				t.Errorf("提前停止时回调执行了 %d 次", calls)
			}
			m.Delete(i)
		})
	}
	workers.Wait()
}
