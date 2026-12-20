package utils

import (
	"sync"
	"testing"
	"time"
)

func TestCheckRoutesConcurrentCacheHits(t *testing.T) {
	// Keep every lookup on the GUI cache hit path, without dialing the network.
	gui := isGUIPlatform
	expires, v4, v6 := routeCache.expire, routeCache.ipv4, routeCache.ipv6
	t.Cleanup(func() {
		isGUIPlatform = gui
		routeCache.expire, routeCache.ipv4, routeCache.ipv6 = expires, v4, v6
	})
	isGUIPlatform = true
	routeCache.expire = time.Now().Add(time.Hour)
	routeCache.ipv4, routeCache.ipv6 = true, false

	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 1000 {
			routeCache.Lock()
			routeCache.ipv4, routeCache.ipv6 = i%2 == 0, i%2 != 0
			routeCache.Unlock()
		}
	})
	for range 4 {
		wg.Go(func() {
			for range 1000 {
				if ipv4, ipv6 := CheckRoutes(); ipv4 == ipv6 {
					t.Error("路由缓存返回了两次刷新的混合结果")
					return
				}
			}
		})
	}
	wg.Wait()
}
