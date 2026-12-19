package command_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/app/router/command"
	"github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/features/routing"
	featurestats "github.com/xtls/xray-core/features/stats"
)

func TestRoutePublishDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := new(router.Router)
		common.Must(r.Init(t.Context(), &router.Config{Rule: []*router.RoutingRule{{
			InboundTag: []string{"test"}, TargetTag: &router.RoutingRule_Tag{Tag: "out"},
		}}}, nil, nil, nil))
		defer r.Close()
		publish := func(c featurestats.Channel) {
			t.Helper()
			_, err := command.NewRoutingServer(r, c).TestRoute(t.Context(), &command.TestRouteRequest{
				RoutingContext: &command.RoutingContext{InboundTag: "test"}, PublishResult: true,
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		for _, tc := range []struct{ blocking, wrapped bool }{{true, false}, {false, false}, {true, true}, {false, true}} {
			var c featurestats.Channel = stats.NewChannel(&stats.ChannelConfig{Blocking: tc.blocking})
			if tc.wrapped {
				c = struct{ featurestats.Channel }{c}
			}
			common.Must(c.Start())
			defer c.Close()
			sub, err := c.Subscribe()
			common.Must(err)
			publish(c)
			synctest.Wait()
			<-time.After(3 * time.Second)
			select {
			case got := <-sub:
				if got.(routing.Route).GetOutboundTag() != "out" {
					t.Fatal("unexpected route")
				}
			default:
				t.Fatal("RPC return canceled queued statistics")
			}
			publish(c)
			synctest.Wait()
			<-time.After(4 * time.Second)
			synctest.Wait()
			select {
			case <-sub:
				t.Fatal("statistics delivered past deadline")
			default:
			}
			common.Must(c.Close())
		}
	})
}
