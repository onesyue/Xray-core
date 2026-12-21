package command

import (
	"context"
	"runtime"
	"strings"
	"time"

	appstats "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/core"
	feature_stats "github.com/xtls/xray-core/features/stats"
	grpc "google.golang.org/grpc"
	codes "google.golang.org/grpc/codes"
	status "google.golang.org/grpc/status"
)

// statsServer is an implementation of StatsService.
type statsServer struct {
	stats     feature_stats.Manager
	startTime time.Time
}

func NewStatsServer(manager feature_stats.Manager) StatsServiceServer {
	return &statsServer{
		stats:     manager,
		startTime: time.Now(),
	}
}

// A reset must return the value from the swap itself, even when several
// requests drain the same counter concurrently.
func snapshotValue(c feature_stats.Counter, reset bool) int64 {
	if reset {
		return c.Set(0)
	}
	return c.Value()
}

func (s *statsServer) snapshotCounter(name string, reset bool) (int64, bool) {
	// A wrapper embedding Manager may override GetCounter. Only the
	// concrete manager can safely skip that lookup and pin the registration.
	if m, ok := s.stats.(*appstats.Manager); ok {
		return m.SnapshotCounter(name, reset)
	}
	c := s.stats.GetCounter(name)
	if c == nil {
		return 0, false
	}
	return snapshotValue(c, reset), true
}

func (s *statsServer) GetStats(ctx context.Context, request *GetStatsRequest) (*GetStatsResponse, error) {
	value, ok := s.snapshotCounter(request.Name, request.Reset_)
	if !ok {
		return nil, status.Error(codes.NotFound, request.Name+" not found.")
	}
	return &GetStatsResponse{
		Stat: &Stat{
			Name:  request.Name,
			Value: value,
		},
	}, nil
}

func (s *statsServer) GetStatsOnline(ctx context.Context, request *GetStatsRequest) (*GetStatsResponse, error) {
	c := s.stats.GetOnlineMap(request.Name)
	if c == nil {
		return nil, status.Error(codes.NotFound, request.Name+" not found.")
	}
	value := int64(c.Count())
	return &GetStatsResponse{
		Stat: &Stat{
			Name:  request.Name,
			Value: value,
		},
	}, nil
}

func (s *statsServer) GetStatsOnlineIpList(ctx context.Context, request *GetStatsRequest) (*GetStatsOnlineIpListResponse, error) {
	c := s.stats.GetOnlineMap(request.Name)

	if c == nil {
		return nil, status.Error(codes.NotFound, request.Name+" not found.")
	}

	ips := make(map[string]int64)
	c.ForEach(func(ip string, lastSeen int64) bool {
		ips[ip] = lastSeen
		return true
	})

	return &GetStatsOnlineIpListResponse{
		Name: request.Name,
		Ips:  ips,
	}, nil
}

func (s *statsServer) GetAllOnlineUsers(ctx context.Context, request *GetAllOnlineUsersRequest) (*GetAllOnlineUsersResponse, error) {
	return &GetAllOnlineUsersResponse{
		Users: s.stats.GetAllOnlineUsers(),
	}, nil
}

func (s *statsServer) GetUsersStats(ctx context.Context, request *GetUsersStatsRequest) (*GetUsersStatsResponse, error) {
	const prefixUser = "user>>>"
	userMap := make(map[string]*UserStat)

	s.stats.VisitOnlineMaps(func(name string, om feature_stats.OnlineMap) bool {
		if om.Count() == 0 {
			return true
		}

		rest, ok := strings.CutPrefix(name, prefixUser)
		if !ok {
			return true
		}
		email, ok := strings.CutSuffix(rest, ">>>online")
		if !ok || email == "" {
			return true
		}

		user := &UserStat{Email: email}
		om.ForEach(func(ip string, lastSeen int64) bool {
			user.Ips = append(user.Ips, &OnlineIPEntry{
				Ip:       ip,
				LastSeen: lastSeen,
			})
			return true
		})
		if len(user.Ips) > 0 {
			userMap[email] = user
		}
		return true
	})

	if request.IncludeTraffic {
		for _, u := range userMap {
			u.Traffic = &TrafficUserStat{}
		}
		s.stats.VisitCounters(func(name string, c feature_stats.Counter) bool {
			rest, ok := strings.CutPrefix(name, prefixUser)
			if !ok {
				return true
			}
			email, isUplink := strings.CutSuffix(rest, ">>>traffic>>>uplink")
			if !isUplink {
				email, ok = strings.CutSuffix(rest, ">>>traffic>>>downlink")
				if !ok {
					return true
				}
			}
			u, ok := userMap[email]
			if !ok {
				return true
			}
			value := snapshotValue(c, request.Reset_)
			if isUplink {
				u.Traffic.Uplink = value
			} else {
				u.Traffic.Downlink = value
			}
			return true
		})
	}

	resp := &GetUsersStatsResponse{}
	for _, u := range userMap {
		resp.Users = append(resp.Users, u)
	}

	return resp, nil
}

func (s *statsServer) QueryStats(ctx context.Context, request *QueryStatsRequest) (*QueryStatsResponse, error) {
	response := &QueryStatsResponse{}

	s.stats.VisitCounters(func(name string, c feature_stats.Counter) bool {
		if strings.Contains(name, request.Pattern) {
			response.Stat = append(response.Stat, &Stat{
				Name:  name,
				Value: snapshotValue(c, request.Reset_),
			})
		}
		return true
	})

	return response, nil
}

func (s *statsServer) GetSysStats(ctx context.Context, request *SysStatsRequest) (*SysStatsResponse, error) {
	var rtm runtime.MemStats
	runtime.ReadMemStats(&rtm)

	uptime := time.Since(s.startTime)

	response := &SysStatsResponse{
		Uptime:       uint32(uptime.Seconds()),
		NumGoroutine: uint32(runtime.NumGoroutine()),
		Alloc:        rtm.Alloc,
		TotalAlloc:   rtm.TotalAlloc,
		Sys:          rtm.Sys,
		Mallocs:      rtm.Mallocs,
		Frees:        rtm.Frees,
		LiveObjects:  rtm.Mallocs - rtm.Frees,
		NumGC:        rtm.NumGC,
		PauseTotalNs: rtm.PauseTotalNs,
	}

	return response, nil
}

func (s *statsServer) mustEmbedUnimplementedStatsServiceServer() {}

type service struct {
	statsManager feature_stats.Manager
}

func (s *service) Register(server *grpc.Server) {
	ss := NewStatsServer(s.statsManager)
	RegisterStatsServiceServer(server, ss)

	// For compatibility purposes
	vCoreDesc := StatsService_ServiceDesc
	vCoreDesc.ServiceName = "v2ray.core.app.stats.command.StatsService"
	server.RegisterService(&vCoreDesc, ss)
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, cfg interface{}) (interface{}, error) {
		s := new(service)

		core.RequireFeatures(ctx, func(sm feature_stats.Manager) {
			s.statsManager = sm
		})

		return s, nil
	}))
}
