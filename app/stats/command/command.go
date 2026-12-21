package command

import (
	"context"
	"reflect"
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

// Stats interfaces may hold typed nil pointers.
func isNil(v any) bool {
	rv := reflect.ValueOf(v)
	return v == nil || (rv.Kind() == reflect.Pointer && rv.IsNil())
}

func (s *statsServer) checkRequest(request any) error {
	if isNil(request) {
		return status.Error(codes.InvalidArgument, "missing stats request")
	}
	if s == nil || isNil(s.stats) {
		return status.Error(codes.Unavailable, "stats manager unavailable")
	}
	return nil
}

// A reset must return the value from the swap itself, even when several
// requests drain the same counter concurrently.
func readCounter(c feature_stats.Counter, reset bool) int64 {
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
	if isNil(c) {
		return 0, false
	}
	return readCounter(c, reset), true
}

func (s *statsServer) GetStats(ctx context.Context, request *GetStatsRequest) (*GetStatsResponse, error) {
	if err := s.checkRequest(request); err != nil {
		return nil, err
	}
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
	if err := s.checkRequest(request); err != nil {
		return nil, err
	}
	c := s.stats.GetOnlineMap(request.Name)
	if isNil(c) {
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
	if err := s.checkRequest(request); err != nil {
		return nil, err
	}
	c := s.stats.GetOnlineMap(request.Name)

	if isNil(c) {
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
	if err := s.checkRequest(request); err != nil {
		return nil, err
	}
	return &GetAllOnlineUsersResponse{
		Users: s.stats.GetAllOnlineUsers(),
	}, nil
}

// Strip the prefix first so malformed names cannot have overlapping delimiters.
func userEmail(name, suffix string) (string, bool) {
	rest, ok := strings.CutPrefix(name, "user>>>")
	if !ok {
		return "", false
	}
	email, ok := strings.CutSuffix(rest, suffix)
	return email, ok && email != ""
}

func (s *statsServer) GetUsersStats(ctx context.Context, request *GetUsersStatsRequest) (*GetUsersStatsResponse, error) {
	if err := s.checkRequest(request); err != nil {
		return nil, err
	}
	userMap := make(map[string]*UserStat)

	s.stats.VisitOnlineMaps(func(name string, om feature_stats.OnlineMap) bool {
		email, ok := userEmail(name, ">>>online")
		if !ok || isNil(om) || om.Count() == 0 {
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
			email, isUplink := userEmail(name, ">>>traffic>>>uplink")
			if !isUplink {
				var ok bool
				email, ok = userEmail(name, ">>>traffic>>>downlink")
				if !ok {
					return true
				}
			}

			u, ok := userMap[email]
			if !ok || isNil(c) {
				return true
			}

			value := readCounter(c, request.Reset_)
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
	if err := s.checkRequest(request); err != nil {
		return nil, err
	}
	response := &QueryStatsResponse{}

	s.stats.VisitCounters(func(name string, c feature_stats.Counter) bool {
		if strings.Contains(name, request.Pattern) && !isNil(c) {
			response.Stat = append(response.Stat, &Stat{
				Name:  name,
				Value: readCounter(c, request.Reset_),
			})
		}
		return true
	})

	return response, nil
}

func (s *statsServer) GetSysStats(ctx context.Context, request *SysStatsRequest) (*SysStatsResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "missing stats request")
	}
	if s == nil {
		return nil, status.Error(codes.Unavailable, "stats server unavailable")
	}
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
