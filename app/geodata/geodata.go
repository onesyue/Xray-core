package geodata

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	commongeodata "github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/platform/filesystem"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
)

type Instance struct {
	assets     []*Asset
	downloader *downloader
	tasker     *cron.Cron

	mu      sync.Mutex
	running bool
}

func New(ctx context.Context, config *Config) (*Instance, error) {
	if config == nil {
		return nil, errors.New("地理数据配置为空")
	}
	if config.Cron == "" {
		return &Instance{}, nil
	}
	if len(config.Assets) > 100 {
		return nil, errors.New("geodata supports at most 100 assets")
	}
	for _, asset := range config.Assets {
		if !strings.EqualFold(filepath.Ext(asset.GetFile()), ".dat") {
			return nil, errors.New("geodata asset file extension must be .dat")
		}
		if _, err := filesystem.ResolveAsset(asset.GetFile()); err != nil {
			return nil, errors.New("invalid geodata asset file: ", asset.GetFile()).Base(err)
		}
	}
	schedule, err := cron.ParseStandard(config.Cron)
	if err != nil {
		return nil, errors.New("invalid geodata cron").Base(err)
	}
	if interval, ok := schedule.(cron.ConstantDelaySchedule); ok && interval.Delay < time.Minute {
		return nil, errors.New("geodata cron interval must be at least 1 minute")
	}

	g := &Instance{
		assets: config.Assets,
	}

	g.tasker = cron.New(
		cron.WithChain(cron.SkipIfStillRunning(cron.DiscardLogger)),
		cron.WithLogger(cron.DiscardLogger),
	)
	g.tasker.Schedule(schedule, cron.FuncJob(g.execute))
	if len(g.assets) > 0 {
		for _, asset := range g.assets {
			if asset == nil {
				return nil, errors.New("地理数据资源为空")
			}
		}
		if ctx == nil || core.FromContext(ctx) == nil {
			return nil, errors.New("缺少核心实例")
		}
		if err := g.bindDownloader(ctx, core.FromContext(ctx), config.Outbound); err != nil {
			return nil, errors.New("failed to get dispatcher for geodata downloader").Base(err)
		}
	}
	errors.LogInfo(ctx, "scheduled geodata reload with cron: ", config.Cron)

	return g, nil
}

// The dispatcher can be registered after this application. Construct both
// clients only when the actual dependency is available.
func (g *Instance) bindDownloader(ctx context.Context, s *core.Instance, outbound string) error {
	return s.RequireFeatures(func(d routing.Dispatcher) {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.downloader = newDownloader(ctx, d, outbound)
	}, false)
}

func (g *Instance) execute() {
	var err error
	if g.downloader != nil {
		err = g.reloadWithUpdate()
	} else {
		err = reload()
	}
	if err != nil {
		errors.LogErrorInner(context.Background(), err, "scheduled geodata reload failed")
	}
}

func (g *Instance) reloadWithUpdate() error {
	staged, err := g.downloader.download(g.assets)
	if err != nil {
		return err
	}
	defer clean(staged)

	tx, err := swapAll(staged)
	if err != nil {
		return err
	}

	if err := reload(); err != nil {
		errors.LogErrorInner(context.Background(), err, "failed to reload geodata after downloading assets, rolling back")
		rollbackErr := tx.rollback()
		return errors.Combine(err, rollbackErr)
	}

	return tx.commit()
}

func reload() error {
	return errors.Combine(commongeodata.IPReg.Reload(), commongeodata.DomainReg.Reload())
}

func (g *Instance) Type() interface{} {
	return (*Instance)(nil)
}

func (g *Instance) Start() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.running {
		return nil
	}

	if len(g.assets) != 0 && g.downloader == nil {
		return errors.New("地理数据下载器尚未就绪")
	}
	if g.tasker != nil {
		g.tasker.Start()
	}

	g.running = true

	return nil
}

func (g *Instance) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if !g.running {
		return nil
	}

	if g.tasker != nil {
		<-g.tasker.Stop().Done()
	}

	g.running = false

	return nil
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, cfg interface{}) (interface{}, error) {
		return New(ctx, cfg.(*Config))
	}))
}
