package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/client/randomuser"
	"github.com/ntdat104/go-template/internal/config"
	"github.com/ntdat104/go-template/internal/domain"
	"github.com/ntdat104/go-template/internal/i18n"
	"github.com/ntdat104/go-template/internal/messaging/inbox"
	"github.com/ntdat104/go-template/internal/messaging/outbox"
	"github.com/ntdat104/go-template/internal/platform/httpclient"
	"github.com/ntdat104/go-template/internal/platform/kafka"
	"github.com/ntdat104/go-template/internal/platform/postgres"
	"github.com/ntdat104/go-template/internal/platform/redis"
	"github.com/ntdat104/go-template/internal/repository"
	"github.com/ntdat104/go-template/internal/service"
	httptransport "github.com/ntdat104/go-template/internal/transport/http"
	"github.com/ntdat104/go-template/internal/transport/http/handler"
	"github.com/ntdat104/go-template/internal/transport/http/response"
	"github.com/ntdat104/go-template/pkg/activitylog"
	"github.com/ntdat104/go-template/pkg/async"
	"github.com/ntdat104/go-template/pkg/redislock"
	"github.com/ntdat104/go-template/pkg/timeutil"
	"github.com/ntdat104/go-template/pkg/versioncache"
)

type App struct {
	cfg *config.Config
	log *slog.Logger

	pool     *pgxpool.Pool
	rdb      *goredis.Client
	producer *kgo.Client
	consumer *kafka.Consumer
	runner   *async.Runner
	workers  *async.Pool
	outbox   *outbox.Service
	inbox    *inbox.Service
	health   *handler.Health
	server   *http.Server
}

func New(ctx context.Context, cfg *config.Config, log *slog.Logger) (_ *App, err error) {
	a := &App{cfg: cfg, log: log}
	defer func() {
		if err != nil {
			a.closeClients()
		}
	}()

	if err = timeutil.SetZone(cfg.App.TimeZone); err != nil {
		return nil, fmt.Errorf("time zone: %w", err)
	}

	if a.pool, err = postgres.NewPool(ctx, cfg.DB); err != nil {
		return nil, err
	}
	if cfg.DB.MigrateOnStart {
		if err = postgres.Migrate(ctx, a.pool, log); err != nil {
			return nil, err
		}
	}
	if a.rdb, err = redis.New(ctx, cfg.Redis); err != nil {
		return nil, err
	}
	if a.producer, err = kafka.NewProducer(cfg.Kafka); err != nil {
		return nil, err
	}
	if err = kafka.EnsureTopics(ctx, a.producer, cfg.Kafka, domain.TopicTemplateEvents); err != nil {
		return nil, err
	}

	store := repository.NewStore(a.pool)
	a.runner = async.NewRunner(log)
	workers := cfg.Worker.PoolSize
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	a.workers = async.NewPool(workers, cfg.Worker.QueueSize, log)

	a.outbox = outbox.NewService(store, a.producer, a.runner, cfg.Kafka, cfg.Outbox, log)
	a.inbox = inbox.NewService(store, a.runner, cfg.Inbox, log)
	a.inbox.Register(domain.EventSystemConfigurationCreated, service.DemoInboxProcessor(log))
	if cfg.Kafka.ConsumerEnabled {
		if a.consumer, err = kafka.NewConsumer(cfg.Kafka, a.producer, a.inbox.HandleRecord, log, domain.TopicTemplateEvents); err != nil {
			return nil, err
		}
	}

	ru, err := randomuser.New(httpclient.New(cfg.Client, log), cfg.Client.RandomUserURL)
	if err != nil {
		return nil, err
	}

	rw := &response.Writer{ServiceCode: cfg.App.ServiceCode, Log: log}
	activity := activitylog.New(log, domain.ServiceName, domain.ServiceVersion, func(ctx context.Context, success bool) string {
		if success {
			return i18n.Message(ctx, apperr.Success)
		}
		return i18n.Message(ctx, apperr.InternalServerError)
	})
	versionCache := versioncache.New(a.rdb, log)
	locks := redislock.New(a.rdb, log)
	a.health = handler.NewHealth(
		[]handler.Check{{Name: "db", Fn: store.Ping}, {Name: "redis", Fn: a.redisPing}, {Name: "kafka", Fn: a.producer.Ping}},
		[]handler.Check{{Name: "db", Fn: store.Ping}, {Name: "redis", Fn: a.redisPing}},
	)
	router := httptransport.NewRouter(
		httptransport.RouterConfig{
			RequestTimeout: cfg.HTTP.RequestTimeout,
			MaxBodyBytes:   cfg.HTTP.MaxBodyBytes,
			ActivityLog:    activity.Middleware,
		},
		rw,
		a.health,
		handler.NewTest(rw, a.runner, a.workers, log),
		handler.NewCache(rw, service.NewUserCacheService(versionCache, activity)),
		handler.NewSystemConfig(rw, service.NewSystemConfigService(store, a.outbox), ru),
		handler.NewSemaphore(rw, service.NewSemaphoreService(a.rdb, log)),
		handler.NewLock(rw, service.NewProductService(store, locks, activity, log)),
	)

	a.server = &http.Server{
		Addr:              ":" + strconv.Itoa(cfg.HTTP.Port),
		Handler:           router,
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		IdleTimeout:       cfg.HTTP.IdleTimeout,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	return a, nil
}

func (a *App) redisPing(ctx context.Context) error { return a.rdb.Ping(ctx).Err() }

func (a *App) Run(ctx context.Context) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", a.server.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", a.server.Addr, err)
	}

	bgCtx, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBackground()

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := a.server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("http server: %w", err)
		}
		return nil
	})
	g.Go(func() error { a.outbox.RunRelay(bgCtx); return nil })
	g.Go(func() error { a.inbox.RunSweeper(bgCtx); return nil })
	if a.consumer != nil {
		g.Go(func() error { return a.consumer.Run(bgCtx) })
	}
	a.logStartup()

	g.Go(func() error {
		<-gctx.Done()
		a.shutdown(ctx, stopBackground)
		return nil
	})
	return g.Wait()
}

func (a *App) shutdown(parent context.Context, stopBackground context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), a.cfg.HTTP.ShutdownTimeout)
	defer cancel()
	a.log.InfoContext(ctx, "shutting down")

	a.health.Drain()
	if d := a.cfg.HTTP.ShutdownDelay; d > 0 {
		a.log.Info("waiting for load balancers to drain", "delay", d)
		time.Sleep(d)
	}
	if err := a.server.Shutdown(ctx); err != nil {
		a.log.Error("http shutdown", "error", err)
	}

	stopBackground()
	if a.consumer != nil {
		a.consumer.Close(ctx)
	}
	if err := a.runner.Wait(ctx); err != nil {
		a.log.Error("async tasks did not finish in time", "error", err)
	}
	if err := a.workers.Shutdown(ctx); err != nil {
		a.log.Error("worker pool did not finish in time", "error", err)
	}
	if err := a.producer.Flush(ctx); err != nil {
		a.log.Error("kafka flush", "error", err)
	}
	a.closeClients()
	a.log.Info("shutdown complete")
}

func (a *App) closeClients() {
	if a.producer != nil {
		a.producer.Close()
	}
	if a.rdb != nil {
		_ = a.rdb.Close()
	}
	if a.pool != nil {
		a.pool.Close()
	}
}

func (a *App) logStartup() {
	host := "localhost"
	if addrs, err := net.InterfaceAddrs(); err == nil {
		for _, addr := range addrs {
			if ip, ok := addr.(*net.IPNet); ok && !ip.IP.IsLoopback() && ip.IP.To4() != nil {
				host = ip.IP.String()
				break
			}
		}
	}
	port := a.cfg.HTTP.Port
	a.log.Info(fmt.Sprintf("Application '%s' is running! Local: http://localhost:%d External: http://%s:%d Profile: %s",
		a.cfg.App.Name, port, host, port, a.cfg.App.Env))
}
