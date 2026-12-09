package async

import (
	"context"
	"runtime/debug"
	"sync"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
)

type Runner struct {
	wg     sync.WaitGroup
	log    *logrus.Entry
	closed chan struct{}
	once   sync.Once
}

func NewRunner(log *logrus.Entry) *Runner {
	return &Runner{log: log, closed: make(chan struct{})}
}

func (r *Runner) Go(ctx context.Context, name string, fn func(ctx context.Context)) {
	select {
	case <-r.closed:
		r.log.WithContext(ctx).WithField("task", name).Warn("async runner is shutting down, task dropped")
		return
	default:
	}
	r.wg.Add(1)
	detached := context.WithoutCancel(ctx)
	go func() {
		defer r.wg.Done()
		defer recoverAndLog(detached, r.log, name)
		fn(detached)
	}()
}

func (r *Runner) Wait(ctx context.Context) error {
	r.once.Do(func() { close(r.closed) })
	done := make(chan struct{})
	go func() { r.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return errors.Wrap(ctx.Err(), "async runner")
	}
}

func recoverAndLog(ctx context.Context, log *logrus.Entry, name string) {
	if rec := recover(); rec != nil {
		log.WithContext(ctx).WithFields(logrus.Fields{"task": name, "panic": rec, "stack": string(debug.Stack())}).Error("async task panicked")
	}
}

func Every(ctx context.Context, interval time.Duration, fn func(ctx context.Context)) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fn(ctx)
		}
	}
}
