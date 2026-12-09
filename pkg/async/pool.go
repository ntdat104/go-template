package async

import (
	"context"
	"sync"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
)

var ErrQueueFull = errors.New("async pool: queue is full")

var ErrPoolClosed = errors.New("async pool: closed")

type task struct {
	ctx  context.Context
	name string
	fn   func(ctx context.Context)
}

type Pool struct {
	queue  chan task
	wg     sync.WaitGroup
	log    *logrus.Entry
	mu     sync.RWMutex
	closed bool
}

func NewPool(workers, queueSize int, log *logrus.Entry) *Pool {
	if workers < 1 {
		workers = 1
	}
	p := &Pool{queue: make(chan task, queueSize), log: log}
	p.wg.Add(workers)
	for range workers {
		go p.worker()
	}
	return p
}

func (p *Pool) worker() {
	defer p.wg.Done()
	for t := range p.queue {
		func() {
			defer recoverAndLog(t.ctx, p.log, t.name)
			t.fn(t.ctx)
		}()
	}
}

func (p *Pool) Submit(ctx context.Context, name string, fn func(ctx context.Context)) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ErrPoolClosed
	}
	select {
	case p.queue <- task{ctx: context.WithoutCancel(ctx), name: name, fn: fn}:
		return nil
	default:
		return ErrQueueFull
	}
}

func (p *Pool) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
