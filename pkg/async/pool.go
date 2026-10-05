package async

import (
	"context"
	"errors"
	"log/slog"
	"sync"
)

// ErrQueueFull is returned when the pool queue is full (the task is rejected).
var ErrQueueFull = errors.New("async pool: queue is full")

// ErrPoolClosed is returned when submitting to a closed pool.
var ErrPoolClosed = errors.New("async pool: closed")

type task struct {
	ctx  context.Context
	name string
	fn   func(ctx context.Context)
}

// Pool is a fixed set of workers consuming a bounded queue.
type Pool struct {
	queue  chan task
	wg     sync.WaitGroup
	log    *slog.Logger
	mu     sync.RWMutex
	closed bool
}

func NewPool(workers, queueSize int, log *slog.Logger) *Pool {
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

// Submit enqueues fn without blocking. It returns ErrQueueFull when the queue is saturated.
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

// Shutdown stops accepting tasks, drains the queue and waits for workers until ctx is done.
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
