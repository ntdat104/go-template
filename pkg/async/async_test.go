package async

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

var discard = newDiscard()

func newDiscard() *logrus.Entry {
	l := logrus.New()
	l.SetOutput(io.Discard)
	return logrus.NewEntry(l)
}

func TestRunnerWaitsForTasks(t *testing.T) {
	r := NewRunner(discard)
	var n atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	for range 5 {
		r.Go(ctx, "t", func(ctx context.Context) {
			time.Sleep(20 * time.Millisecond)
			if ctx.Err() == nil {
				n.Add(1)
			}
		})
	}
	cancel()
	r.Go(context.Background(), "panics", func(context.Context) { panic("boom") })
	if err := r.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n.Load() != 5 {
		t.Fatalf("ran %d tasks, want 5", n.Load())
	}
}

func TestPoolRejectsWhenFull(t *testing.T) {
	p := NewPool(1, 1, discard)
	block := make(chan struct{})
	started := make(chan struct{})
	_ = p.Submit(context.Background(), "a", func(context.Context) { close(started); <-block })
	<-started
	if err := p.Submit(context.Background(), "b", func(context.Context) {}); err != nil {
		t.Fatalf("queue slot should be free: %v", err)
	}
	if err := p.Submit(context.Background(), "c", func(context.Context) {}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("want ErrQueueFull, got %v", err)
	}
	close(block)
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := p.Submit(context.Background(), "d", func(context.Context) {}); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("want ErrPoolClosed, got %v", err)
	}
}
