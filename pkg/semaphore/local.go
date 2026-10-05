package semaphore

import (
	"context"
	"errors"
	"sync"

	"golang.org/x/sync/semaphore"
)

// Local is an in-process, FIFO-fair semaphore (≈ java.util.concurrent.Semaphore(permits, true)).
type Local struct {
	sem *semaphore.Weighted
}

func NewLocal(permits int) *Local {
	return &Local{sem: semaphore.NewWeighted(int64(permits))}
}

func (l *Local) Acquire(ctx context.Context) (func(), error) {
	if err := l.sem.Acquire(ctx, 1); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, errors.Join(ErrNotAcquired, err)
		}
		return nil, err
	}
	var once sync.Once
	return func() { once.Do(func() { l.sem.Release(1) }) }, nil
}
