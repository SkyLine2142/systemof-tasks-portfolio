package inmemory

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"

	"systemOf/internal/bus"
)

var ErrClosed = errors.New("inmemory bus: закрыта")

type Bus struct {
	mu       sync.RWMutex
	handlers map[string][]bus.Handler
	closed   bool
}

func New() *Bus {
	return &Bus{handlers: make(map[string][]bus.Handler)}
}

func (b *Bus) Publish(ctx context.Context, e bus.Event) error {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrClosed
	}
	hs := append([]bus.Handler(nil), b.handlers[e.Topic]...)
	b.mu.RUnlock()

	var errs []error
	for _, h := range hs {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(errs, err)...)
		}
		if err := safeCall(ctx, h, e); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (b *Bus) Subscribe(_ context.Context, topic string, h bus.Handler) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handlers[topic] = append(b.handlers[topic], h)
	return nil
}

func safeCall(ctx context.Context, h bus.Handler, e bus.Event) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("паника: %v\n%s", r, debug.Stack())
		}
	}()
	return h(ctx, e)
}

func (b *Bus) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}
