package inmemory

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"systemOf/internal/bus"
)

func TestPublishReturnsHandlerError(t *testing.T) {
	b := New()
	boom := errors.New("обработчик не смог")
	_ = b.Subscribe(context.Background(), "t", func(context.Context, bus.Event) error { return boom })

	if err := b.Publish(context.Background(), bus.Event{Topic: "t"}); !errors.Is(err, boom) {
		t.Fatalf("ожидали ошибку обработчика, получили %v", err)
	}
}

func TestPublishRunsAllHandlersAndJoinsErrors(t *testing.T) {
	b := New()
	first := errors.New("первый")
	second := errors.New("второй")
	var handled atomic.Int32
	_ = b.Subscribe(context.Background(), "t", func(context.Context, bus.Event) error { return first })
	_ = b.Subscribe(context.Background(), "t", func(context.Context, bus.Event) error {
		handled.Add(1)
		return nil
	})
	_ = b.Subscribe(context.Background(), "t", func(context.Context, bus.Event) error { return second })

	err := b.Publish(context.Background(), bus.Event{Topic: "t"})
	if !errors.Is(err, first) || !errors.Is(err, second) {
		t.Fatalf("ожидали обе ошибки, получили %v", err)
	}
	if handled.Load() != 1 {
		t.Fatal("после ошибки первого подписчика остальные не были вызваны")
	}
}

func TestPublishWithoutSubscribersSucceeds(t *testing.T) {
	b := New()
	if err := b.Publish(context.Background(), bus.Event{Topic: "никто-не-слушает"}); err != nil {
		t.Fatalf("событие без подписчиков — не ошибка, получили %v", err)
	}
}

func TestPublishAfterCloseFails(t *testing.T) {
	b := New()
	_ = b.Close()
	if err := b.Publish(context.Background(), bus.Event{Topic: "t"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("ожидали ErrClosed, получили %v", err)
	}
	_ = b.Close()
}

func TestHandlerPanicDoesNotStopBus(t *testing.T) {
	b := New()
	var handled atomic.Int32
	_ = b.Subscribe(context.Background(), "t", func(_ context.Context, e bus.Event) error {
		if e.Key == "boom" {
			panic("boom")
		}
		handled.Add(1)
		return nil
	})

	if err := b.Publish(context.Background(), bus.Event{Topic: "t", Key: "boom"}); err == nil {
		t.Fatal("паника обработчика должна возвращаться как ошибка доставки")
	}
	if err := b.Publish(context.Background(), bus.Event{Topic: "t", Key: "ok"}); err != nil {
		t.Fatalf("после паники шина перестала доставлять события: %v", err)
	}
	if handled.Load() != 1 {
		t.Fatal("после паники обработчика шина перестала доставлять события")
	}
}
