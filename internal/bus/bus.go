package bus

import "context"

type Event struct {
	ID      int64
	Topic   string
	Key     string
	Payload []byte
}

type Handler func(ctx context.Context, e Event) error

type Publisher interface {
	Publish(ctx context.Context, e Event) error
}

type Consumer interface {
	Subscribe(ctx context.Context, topic string, h Handler) error
}

type Bus interface {
	Publisher
	Consumer
	Close() error
}
