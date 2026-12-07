package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"systemOf/internal/bus"
)

type pgxExecutor interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func Append(ctx context.Context, tx pgx.Tx, topic, aggregateID string, payload any) error {
	return insert(ctx, tx, topic, aggregateID, payload)
}

func Enqueue(ctx context.Context, pool *pgxpool.Pool, topic, aggregateID string, payload any) error {
	return insert(ctx, pool, topic, aggregateID, payload)
}

func insert(ctx context.Context, db pgxExecutor, topic, aggregateID string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = db.Exec(ctx,
		`INSERT INTO core.outbox_events (topic, aggregate_id, payload) VALUES ($1, $2, $3)`,
		topic, aggregateID, b)
	return err
}

const (
	lease = 2 * time.Minute

	deliveryTimeout = 90 * time.Second
	writeTimeout    = 5 * time.Second

	baseBackoff = 5 * time.Second
	maxBackoff  = 10 * time.Minute

	maxErrorLen = 1000
)

var errClaimLost = errors.New("outbox relay: попытка больше не владеет событием")

type Relay struct {
	pool       *pgxpool.Pool
	pub        bus.Publisher
	interval   time.Duration
	maxPerTick int
}

func NewRelay(pool *pgxpool.Pool, pub bus.Publisher) *Relay {
	return &Relay{pool: pool, pub: pub, interval: time.Second, maxPerTick: 100}
}

func (r *Relay) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := r.tick(ctx); err != nil && ctx.Err() == nil {
				slog.Error("outbox relay: ошибка обработки", "err", err)
			}
		}
	}
}

type claimedEvent struct {
	id          int64
	topic       string
	aggregateID string
	payload     []byte
	attempt     int
}

func (r *Relay) tick(ctx context.Context) error {
	for range r.maxPerTick {
		if err := ctx.Err(); err != nil {
			return err
		}
		deadline := time.Now().Add(deliveryTimeout)
		claimCtx, cancel := context.WithTimeout(ctx, writeTimeout)
		event, err := r.claim(claimCtx)
		cancel()
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := r.deliver(ctx, event, deadline); err != nil {
			slog.Error("outbox relay: публикация не удалась",
				"id", event.id, "topic", event.topic, "attempts", event.attempt, "err", err)
		}
	}
	return nil
}

func (r *Relay) claim(ctx context.Context) (claimedEvent, error) {
	var event claimedEvent
	err := r.pool.QueryRow(ctx, `
		UPDATE core.outbox_events
		SET attempts = attempts + 1, retry_at = clock_timestamp() + $1::integer * interval '1 second'
		WHERE id = (
			SELECT id FROM core.outbox_events
			WHERE dispatched_at IS NULL AND COALESCE(retry_at, created_at) <= statement_timestamp()
			ORDER BY COALESCE(retry_at, created_at), id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING id, topic, aggregate_id, payload, attempts`,
		int32(lease/time.Second)).Scan(&event.id, &event.topic, &event.aggregateID, &event.payload, &event.attempt)
	return event, err
}

func (r *Relay) deliver(ctx context.Context, event claimedEvent, deadline time.Time) error {
	pubCtx, cancelPublish := context.WithDeadline(ctx, deadline)
	if err := pubCtx.Err(); err != nil {
		cancelPublish()
		return err
	}
	pubErr := r.pub.Publish(pubCtx, bus.Event{ID: event.id, Topic: event.topic, Key: event.aggregateID, Payload: event.payload})
	cancelPublish()

	writeCtx, cancelWrite := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer cancelWrite()
	return errors.Join(pubErr, r.finishAttempt(writeCtx, event, pubErr))
}

func (r *Relay) finishAttempt(ctx context.Context, event claimedEvent, pubErr error) error {
	var (
		tag pgconn.CommandTag
		err error
	)
	if pubErr == nil {
		tag, err = r.pool.Exec(ctx, `
			UPDATE core.outbox_events SET dispatched_at = clock_timestamp(), last_error = NULL
			WHERE id = $1 AND attempts = $2 AND dispatched_at IS NULL AND retry_at > clock_timestamp()`,
			event.id, event.attempt)
	} else {
		tag, err = r.pool.Exec(ctx, `
			UPDATE core.outbox_events
			SET retry_at = clock_timestamp() + $3::integer * interval '1 second', last_error = $4
			WHERE id = $1 AND attempts = $2 AND dispatched_at IS NULL AND retry_at > clock_timestamp()`,
			event.id, event.attempt, int32(backoff(event.attempt)/time.Second), truncate(pubErr.Error()))
	}
	if err == nil && tag.RowsAffected() == 0 {
		return errClaimLost
	}
	return err
}

func backoff(attempts int) time.Duration {
	d := baseBackoff
	for i := 1; i < attempts && d < maxBackoff; i++ {
		d *= 2
	}
	return min(d, maxBackoff)
}

func truncate(s string) string {
	s = strings.ToValidUTF8(s, "�")
	s = strings.ReplaceAll(s, "\x00", "�")
	if len(s) <= maxErrorLen {
		return s
	}
	const suffix = "…"
	end := maxErrorLen - len(suffix)
	for !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end] + suffix
}

func PurgeDispatched(ctx context.Context, pool *pgxpool.Pool, olderThan time.Duration) (int64, error) {
	tag, err := pool.Exec(ctx,
		`DELETE FROM core.outbox_events WHERE dispatched_at < $1`, time.Now().Add(-olderThan))
	return tag.RowsAffected(), err
}
