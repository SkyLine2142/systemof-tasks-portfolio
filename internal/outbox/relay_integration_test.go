package outbox

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"systemOf/internal/bus"
	"systemOf/internal/bus/inmemory"
	"systemOf/internal/domain"
)

func TestIntegration_RelayRetryAndShutdown(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL не задан")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = "pg_catalog"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	topic := "relay-test-" + domain.NewID()
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM core.outbox_events WHERE topic = $1`, topic); err != nil {
			t.Error(err)
		}
	})

	for _, key := range []string{"retry", "new"} {
		if err := Enqueue(ctx, pool, topic, key, key); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	if _, err := pool.Exec(ctx, `
		UPDATE core.outbox_events
		SET created_at = $2, retry_at = CASE WHEN aggregate_id = 'retry' THEN $3::timestamptz END
		WHERE topic = $1`, topic, old, old.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}

	b := inmemory.New()
	r := NewRelay(pool, b)
	attemptA, err := r.claim(ctx)
	if err != nil || attemptA.topic != topic || attemptA.aggregateID != "retry" {
		t.Fatalf("expected the ready retry to be claimed first, got %+v (%v)", attemptA, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE core.outbox_events SET retry_at = $2 WHERE id = $1`,
		attemptA.id, old.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	attemptB, err := r.claim(ctx)
	if err != nil || attemptB.id != attemptA.id || attemptB.attempt != attemptA.attempt+1 {
		t.Fatalf("expected a new claim for the same event, got %+v (%v)", attemptB, err)
	}
	failure := errors.New("a" + strings.Repeat("я", 501))
	for _, outcome := range []error{nil, failure} {
		if err := r.finishAttempt(ctx, attemptA, outcome); !errors.Is(err, errClaimLost) {
			t.Fatalf("stale claim finished with %v, want errClaimLost", err)
		}
	}

	tickCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	var published []bus.Event
	if err := b.Subscribe(ctx, topic, func(ctx context.Context, e bus.Event) error {
		published = append(published, e)
		if _, ok := ctx.Deadline(); !ok {
			t.Error("Publish received no deadline")
		}
		if len(published) == 1 {
			return failure
		}
		stop()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.deliver(tickCtx, attemptB, time.Now().Add(deliveryTimeout)); !errors.Is(err, failure) {
		t.Fatalf("deliver returned %v, want publication failure", err)
	}
	var lastError string
	var retryScheduled bool
	if err := pool.QueryRow(ctx, `
		SELECT last_error, retry_at > now() AND retry_at < now() + interval '30 seconds'
		FROM core.outbox_events WHERE id = $1`, attemptB.id).Scan(&lastError, &retryScheduled); err != nil {
		t.Fatal(err)
	}
	if lastError != truncate(failure.Error()) || !retryScheduled {
		t.Fatal("publication error and backoff were not recorded")
	}
	if _, err := pool.Exec(ctx, `UPDATE core.outbox_events SET retry_at = $2 WHERE id = $1`,
		attemptB.id, old.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}

	if err := r.tick(tickCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("tick returned %v, want cancellation", err)
	}
	if len(published) != 2 || published[0].ID != attemptA.id || published[1].ID != attemptA.id ||
		published[0].Key != "retry" || published[1].Key != "retry" {
		t.Fatalf("expected two deliveries with the same event ID and aggregate key, got %+v", published)
	}
	var dispatched bool
	var newAttempts int
	if err := pool.QueryRow(ctx, `
		SELECT dispatched_at IS NOT NULL AND last_error IS NULL,
		       (SELECT attempts FROM core.outbox_events WHERE topic = $2 AND aggregate_id = 'new')
		FROM core.outbox_events WHERE id = $1`, attemptA.id, topic).Scan(&dispatched, &newAttempts); err != nil {
		t.Fatal(err)
	}
	if !dispatched || newAttempts != 0 {
		t.Fatalf("on shutdown dispatched = %t, next attempts = %d", dispatched, newAttempts)
	}
}
