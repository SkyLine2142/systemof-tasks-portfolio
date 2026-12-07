package notify

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestWorkerRequeuesOnDatabaseError(t *testing.T) {
	ctx := context.Background()
	config, err := pgxpool.ParseConfig("postgres://localhost/calendar_test?sslmode=disable&pool_min_conns=0&pool_min_idle_conns=0")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	pool.Close()

	worker := NewWorker(pool)
	const id = 42
	worker.push(queueItem{deliveryID: id, fireAt: time.Now().Add(-time.Second)})
	start := time.Now()
	worker.dispatchDue(ctx)

	if worker.h.Len() != 1 || worker.h[0].deliveryID != id {
		t.Fatalf("queued deliveries = %v, want delivery %d", worker.h, id)
	}
	if worker.h[0].fireAt.Before(start.Add(enqueueRetryDelay)) {
		t.Fatalf("retry was not delayed: %v", worker.h[0].fireAt)
	}
}
