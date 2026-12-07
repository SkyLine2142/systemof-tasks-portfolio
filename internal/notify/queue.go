package notify

import (
	"container/heap"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"systemOf/internal/bus"
	"systemOf/internal/domain"
	"systemOf/internal/outbox"
)

const enqueueRetryDelay = 5 * time.Second

type queueItem struct {
	deliveryID int64
	fireAt     time.Time
}

type deliveryHeap []queueItem

func (h deliveryHeap) Len() int           { return len(h) }
func (h deliveryHeap) Less(i, j int) bool { return h[i].fireAt.Before(h[j].fireAt) }
func (h deliveryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *deliveryHeap) Push(x any)        { *h = append(*h, x.(queueItem)) }
func (h *deliveryHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type Worker struct {
	pool *pgxpool.Pool

	mu    sync.Mutex
	h     deliveryHeap
	reset chan struct{}
}

func NewWorker(pool *pgxpool.Pool) *Worker {
	return &Worker{
		pool:  pool,
		reset: make(chan struct{}, 1),
	}
}

func (w *Worker) Start(ctx context.Context, consumer bus.Consumer) error {
	if err := w.loadPending(ctx); err != nil {
		return fmt.Errorf("notify: загрузка pending-доставок: %w", err)
	}
	return consumer.Subscribe(ctx, domain.TopicDeliveryScheduled, w.handleScheduled)
}

func (w *Worker) loadPending(ctx context.Context) error {
	rows, err := w.pool.Query(ctx,
		`SELECT id, fire_at FROM deliveries WHERE state = 'pending'`)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var delivery queueItem
		if err := rows.Scan(&delivery.deliveryID, &delivery.fireAt); err != nil {
			return err
		}
		w.mu.Lock()
		heap.Push(&w.h, delivery)
		w.mu.Unlock()
	}
	slog.Info("notify: очередь загружена", "pending", w.len())
	return rows.Err()
}

func (w *Worker) handleScheduled(ctx context.Context, e bus.Event) error {
	var evt domain.DeliveryScheduled
	if err := json.Unmarshal(e.Payload, &evt); err != nil {
		return fmt.Errorf("notify: разбор DeliveryScheduled: %w", err)
	}

	w.push(queueItem{deliveryID: evt.DeliveryID, fireAt: evt.FireAt})
	return nil
}

func (w *Worker) push(item queueItem) {
	w.mu.Lock()
	wasEarliest := w.h.Len() == 0 || item.fireAt.Before(w.h[0].fireAt)
	heap.Push(&w.h, item)
	w.mu.Unlock()

	if wasEarliest {
		select {
		case w.reset <- struct{}{}:
		default:
		}
	}
}

func (w *Worker) Run(ctx context.Context) error {
	for {
		wait := w.nextWait()

		var (
			timer  *time.Timer
			timerC <-chan time.Time
		)
		if wait != nil {
			timer = time.NewTimer(*wait)
			timerC = timer.C
		}

		select {
		case <-ctx.Done():
			stopTimer(timer)
			return ctx.Err()
		case <-w.reset:
		case <-timerC:
			w.dispatchDue(ctx)
		}
		stopTimer(timer)
	}
}

func stopTimer(t *time.Timer) {
	if t != nil {
		t.Stop()
	}
}

func (w *Worker) len() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.h.Len()
}

func (w *Worker) nextWait() *time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.h.Len() == 0 {
		return nil
	}
	d := time.Until(w.h[0].fireAt)
	if d < 0 {
		d = 0
	}
	return &d
}

func (w *Worker) dispatchDue(ctx context.Context) {
	now := time.Now()
	w.mu.Lock()
	var due []queueItem
	for w.h.Len() > 0 && !w.h[0].fireAt.After(now) {
		due = append(due, heap.Pop(&w.h).(queueItem))
	}
	w.mu.Unlock()

	for _, delivery := range due {

		queued, err := w.queueDelivery(ctx, delivery.deliveryID)
		if err != nil {
			slog.Error("notify: не удалось пометить доставку отправленной", "delivery_id", delivery.deliveryID, "err", err)
			delivery.fireAt = time.Now().Add(enqueueRetryDelay)
			w.push(delivery)
			continue
		}
		if !queued {
			continue
		}

		slog.Info("notify: доставка готова к отправке", "delivery_id", delivery.deliveryID, "fire_at", delivery.fireAt)
	}
}

func (w *Worker) queueDelivery(ctx context.Context, deliveryID int64) (bool, error) {
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var itemID, channel, workspaceID string
	err = tx.QueryRow(ctx, `
		UPDATE deliveries d SET state = 'sent'
		FROM items i
		WHERE d.id = $1 AND d.state = 'pending' AND i.id = d.item_id
		  AND d.fire_at <= $2
		  AND i.status = 'pending'
		  AND d.occurrence_at = CASE WHEN i.kind = 'event' THEN i.starts_at ELSE i.due_at END
		RETURNING d.item_id, d.channel, i.workspace_id`,
		deliveryID, time.Now(),
	).Scan(&itemID, &channel, &workspaceID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	if err := outbox.Append(ctx, tx, domain.TopicDeliveryDue, itemID, domain.DeliveryDue{
		DeliveryID:  deliveryID,
		ItemID:      itemID,
		WorkspaceID: workspaceID,
		FireAt:      time.Now(),
		Channel:     channel,
	}); err != nil {
		return false, err
	}

	return true, tx.Commit(ctx)
}

const maxDeliveryAttempts = 4

func RetryBackoff(attempts int) time.Duration {
	switch {
	case attempts <= 1:
		return time.Minute
	case attempts == 2:
		return 5 * time.Minute
	default:
		return 15 * time.Minute
	}
}

func RetryDelivery(ctx context.Context, pool *pgxpool.Pool, deliveryID int64, cause error) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var attempts int
	err = tx.QueryRow(ctx,
		`SELECT attempts FROM deliveries WHERE id = $1 AND state = 'sent' FOR UPDATE`, deliveryID,
	).Scan(&attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	attempts++

	if attempts >= maxDeliveryAttempts {
		if _, err := tx.Exec(ctx,
			`UPDATE deliveries SET state = 'failed', attempts = $2, last_error = $3 WHERE id = $1`,
			deliveryID, attempts, cause.Error()); err != nil {
			return err
		}
		slog.Error("notify: доставка не удалась, попытки исчерпаны", "delivery_id", deliveryID, "attempts", attempts, "err", cause)
		return tx.Commit(ctx)
	}

	fireAt := time.Now().Add(RetryBackoff(attempts))
	if _, err := tx.Exec(ctx,
		`UPDATE deliveries SET state = 'pending', attempts = $2, last_error = $3, fire_at = $4 WHERE id = $1`,
		deliveryID, attempts, cause.Error(), fireAt); err != nil {
		return err
	}
	if err := outbox.Append(ctx, tx, domain.TopicDeliveryScheduled, fmt.Sprint(deliveryID),
		domain.DeliveryScheduled{DeliveryID: deliveryID, FireAt: fireAt}); err != nil {
		return err
	}
	slog.Warn("notify: доставка не удалась, повтор запланирован", "delivery_id", deliveryID, "attempts", attempts, "fire_at", fireAt, "err", cause)
	return tx.Commit(ctx)
}
