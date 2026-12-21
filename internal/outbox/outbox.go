// Package outbox delivers like notifications through RabbitMQ. Messages carry
// an opaque event ID. The durable payload and receipt live in PostgreSQL.
package outbox

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/notify"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/tracing"
)

const (
	queue     = "pulsefeed.likes.v1"
	batchSize = 64
)

// Run keeps separate connections so publisher flow control cannot block ACKs.
func Run(ctx context.Context, db *pgxpool.Pool, h *notify.Handler, url string) {
	var wg sync.WaitGroup
	wg.Go(func() {
		reconnect(ctx, url, "publisher", func(ch *amqp.Channel) error {
			return relay(ctx, db, ch, queue)
		})
	})
	wg.Go(func() {
		reconnect(ctx, url, "consumer", func(ch *amqp.Channel) error {
			return consume(ctx, h, ch, queue)
		})
	})
	wg.Wait()
}

func reconnect(ctx context.Context, url, role string, work func(*amqp.Channel) error) {
	for delay := time.Second; ctx.Err() == nil; delay = min(delay*2, 30*time.Second) {
		start := time.Now()
		err := session(ctx, url, work)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) >= time.Minute {
			delay = time.Second
		}
		slog.Warn("restarting RabbitMQ connection", "role", role, "error", err, "delay", delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// PublishWithContext cannot interrupt a socket write already in progress.
type boundedConn struct{ net.Conn }

func (c boundedConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

func session(ctx context.Context, url string, work func(*amqp.Channel) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	conn, err := amqp.DialConfig(url, amqp.Config{Dial: func(network, addr string) (net.Conn, error) {
		d := net.Dialer{Timeout: 5 * time.Second}
		c, err := d.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		context.AfterFunc(ctx, func() { c.Close() })
		return boundedConn{c}, c.SetDeadline(time.Now().Add(5 * time.Second))
	}})
	if err != nil {
		return errors.New("RabbitMQ dial failed") // a URL parse error can contain credentials
	}
	defer func() { conn.CloseDeadline(time.Now().Add(time.Second)) }()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := declare(ch, queue); err != nil {
		return err
	}
	return work(ch)
}

func declare(ch *amqp.Channel, name string) error {
	if _, err := ch.QueueDeclare(name+".dead", true, false, false, false, nil); err != nil {
		return err
	}
	_, err := ch.QueueDeclare(name, true, false, false, false, amqp.Table{
		"x-queue-type":              "quorum",
		"x-delivery-limit":          int32(20),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": name + ".dead",
	})
	return err
}

func relay(ctx context.Context, db *pgxpool.Pool, ch *amqp.Channel, name string) error {
	if err := ch.Confirm(false); err != nil {
		return err
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, batchSize))
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	for ctx.Err() == nil {
		n, err := relayBatch(ctx, db, ch, returns, name, batchSize)
		if err != nil {
			return err
		}
		if n == batchSize {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-closed:
			return amqp.ErrClosed
		case <-time.After(250 * time.Millisecond):
		}
	}
	return ctx.Err()
}

func relayOne(ctx context.Context, db *pgxpool.Pool, ch *amqp.Channel, returns <-chan amqp.Return, name string) error {
	n, err := relayBatch(ctx, db, ch, returns, name, 1)
	if err == nil && n == 0 {
		return pgx.ErrNoRows
	}
	return err
}

type event struct {
	ID          pgtype.UUID
	Traceparent string
}

func relayBatch(ctx context.Context, db *pgxpool.Pool, ch *amqp.Channel, returns <-chan amqp.Return, name string, limit int) (int, error) {
	rows, err := db.Query(ctx, `
		update like_outbox o
		set attempts = attempts + 1, next_attempt_at = now() + interval '15 seconds'
		where o.event_id in (
			select event_id from like_outbox
			where published_at is null and processed_at is null and next_attempt_at <= now()
			order by next_attempt_at, event_id
			limit $1
			for update skip locked
		)
		returning o.event_id, o.traceparent`, limit)
	if err != nil {
		return 0, err
	}
	events, err := pgx.CollectRows(rows, pgx.RowToStructByPos[event])
	if err != nil || len(events) == 0 {
		return 0, err
	}

	ids, publishErr := publishBatch(ctx, events, returns, func(ctx context.Context, msg amqp.Publishing) (confirmation, error) {
		return ch.PublishWithDeferredConfirmWithContext(ctx, "", name, true, false, msg)
	})
	if len(ids) > 0 {
		// Give confirmed messages a bounded write even during shutdown.
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, err := db.Exec(writeCtx, `update like_outbox set published_at = now() where event_id = any($1::uuid[])`, ids)
		if err != nil {
			return 0, errors.Join(publishErr, err)
		}
	}
	return len(ids), publishErr
}

type confirmation interface {
	WaitContext(context.Context) (bool, error)
	Acked() bool
}

func publishBatch(ctx context.Context, events []event, returns <-chan amqp.Return,
	publish func(context.Context, amqp.Publishing) (confirmation, error),
) ([]pgtype.UUID, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	type pending struct {
		id      pgtype.UUID
		confirm confirmation
	}
	sent := make([]pending, 0, len(events))
	var batchErr error
	for _, e := range events {
		id := e.ID.String()
		c, err := publish(ctx, amqp.Publishing{
			DeliveryMode: amqp.Persistent, MessageId: id, Body: []byte(id),
			Headers: amqp.Table{"traceparent": e.Traceparent},
		})
		if err != nil {
			batchErr = err
			break
		}
		sent = append(sent, pending{e.ID, c})
	}

	ids := make([]pgtype.UUID, 0, len(sent))
	for _, p := range sent {
		ack, err := p.confirm.WaitContext(ctx)
		if err != nil {
			batchErr = err
			// A later confirmation may already be ready when the deadline fires.
			ack = p.confirm.Acked()
		}
		if ack {
			ids = append(ids, p.id)
		}
	}

	// RabbitMQ sends basic.return before confirming a mandatory publish.
	returned := make(map[string]bool)
drain:
	for {
		select {
		case ret, ok := <-returns:
			if !ok {
				batchErr = amqp.ErrClosed
				break drain
			}
			returned[ret.MessageId] = true
		default:
			break drain
		}
	}
	if len(returned) > 0 {
		ids = slices.DeleteFunc(ids, func(id pgtype.UUID) bool { return returned[id.String()] })
	}
	if batchErr == nil && len(ids) != len(events) {
		batchErr = errors.New("batch contains unconfirmed or unroutable messages")
	}
	return ids, batchErr
}

// PruneProcessed deletes at most limit completed events older than retention.
func PruneProcessed(ctx context.Context, db *pgxpool.Pool, retention time.Duration, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}
	tag, err := db.Exec(ctx, `
		delete from like_outbox where event_id in (
			select event_id from like_outbox
			where processed_at < now() - ($1 * interval '1 second')
			order by processed_at, event_id
			limit $2
			for update skip locked
		)`, retention.Seconds(), limit)
	return tag.RowsAffected(), err
}

func consume(ctx context.Context, h *notify.Handler, ch *amqp.Channel, name string) error {
	if err := ch.Qos(16, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.Consume(name, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-deliveries:
			if !ok {
				return amqp.ErrClosed
			}
			if err := handle(ctx, h, d); err != nil {
				return err // closing the connection requeues unfinished work
			}
		}
	}
}

func handle(ctx context.Context, h *notify.Handler, d amqp.Delivery) error {
	var id pgtype.UUID
	if len(d.Body) != 36 || d.MessageId != string(d.Body) || id.Scan(d.MessageId) != nil || id.String() != d.MessageId {
		return d.Reject(false)
	}
	parent, _ := d.Headers["traceparent"].(string)
	ctx, span := tracing.Start(tracing.Resume(ctx, parent), "rabbitmq.consume")
	defer span.End()
	if err := h.RunOutboxLike(ctx, id); err != nil {
		tracing.Fail(span)
		if errors.Is(err, notify.ErrUnknownLike) {
			return d.Reject(false)
		}
		return err
	}
	err := d.Ack(false)
	if err != nil {
		tracing.Fail(span)
	}
	return err
}
