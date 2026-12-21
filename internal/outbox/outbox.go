// Package outbox delivers like notifications through RabbitMQ. Messages carry
// an opaque event ID. The durable payload and receipt live in PostgreSQL.
package outbox

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/notify"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/tracing"
)

const queue = "pulsefeed.likes.v1"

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
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	for ctx.Err() == nil {
		err := relayOne(ctx, db, ch, returns, name)
		if errors.Is(err, pgx.ErrNoRows) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-closed:
				return amqp.ErrClosed
			case <-time.After(250 * time.Millisecond):
				continue
			}
		}
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func relayOne(ctx context.Context, db *pgxpool.Pool, ch *amqp.Channel, returns <-chan amqp.Return, name string) error {
	var id, parent string
	err := db.QueryRow(ctx, `
		update like_outbox set attempts = attempts + 1, next_attempt_at = now() + interval '15 seconds'
		where event_id = (
			select event_id from like_outbox
			where published_at is null and processed_at is null and next_attempt_at <= now()
			order by next_attempt_at, event_id
			limit 1
			for update skip locked
		) returning event_id::text, traceparent`).Scan(&id, &parent)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	confirmation, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", name, true, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent, MessageId: id, Body: []byte(id),
		Headers: amqp.Table{"traceparent": parent},
	})
	if err != nil {
		return err
	}
	ok, err := confirmation.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("publish not confirmed")
	}
	// RabbitMQ sends basic.return before confirming an unroutable mandatory
	// publish. Only one message is in flight on this channel.
	select {
	case <-returns:
		return errors.New("publish returned or channel closed")
	default:
	}
	_, err = db.Exec(ctx, `update like_outbox set published_at = now() where event_id = $1::text::uuid`, id)
	return err
}

func consume(ctx context.Context, h *notify.Handler, ch *amqp.Channel, name string) error {
	if err := ch.Qos(1, 0, false); err != nil {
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
