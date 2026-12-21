package outbox

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/notify"
	"github.com/xiaoxiaoniu1/PulseFeed/internal/platform/testdb"
)

type rejectSpy struct {
	amqp.Acknowledger
	rejected bool
}

func (s *rejectSpy) Reject(_ uint64, requeue bool) error {
	s.rejected = !requeue
	return nil
}

func TestRejectInvalidMessage(t *testing.T) {
	const id = "12345678-1234-1234-1234-123456789abc"
	for _, d := range []amqp.Delivery{
		{},
		{MessageId: id, Body: []byte("22345678-1234-1234-1234-123456789abc")},
		{MessageId: "invalid", Body: []byte("invalid")},
		{MessageId: "12345678x1234-1234-1234-123456789abc", Body: []byte("12345678x1234-1234-1234-123456789abc")},
	} {
		spy := &rejectSpy{}
		d.Acknowledger = spy
		if err := handle(t.Context(), nil, d); err != nil || !spy.rejected {
			t.Fatalf("expected reject without requeue for %q: %v", d.MessageId, err)
		}
	}
}

// Break the connection exactly when the consumer would send basic.ack.
type loseAck struct {
	amqp.Acknowledger
	conn *amqp.Connection
}

func (a loseAck) Ack(uint64, bool) error {
	if err := a.conn.Close(); err != nil {
		return err
	}
	return amqp.ErrClosed
}

func get(t *testing.T, ch *amqp.Channel, name string) amqp.Delivery {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		d, ok, err := ch.Get(name, false)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			return d
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("no delivery on %s", name)
	return amqp.Delivery{}
}

func TestRabbitMQRecovery(t *testing.T) {
	url := os.Getenv("RABBITMQ_TEST_URL")
	if url == "" {
		t.Skip("set RABBITMQ_TEST_URL to run the RabbitMQ integration test")
	}
	ctx := t.Context()
	db := testdb.New(t)
	h := notify.New(db, testdb.Redis(t))
	name := "pulsefeed.test." + rand.Text()
	open := func() (*amqp.Connection, *amqp.Channel) {
		t.Helper()
		conn, err := amqp.DialConfig(url, amqp.Config{Dial: amqp.DefaultDial(5 * time.Second)})
		if err != nil {
			t.Fatal("cannot connect to RABBITMQ_TEST_URL")
		}
		t.Cleanup(func() { conn.Close() })
		ch, err := conn.Channel()
		if err != nil {
			t.Fatal(err)
		}
		return conn, ch
	}
	_, admin := open()
	t.Cleanup(func() {
		for _, q := range []string{name, name + ".dead"} {
			if _, err := admin.QueueDelete(q, false, false, false); err != nil {
				t.Error(err)
			}
		}
	})
	if err := declare(admin, name); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `
		insert into users (handle, token_hash) values ('ann', 'a'), ('bob', 'b');
		insert into posts (user_id, body) values (1, 'hello');
		insert into like_outbox (actor_id, post_id, traceparent) values
			(2, 1, '00-0123456789abcdef0123456789abcdef-1234567890abcdef-01')`); err != nil {
		t.Fatal(err)
	}

	// Both a disconnected publisher and a mandatory return must leave the
	// event pending. Advance its lease in SQL rather than sleeping 15 seconds.
	for i, target := range []string{name, name + ".missing", name} {
		conn, ch := open()
		if err := ch.Confirm(false); err != nil {
			t.Fatal(err)
		}
		returns := ch.NotifyReturn(make(chan amqp.Return, 1))
		if i == 0 {
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
		}
		err := relayOne(ctx, db, ch, returns, target)
		if i == 2 {
			if err != nil {
				t.Fatal(err)
			}
			break
		}
		if err == nil {
			t.Fatalf("attempt %d unexpectedly succeeded", i+1)
		}
		tag, err := db.Exec(ctx, `
			update like_outbox set next_attempt_at = now()
			where published_at is null and processed_at is null and attempts = $1 and next_attempt_at > now()`, i+1)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("event not pending after attempt %d: %v", i+1, err)
		}
	}

	conn, ch := open()
	d := get(t, ch, name)
	if d.DeliveryMode != amqp.Persistent || d.Headers["traceparent"] != "00-0123456789abcdef0123456789abcdef-1234567890abcdef-01" {
		t.Fatal("persistence or trace context missing")
	}
	d.Acknowledger = loseAck{d.Acknowledger, conn}
	if err := handle(ctx, h, d); !errors.Is(err, amqp.ErrClosed) {
		t.Fatalf("expected lost ACK, got %v", err)
	}
	check := func() {
		t.Helper()
		var n int
		err := db.QueryRow(ctx, `
			select count(*) from notifications n join like_outbox o using (post_id, actor_id)
			where n.user_id = 1 and o.published_at is not null and o.processed_at is not null and attempts = 3`).Scan(&n)
		if err != nil || n != 1 {
			t.Fatalf("want one committed notification and receipt, got %d: %v", n, err)
		}
	}
	check()
	_, ch = open()
	again := get(t, ch, name)
	if !again.Redelivered || again.MessageId != d.MessageId {
		t.Fatal("unacknowledged event was not redelivered")
	}
	if err := handle(ctx, h, again); err != nil {
		t.Fatal(err)
	}
	check()

	// Bad data and unknown IDs must go to the dead-letter queue, never loop.
	for _, bad := range []string{"broken", "00000000-0000-0000-0000-000000000000"} {
		msg := amqp.Publishing{MessageId: bad, Body: []byte(bad)}
		if err := ch.PublishWithContext(ctx, "", name, true, false, msg); err != nil {
			t.Fatal(err)
		}
		if err := handle(ctx, h, get(t, ch, name)); err != nil {
			t.Fatal(err)
		}
		dead := get(t, ch, name+".dead")
		if dead.MessageId != bad {
			t.Fatal("wrong dead letter")
		}
		if err := dead.Ack(false); err != nil {
			t.Fatal(err)
		}
	}
	check()
}

type fakeConfirmation struct {
	ack  bool
	wait func(context.Context) error
}

func (c fakeConfirmation) WaitContext(ctx context.Context) (bool, error) {
	if c.wait != nil {
		if err := c.wait(ctx); err != nil {
			return false, err
		}
	}
	return c.ack, nil
}

func (c fakeConfirmation) Acked() bool { return c.ack }

func batchEvents(n int) []event {
	events := make([]event, n)
	for i := range events {
		events[i] = event{ID: pgtype.UUID{Bytes: [16]byte{byte(i + 1)}, Valid: true}, Traceparent: "parent"}
	}
	return events
}

func TestBatchRelayFull(t *testing.T) {
	events := batchEvents(batchSize)
	ids, err := publishBatch(t.Context(), events, nil, func(context.Context, amqp.Publishing) (confirmation, error) {
		return fakeConfirmation{ack: true}, nil
	})
	if err != nil || len(ids) != batchSize {
		t.Fatalf("confirmed %d of %d: %v", len(ids), batchSize, err)
	}
	for i, e := range events {
		if ids[i] != e.ID {
			t.Fatalf("confirmed %s, want %s", ids[i], e.ID)
		}
	}
}

func TestBatchRelay(t *testing.T) {
	events := batchEvents(5)
	returns := make(chan amqp.Return, len(events))
	var sent, waited int
	ids, err := publishBatch(t.Context(), events, returns, func(ctx context.Context, msg amqp.Publishing) (confirmation, error) {
		i := sent
		sent++
		if msg.MessageId != events[i].ID.String() || string(msg.Body) != msg.MessageId ||
			msg.DeliveryMode != amqp.Persistent || msg.Headers["traceparent"] != events[i].Traceparent {
			t.Fatalf("unexpected publication %d: %+v", i, msg)
		}
		return fakeConfirmation{ack: i != 2, wait: func(waitCtx context.Context) error {
			if sent != len(events) || waitCtx != ctx {
				t.Fatal("expected a full pipeline and a shared confirm deadline")
			}
			waited++
			if i == 1 || i == 3 {
				returns <- amqp.Return{MessageId: msg.MessageId}
			}
			return nil
		}}, nil
	})
	if err == nil || waited != len(events) || len(returns) != 0 {
		t.Fatalf("waited %d times, %d returns left, error %v", waited, len(returns), err)
	}
	if want := []pgtype.UUID{events[0].ID, events[4].ID}; !slices.Equal(ids, want) {
		t.Fatalf("IDs for published_at = %v, want %v", ids, want)
	}
}

func TestBatchRelaySendFailure(t *testing.T) {
	events := batchEvents(4)
	returns := make(chan amqp.Return, 1)
	sent := 0
	ids, err := publishBatch(t.Context(), events, returns, func(context.Context, amqp.Publishing) (confirmation, error) {
		sent++
		if sent == 3 {
			returns <- amqp.Return{MessageId: events[1].ID.String()}
			close(returns)
			return nil, amqp.ErrClosed
		}
		return fakeConfirmation{ack: true}, nil
	})
	if !errors.Is(err, amqp.ErrClosed) || sent != 3 || !slices.Equal(ids, []pgtype.UUID{events[0].ID}) {
		t.Fatalf("send failure: sent %d, confirmed %v, error %v", sent, ids, err)
	}
}

func TestBatchRelayTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events := batchEvents(3)
		start := time.Now()
		ids, err := publishBatch(t.Context(), events, nil, func(ctx context.Context, msg amqp.Publishing) (confirmation, error) {
			if msg.MessageId == events[1].ID.String() {
				return fakeConfirmation{wait: func(ctx context.Context) error {
					<-ctx.Done()
					return ctx.Err()
				}}, nil
			}
			// Both other ACKs arrived before the second message timed out.
			return fakeConfirmation{ack: true, wait: context.Context.Err}, nil
		})
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 5*time.Second {
			t.Fatalf("elapsed %v, error %v", time.Since(start), err)
		}
		if !slices.Equal(ids, []pgtype.UUID{events[0].ID, events[2].ID}) {
			t.Fatalf("lost an ACK after timeout: %v", ids)
		}
	})
}

func TestPruneProcessed(t *testing.T) {
	db := testdb.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := db.Exec(ctx, `
		insert into users (handle, token_hash) values ('ann', 'a'), ('bob', 'b');
		insert into posts (user_id, body) values (1, 'hello');
		insert into like_outbox (actor_id, post_id, processed_at) values
			(2, 1, now() - interval '4 days'), (2, 1, now() - interval '3 days'),
			(2, 1, now() - interval '2 days'), (2, 1, now()), (2, 1, null)`)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `select event_id from like_outbox order by processed_at limit 1 for update`); err != nil {
		t.Fatal(err)
	}
	check := func(limit int, want int64) {
		t.Helper()
		if n, err := PruneProcessed(ctx, db, 24*time.Hour, limit); err != nil || n != want {
			t.Fatalf("pruned %d events, want %d: %v", n, want, err)
		}
	}
	check(1, 1)
	check(10, 1) // the oldest receipt is still locked
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	check(10, 1)
	check(10, 0)
	var total, processed int
	err = db.QueryRow(ctx, `select count(*), count(processed_at) from like_outbox`).Scan(&total, &processed)
	if err != nil || total != 2 || processed != 1 {
		t.Fatalf("remaining events = %d, processed = %d: %v", total, processed, err)
	}
}
