package outbox

import (
	"crypto/rand"
	"errors"
	"os"
	"testing"
	"time"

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
