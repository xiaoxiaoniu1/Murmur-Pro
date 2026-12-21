package live

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"

	"github.com/redis/go-redis/v9"
)

const shards = 16

var channels [shards]string
var byChannel = make(map[string]int, shards)

func init() {
	for i := range channels {
		channels[i] = "pulsefeed:live:" + strconv.Itoa(i)
		byChannel[channels[i]] = i
	}
}

func shard(user int64) int {
	return int(uint64(user) % shards)
}

// message is what travels through Redis: an event, and the user it is for.
type message struct {
	User int64 `json:"user"`
	Event
}

// Publish announces e to user, on whichever servers they are connected to.
func Publish(ctx context.Context, rdb redis.Cmdable, user int64, e Event) error {
	b, err := json.Marshal(message{User: user, Event: e})
	if err != nil {
		return err
	}
	return rdb.Publish(ctx, channels[shard(user)], b).Err()
}

// Subscribe hands what is published to this server's streams, until ctx is cancelled.
func (h *Hub) Subscribe(ctx context.Context, rdb *redis.Client) {
	sub := rdb.Subscribe(ctx, channels[:]...)
	defer sub.Close()
	in := sub.ChannelWithSubscriptions()
	for {
		select {
		case <-ctx.Done():
			return
		case got, ok := <-in:
			if !ok {
				return
			}
			h.receive(got)
		}
	}
}

func (h *Hub) receive(got any) {
	switch got := got.(type) {
	case *redis.Subscription:
		// Redis acknowledges each channel separately, also on reconnect.
		if got.Kind == "subscribe" && got.Count == shards {
			slog.Info("listening for live updates")
			h.Reset()
		}
	case *redis.Message:
		if i, ok := byChannel[got.Channel]; !ok || !h.listening(i) {
			return
		}
		var m message
		if err := json.Unmarshal([]byte(got.Payload), &m); err != nil {
			slog.Error("a live update could not be read", "error", err)
			return
		}
		h.Deliver(m.User, m.Event)
	}
}
