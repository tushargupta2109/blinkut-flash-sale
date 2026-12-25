// Package events connects services to the event broker, Redpanda. It speaks the
// Kafka protocol, so Kafka itself would work as well.
package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	Stock       = "stock-events" // key: store:product
	Orders      = "order-events" // key: order id
	DeadLetters = "dead-letters" // events that no retry can fix

	partitions = 12
)

// Bus is where the broker is. Prefix keeps tests apart on a shared broker.
type Bus struct {
	Brokers []string
	Prefix  string
}

func (b Bus) Topic(name string) string { return b.Prefix + name }

func (b Bus) Client(opts ...kgo.Opt) (*kgo.Client, error) {
	return kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(b.Brokers...),
		kgo.ProducerLinger(0),
	}, opts...)...)
}

// CreateTopics makes the topics that do not exist yet.
func (b Bus) CreateTopics(ctx context.Context) error {
	cl, err := b.Client()
	if err != nil {
		return err
	}
	defer cl.Close()
	str := func(s string) *string { return &s }
	for name, config := range map[string]map[string]*string{
		// Each stock event has the full numbers, so the newest one per product is
		// enough to rebuild from. Compaction lets the broker drop the older ones.
		Stock:       {"cleanup.policy": str("compact")},
		Orders:      {"retention.ms": str("-1")},
		DeadLetters: {"retention.ms": str("-1")},
	} {
		res, err := kadm.NewClient(cl).CreateTopic(ctx, partitions, 1, config, b.Topic(name))
		if err == nil {
			err = res.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", name, err)
		}
	}
	return nil
}

// WaitReady creates the topics, trying again until the broker answers. Services call
// it in the background, so that they can start and sell while the broker is down.
func (b Bus) WaitReady(ctx context.Context, log *slog.Logger) error {
	for {
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := b.CreateTopics(attempt)
		cancel()
		if err == nil || ctx.Err() != nil {
			return ctx.Err()
		}
		log.Warn("event broker is not ready", "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}

// Permanent marks an error that will not go away by trying again, such as an event
// that cannot be read.
func Permanent(err error) error { return permanent{err} }

type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

type Handler func(ctx context.Context, value []byte) error

// Consume gives every event of a topic to handle, in order for each key, until ctx
// ends. An event may come more than once, so handle must be idempotent.
//
// If handle fails, Consume tries again until it works. It does not skip ahead,
// because that would break the order. Only a Permanent error moves an event aside,
// to the dead-letters topic.
func (b Bus) Consume(ctx context.Context, group, topic string, handle Handler, log *slog.Logger) error {
	cl, err := b.Client(
		kgo.ConsumerGroup(b.Prefix+group),
		kgo.ConsumeTopics(b.Topic(topic)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// We save our position ourselves, and only after the work is done.
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		// After a crash the broker keeps our events for the dead consumer until this
		// time has passed. The default of 45 seconds would leave product pages old.
		kgo.SessionTimeout(10*time.Second),
		kgo.HeartbeatInterval(2*time.Second),
	)
	if err != nil {
		return err
	}
	defer cl.CloseAllowingRebalance()

	for ctx.Err() == nil {
		fetches := cl.PollRecords(ctx, 2000)
		fetches.EachError(func(t string, p int32, err error) {
			if ctx.Err() == nil {
				log.Error("fetch failed", "topic", t, "partition", p, "error", err)
			}
		})
		// Partitions are independent, so they run side by side. Within one, order matters.
		var wg sync.WaitGroup
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, r := range p.Records {
					if b.handleOne(ctx, cl, r, handle, log) != nil {
						return // only when ctx ended
					}
				}
			}()
		})
		wg.Wait()
		if ctx.Err() != nil {
			break // some events may be unfinished, so do not save the position
		}
		if err := cl.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			log.Warn("could not save the position; some events will come again", "error", err)
		}
		cl.AllowRebalance()
	}
	return nil
}

func (b Bus) handleOne(ctx context.Context, cl *kgo.Client, r *kgo.Record, handle Handler, log *slog.Logger) error {
	for wait := 100 * time.Millisecond; ; wait = min(wait*2, 5*time.Second) {
		err := handle(ctx, r.Value)
		if err == nil {
			return nil
		}
		var p permanent
		if errors.As(err, &p) {
			log.Error("event moved to dead letters", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "error", err)
			err = cl.ProduceSync(ctx, &kgo.Record{
				Topic: b.Topic(DeadLetters), Key: r.Key, Value: r.Value,
				Headers: []kgo.RecordHeader{{Key: "topic", Value: []byte(r.Topic)}, {Key: "error", Value: []byte(err.Error())}},
			}).FirstErr()
			if err == nil {
				return nil
			}
		}
		if ctx.Err() == nil {
			log.Warn("event failed, will retry", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// ReadAll gives handle every event that is in the topic now, from the very first,
// and then returns. It does not touch any consumer group.
func (b Bus) ReadAll(ctx context.Context, topic string, handle Handler) (int, error) {
	count := 0
	err := b.read(ctx, topic, func(int32) int64 { return 0 }, func(r *kgo.Record) error {
		err := handle(ctx, r.Value)
		var p permanent
		if err != nil && !errors.As(err, &p) {
			return err
		}
		count++
		return nil
	})
	return count, err
}

// read gives each every record that is in the topic now. In each partition it starts at
// the offset that from returns, or at the first record if that is later.
func (b Bus) read(ctx context.Context, topic string, from func(int32) int64, each func(*kgo.Record) error) error {
	probe, err := b.Client()
	if err != nil {
		return err
	}
	defer probe.Close()
	name := b.Topic(topic)
	adm := kadm.NewClient(probe)
	starts, err := adm.ListStartOffsets(ctx, name)
	if err != nil {
		return err
	}
	ends, err := adm.ListEndOffsets(ctx, name)
	if err != nil {
		return err
	}
	if err := errors.Join(starts.Error(), ends.Error()); err != nil {
		return err
	}
	begin := map[int32]kgo.Offset{}
	left := map[int32]int64{} // partition -> the offset to stop at
	ends.Each(func(e kadm.ListedOffset) {
		s, ok := starts.Lookup(name, e.Partition)
		if at := max(s.Offset, from(e.Partition)); ok && at < e.Offset {
			begin[e.Partition] = kgo.NewOffset().At(at)
			left[e.Partition] = e.Offset
		}
	})
	if len(left) == 0 {
		return nil
	}
	cl, err := b.Client(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{name: begin}))
	if err != nil {
		return err
	}
	defer cl.Close()

	for len(left) > 0 {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := fetches.Err(); err != nil {
			return err
		}
		for _, r := range fetches.Records() {
			end, ok := left[r.Partition]
			if !ok {
				continue
			}
			// Compaction may have removed the event at end-1, but only because the same
			// key has a newer one. So an event at or past that point always comes, and it
			// must be handled too.
			if r.Offset >= end-1 {
				delete(left, r.Partition)
			}
			if err := each(r); err != nil {
				return err
			}
		}
	}
	return nil
}
