package events

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// deadLetterGroup remembers how far people have worked through the dead letters.
const deadLetterGroup = "dead-letters-done"

// DeadLetter is an event that a consumer could not handle.
type DeadLetter struct {
	Topic     string // where it came from, without the prefix
	Key       string
	Value     []byte
	Error     string
	At        time.Time
	partition int32
	offset    int64
}

// DeadLetters returns the ones that nobody has finished yet.
func (b Bus) DeadLetters(ctx context.Context) ([]DeadLetter, error) {
	cl, err := b.Client()
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	done, err := kadm.NewClient(cl).FetchOffsets(ctx, b.Prefix+deadLetterGroup)
	if err != nil {
		return nil, err
	}
	var letters []DeadLetter
	err = b.read(ctx, DeadLetters, func(partition int32) int64 {
		o, _ := done.Lookup(b.Topic(DeadLetters), partition)
		return o.At
	}, func(r *kgo.Record) error {
		l := DeadLetter{Key: string(r.Key), Value: r.Value, At: r.Timestamp, partition: r.Partition, offset: r.Offset}
		for _, h := range r.Headers {
			switch h.Key {
			case "topic":
				l.Topic = string(h.Value)[min(len(b.Prefix), len(h.Value)):]
			case "error":
				l.Error = string(h.Value)
			}
		}
		letters = append(letters, l)
		return nil
	})
	return letters, err
}

// Resend puts an event back at the end of the topic that it came from. If it still
// cannot be handled, it becomes a new dead letter.
//
// It refuses stock events. Their topic keeps only the newest event of each product, so
// an old one sent again could replace the right numbers. The catalog can be rebuilt
// instead, because the event is still in its topic.
func (b Bus) Resend(ctx context.Context, l DeadLetter) error {
	if l.Topic != Orders {
		return fmt.Errorf("events of %q cannot be sent again", l.Topic)
	}
	cl, err := b.Client()
	if err != nil {
		return err
	}
	defer cl.Close()
	return cl.ProduceSync(ctx, &kgo.Record{Topic: b.Topic(l.Topic), Key: []byte(l.Key), Value: l.Value}).FirstErr()
}

// FinishDeadLetters marks these, and all before them, as done. They stay in the topic.
func (b Bus) FinishDeadLetters(ctx context.Context, letters []DeadLetter) error {
	next := map[int32]int64{}
	for _, l := range letters {
		next[l.partition] = max(next[l.partition], l.offset+1)
	}
	offsets := kadm.Offsets{}
	for p, at := range next {
		offsets.AddOffset(b.Topic(DeadLetters), p, at, -1)
	}
	cl, err := b.Client()
	if err != nil {
		return err
	}
	defer cl.Close()
	return kadm.NewClient(cl).CommitAllOffsets(ctx, b.Prefix+deadLetterGroup, offsets)
}
