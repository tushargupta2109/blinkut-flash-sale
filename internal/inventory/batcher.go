package inventory

import (
	"context"
	"hash/fnv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	workers      = 16
	queueSize    = 2000 // per worker; beyond this we answer "busy"
	maxBatch     = 256
	batchTimeout = 5 * time.Second
)

// Batcher groups reserve requests for the same SKU, so that a rush on one product
// costs a few transactions instead of thousands that queue on one row.
//
// It never waits to fill a batch. While a worker saves one batch, new requests
// collect in its queue and become the next one. Batches so grow only under load.
//
// It is only about speed. The row lock in Store keeps stock correct, so several
// copies of this service can run side by side.
type Batcher struct {
	store  *Store
	queues [workers]chan job
}

var batchSize = promauto.NewHistogram(prometheus.HistogramOpts{
	Name: "reserve_batch_size", Help: "Reserve requests saved in one transaction.",
	Buckets: []float64{1, 2, 5, 10, 25, 50, 100, 256},
})

type job struct {
	ctx   context.Context
	sku   SKU
	req   ReserveRequest
	reply chan ReserveResult
}

// NewBatcher starts the workers. They stop when ctx ends.
func NewBatcher(ctx context.Context, store *Store) *Batcher {
	b := &Batcher{store: store}
	for i := range b.queues {
		b.queues[i] = make(chan job, queueSize)
		go b.work(ctx, b.queues[i])
	}
	return b
}

// Reserve waits for its batch and returns the result. It returns ErrBusy at once
// when the queue is full, because a quick "try again" beats a slow timeout.
func (b *Batcher) Reserve(ctx context.Context, sku SKU, req ReserveRequest) (Reservation, error) {
	// The buffer lets a worker answer even if the caller has already gone.
	j := job{ctx: ctx, sku: sku, req: req, reply: make(chan ReserveResult, 1)}
	select {
	case b.queues[queueFor(sku)] <- j:
	default:
		return Reservation{}, ErrBusy
	}
	select {
	case res := <-j.reply:
		return res.Reservation, res.Err
	case <-ctx.Done():
		// The hold may still be made. If so, it expires by itself.
		return Reservation{}, ctx.Err()
	}
}

// queueFor always picks the same worker for the same SKU.
func queueFor(sku SKU) int {
	h := fnv.New32a()
	h.Write([]byte(sku.StoreID + "\x00" + sku.ProductID))
	return int(h.Sum32() % workers)
}

func (b *Batcher) work(ctx context.Context, queue <-chan job) {
	for {
		select {
		case <-ctx.Done():
			return
		case first := <-queue:
			b.run(ctx, collect(first, queue))
		}
	}
}

// collect takes whatever is already waiting, up to maxBatch.
func collect(first job, queue <-chan job) []job {
	jobs := []job{first}
	for len(jobs) < maxBatch {
		select {
		case j := <-queue:
			jobs = append(jobs, j)
		default:
			return jobs
		}
	}
	return jobs
}

func (b *Batcher) run(ctx context.Context, jobs []job) {
	groups := make(map[SKU][]job)
	for _, j := range jobs {
		if j.ctx.Err() == nil { // skip callers who gave up while waiting
			groups[j.sku] = append(groups[j.sku], j)
		}
	}
	for sku, group := range groups {
		batchSize.Observe(float64(len(group)))
		reqs := make([]ReserveRequest, len(group))
		for i, j := range group {
			reqs[i] = j.req
		}
		batchCtx, cancel := context.WithTimeout(ctx, batchTimeout)
		results, err := b.store.ReserveBatch(batchCtx, sku, reqs)
		cancel()
		for i, j := range group {
			if err != nil {
				j.reply <- ReserveResult{Err: err}
			} else {
				j.reply <- results[i]
			}
		}
	}
}
