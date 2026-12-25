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

// Batcher groups the requests for one SKU, so that a rush on one product costs a few
// transactions instead of thousands that queue on one row. Confirms and releases go
// through it as well: one by one they would hold the lock, and every database
// connection, while new buyers wait.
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
	Name: "reserve_batch_size", Help: "Requests for one product saved in one transaction.",
	Buckets: []float64{1, 2, 5, 10, 25, 50, 100, 256},
})

// job is one waiting request. to says what it wants: Held is a new reservation, made
// from req. Confirmed and Released close the reservation id.
type job struct {
	ctx   context.Context
	sku   SKU
	to    Status
	req   ReserveRequest
	id    string
	reply chan Result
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

// Reserve holds units, or says why it cannot.
func (b *Batcher) Reserve(ctx context.Context, sku SKU, req ReserveRequest) (Reservation, error) {
	return b.do(job{ctx: ctx, sku: sku, to: Held, req: req})
}

// Confirm does the same as Store.Confirm, together with others.
func (b *Batcher) Confirm(ctx context.Context, id string) (Reservation, error) {
	return b.close(ctx, id, Confirmed)
}

// Release does the same as Store.Release, together with others.
func (b *Batcher) Release(ctx context.Context, id string) (Reservation, error) {
	return b.close(ctx, id, Released)
}

func (b *Batcher) close(ctx context.Context, id string, to Status) (Reservation, error) {
	r, err := b.store.GetReservation(ctx, id) // to learn its SKU, which never changes
	if err != nil {
		return r, err
	}
	return b.do(job{ctx: ctx, sku: r.SKU, to: to, id: id})
}

// do waits for the batch of j and returns its result. It returns ErrBusy at once
// when the queue is full, because a quick "try again" beats a slow timeout.
func (b *Batcher) do(j job) (Reservation, error) {
	// The buffer lets a worker answer even if the caller has already gone.
	j.reply = make(chan Result, 1)
	select {
	case b.queues[queueFor(j.sku)] <- j:
	default:
		return Reservation{}, ErrBusy
	}
	select {
	case res := <-j.reply:
		return res.Reservation, res.Err
	case <-j.ctx.Done():
		// The work may still be done. A hold expires by itself, and closing a
		// reservation can be repeated.
		return Reservation{}, j.ctx.Err()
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
	type kind struct {
		sku SKU
		to  Status
	}
	groups := make(map[kind][]job)
	for _, j := range jobs {
		if j.ctx.Err() == nil { // skip callers who gave up while waiting
			k := kind{j.sku, j.to}
			groups[k] = append(groups[k], j)
		}
	}
	for k, group := range groups {
		batchSize.Observe(float64(len(group)))
		results, err := b.save(ctx, k.sku, k.to, group)
		for i, j := range group {
			if err != nil {
				j.reply <- Result{Err: err}
			} else {
				j.reply <- results[i]
			}
		}
	}
}

func (b *Batcher) save(ctx context.Context, sku SKU, to Status, group []job) ([]Result, error) {
	ctx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()
	if to == Held {
		reqs := make([]ReserveRequest, len(group))
		for i, j := range group {
			reqs[i] = j.req
		}
		return b.store.ReserveBatch(ctx, sku, reqs)
	}
	ids := make([]string, len(group))
	for i, j := range group {
		ids[i] = j.id
	}
	return b.store.CloseBatch(ctx, sku, to, ids)
}
