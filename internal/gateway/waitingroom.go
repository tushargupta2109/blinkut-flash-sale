package gateway

import (
	"strconv"
	"strings"
	"sync"
	"time"
)

// waitingRoom keeps one queue per product. A queue exists only while more people
// want a product than we let in per second. Until then everyone walks straight in.
//
// It lives in memory, like the rate limiter. After a restart people get a new place.
type waitingRoom struct {
	rate  float64 // how many people per second may enter, per product
	burst float64 // how many may enter at once after a quiet moment

	mu     sync.Mutex
	queues map[string]*queue
}

type queue struct {
	// Everyone who arrives takes the next number. Numbers up to admitted may enter.
	last, admitted int64
	slots          float64 // unused entries, from 0 to burst
	updated        time.Time
	waiting        map[int64]string // number -> user
}

const (
	maxQueues = 10_000
	// A ticket whose turn came this many places ago is dropped.
	keepAfterTurn = 20_000
	maxRetryAfter = 30 * time.Second
)

type place struct {
	Ticket     string `json:"ticket"`
	Position   int64  `json:"position"` // 0 means that it is your turn
	RetryAfter int    `json:"retry_after"`
}

func newWaitingRoom(rate, burst float64) *waitingRoom {
	return &waitingRoom{rate: rate, burst: burst, queues: make(map[string]*queue)}
}

// enter decides whether a user may try to buy a product now. If not, it returns
// their place in the queue. A ticket works once, and only for the user it was given to.
func (w *waitingRoom) enter(product, ticket, user string, now time.Time) (place, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	q := w.queue(product, now)

	if number, ok := ticketNumber(product, ticket); ok && q.waiting[number] == user {
		if number <= q.admitted {
			delete(q.waiting, number)
			return place{}, true
		}
		return w.place(product, q, number), false
	}

	// Without a ticket you may enter only if nobody is waiting, or you would jump ahead.
	q.last++
	if q.admitted == q.last-1 && q.slots >= 1 {
		q.admitted++
		q.slots--
		return place{}, true
	}
	q.waiting[q.last] = user
	return w.place(product, q, q.last), false
}

// look returns a user's place without using the ticket.
func (w *waitingRoom) look(ticket, user string, now time.Time) (place, bool) {
	i := strings.LastIndexByte(ticket, '~')
	if i < 0 {
		return place{}, false
	}
	product := ticket[:i]
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.queues[product] == nil {
		return place{}, false
	}
	q := w.queue(product, now)
	number, ok := ticketNumber(product, ticket)
	if !ok || q.waiting[number] != user {
		return place{}, false
	}
	return w.place(product, q, number), true
}

func (w *waitingRoom) place(product string, q *queue, number int64) place {
	p := place{Ticket: product + "~" + strconv.FormatInt(number, 10), Position: max(number-q.admitted, 0)}
	if p.Position > 0 {
		wait := time.Duration(float64(p.Position) / w.rate * float64(time.Second))
		p.RetryAfter = int(min(wait, maxRetryAfter)/time.Second) + 1
	}
	return p
}

// queue finds a product's queue and lets in those whose turn has come.
func (w *waitingRoom) queue(product string, now time.Time) *queue {
	q := w.queues[product]
	if q == nil {
		if len(w.queues) >= maxQueues {
			for k, old := range w.queues {
				if now.Sub(old.updated) > time.Minute {
					delete(w.queues, k)
				}
			}
		}
		q = &queue{slots: w.burst, updated: now, waiting: make(map[int64]string)}
		w.queues[product] = q
	}
	q.slots = min(w.burst, q.slots+now.Sub(q.updated).Seconds()*w.rate)
	q.updated = now
	for q.admitted < q.last && q.slots >= 1 {
		q.admitted++
		q.slots--
		delete(q.waiting, q.admitted-keepAfterTurn) // they never came back
	}
	return q
}

func ticketNumber(product, ticket string) (int64, bool) {
	number, ok := strings.CutPrefix(ticket, product+"~")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(number, 10, 64)
	return n, err == nil
}

// soldOut remembers for a moment which products are gone, so that a crowd that is
// too late does not reach the database. It is short, because a hold that runs out
// puts units back on sale.
type soldOut struct {
	mu    sync.Mutex
	until map[string]time.Time
}

const soldOutFor = 300 * time.Millisecond

func (s *soldOut) is(product string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return now.Before(s.until[product])
}

func (s *soldOut) mark(product string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.until == nil || len(s.until) >= maxQueues {
		s.until = make(map[string]time.Time)
	}
	s.until[product] = now.Add(soldOutFor)
}

func (s *soldOut) forget(product string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.until, product)
}
