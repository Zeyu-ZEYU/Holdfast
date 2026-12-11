/*
Copyright 2026 The Holdfast Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package overload

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

const (
	// sweepInterval is how often a pool looks for overdue requests and advances
	// its controller.
	sweepInterval = 50 * time.Millisecond
	// rateWakeMargin is added to the end of a rate window before the pool looks
	// at its queue again.
	rateWakeMargin = 0.0005
	// A dispatch that one of the gateway's counters does not allow is tried again
	// after retryBase, doubled for every further denial up to retryMax.
	retryBase = 0.002
	retryMax  = 0.1
)

// ErrNotReady is returned for a pool that cannot hold requests: its model has
// no concurrency limit, no replica that can take requests, or neither a rate
// limit nor a configured capacity.
var ErrNotReady = errors.New("overload: the pool needs requestsInflight and a rate limit or a capacity")

// Arrival describes an attempt when it arrives at the gateway.
type Arrival struct {
	// RequestID identifies the request across its attempts. It may be empty.
	RequestID string
	// Attempt is the retry counter of the attempt: zero for a first attempt.
	Attempt int
	// Stream tells whether the client asked for a streaming response.
	Stream bool
	// PromptTokens is the prompt length in tokens.
	PromptTokens int
	// TimeoutSeconds is the time left before the client's timeout, if the client
	// stated it, and zero otherwise. StatedTimeout tells whether the client
	// stated a timeout, including zero when the timeout has already expired.
	TimeoutSeconds float64
	StatedTimeout  bool
}

// Counters are the gateway's own counters for the two limits. The pool decides
// when a held request is dispatched and to which replica. The request then
// takes its dispatch through these counters, so that the limits also hold for
// what other gateway instances dispatch to the same pool.
type Counters interface {
	// TakeRate counts one dispatch against the rate limit of the pool. It
	// returns false, and counts nothing, if the limit is used up.
	TakeRate(ctx context.Context) bool
	// RefundRate gives back a dispatch that TakeRate counted and that did not
	// take place.
	RefundRate(ctx context.Context)
	// TakeSlot reserves one slot of the replica. It returns false if the replica
	// has reached the concurrency limit.
	TakeSlot(replica string) bool
}

// Rejection tells why a request is rejected.
type Rejection struct {
	// Reason is one of the Reason constants.
	Reason string
}

// Ticket stands for a request that the pool has dispatched. The gateway hands
// it back when the first part of the response arrives and when the request ends.
type Ticket struct {
	// Replica is the key of the replica that the request is dispatched to.
	Replica string
	pool    *Pool
	r       *request
}

// Pool is the overload control of one pool. Its methods may be called from any
// goroutine.
type Pool struct {
	settings *Settings
	raw      string // the settings as configured, to notice a change

	mu      sync.Mutex
	e       *engine
	start   time.Time
	timer   *time.Timer
	timerAt float64
	retryAt float64
	closed  bool
	stop    chan struct{}
}

// NewPool starts the overload control of one pool with the given settings.
func NewPool(s *Settings) (*Pool, error) {
	m, err := LoadMeasurement(s.MeasurementFile)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	rec := newRecorder(s, float64(start.UnixNano())/1e9)
	p := &Pool{settings: s, start: start, stop: make(chan struct{})}
	p.e = newEngine(s, m, rec, start.UnixNano())
	p.e.nanotime = func() int64 { return int64(time.Since(start)) }
	if s.Holds() {
		go p.run()
	}
	return p, nil
}

// Settings returns the settings of the pool.
func (p *Pool) Settings() *Settings { return p.settings }

func (p *Pool) now() float64 { return time.Since(p.start).Seconds() }

// run sweeps the pool every sweepInterval until the pool is closed.
func (p *Pool) run() {
	t := time.NewTicker(sweepInterval)
	defer t.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-t.C:
			p.mu.Lock()
			now := p.now()
			p.e.sweep(now)
			p.unlock(now)
		}
	}
}

// Close stops the pool. Requests that it still holds are rejected.
func (p *Pool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.stop)
	now := p.now()
	for p.e.queue.len() > 0 {
		p.e.expire(now, p.e.queue.removeAt(0), ReasonWaitBound)
	}
	rec := p.e.rec
	p.unlock(now)
	rec.stop()
}

// unlock releases the lock and then wakes the requests that were granted a
// slot or rejected while it was held. It also arms the timer that looks at the
// queue again when the rate window ends or a denied dispatch may be retried.
func (p *Pool) unlock(now float64) {
	granted, rejected := p.e.drain()
	wake := p.e.rateWake
	if wake > 0 {
		wake += rateWakeMargin
	}
	if p.retryAt > now && (wake == 0 || p.retryAt < wake) {
		wake = p.retryAt
	}
	if wake > 0 && !p.closed && (p.timer == nil || p.timerAt <= now || wake < p.timerAt-1e-4) {
		if p.timer != nil {
			p.timer.Stop()
		}
		p.timerAt = wake
		p.timer = time.AfterFunc(time.Duration((wake-now)*float64(time.Second)), p.kick)
	}
	p.mu.Unlock()
	for _, r := range granted {
		signal(r)
	}
	for _, r := range rejected {
		signal(r)
	}
}

func signal(r *request) {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// kick dispatches what can be dispatched now.
func (p *Pool) kick() {
	p.mu.Lock()
	now := p.now()
	p.timerAt = 0
	p.e.pump(now)
	p.unlock(now)
}

// Admit handles an attempt that has just arrived. It returns a ticket once the
// request is dispatched, which can be at once or after the request was held, or
// a rejection. If the context ends while the request is held, because its client
// gave up, Admit removes the request from the gateway queue and returns the
// context's error.
//
// l are the limits of the pool as resolved for this request, and c the
// gateway's counters for them.
func (p *Pool) Admit(ctx context.Context, a Arrival, l Limits, c Counters) (*Ticket, *Rejection, error) {
	s := p.settings
	r := &request{id: a.RequestID, attempt: a.Attempt, first: a.Attempt == 0, stream: a.Stream,
		promptTokens: a.PromptTokens, wake: make(chan struct{}, 1)}
	switch {
	case a.StatedTimeout || a.TimeoutSeconds > 0:
		r.timeout, r.stated = math.Max(0, a.TimeoutSeconds), true
	case a.Stream:
		r.timeout = s.StreamTimeoutSeconds
	default:
		r.timeout = s.NonStreamTimeoutSeconds
	}

	// With the rate limit enforced on arrival, the attempt is counted against
	// it before anything else, as for a request that is not held.
	onArrival := s.RateLimitOn == RateLimitOnArrival && l.RateLimit > 0
	if onArrival {
		r.rateDenied = !c.TakeRate(ctx)
	}

	p.mu.Lock()
	now := p.now()
	p.e.configure(l)
	if p.closed || !p.e.ready() {
		p.mu.Unlock()
		if onArrival && !r.rateDenied {
			c.RefundRate(ctx)
		}
		return nil, nil, ErrNotReady
	}
	held := p.e.arrive(now, r)
	if held {
		p.e.pump(now)
	}
	p.unlock(now)
	if !held {
		if onArrival && !r.rateDenied {
			c.RefundRate(ctx)
		}
		return nil, &Rejection{Reason: r.reason}, nil
	}

	denials := 0
	for {
		select {
		case <-r.wake:
		case <-ctx.Done():
			p.mu.Lock()
			now := p.now()
			rejected := r.rejected
			p.e.cancel(now, r)
			p.e.pump(now)
			p.unlock(now)
			if rejected {
				// The pool rejected the request just before its client gave up,
				// and the answer it recorded is the one the client is told.
				return nil, &Rejection{Reason: r.reason}, nil
			}
			return nil, nil, ctx.Err()
		}
		p.mu.Lock()
		rejected, state, rep, counted := r.rejected, r.state, r.replica, r.rateCounted
		p.mu.Unlock()
		if rejected {
			return nil, &Rejection{Reason: r.reason}, nil
		}
		if state != stateGranted {
			continue
		}
		if counted && !c.TakeRate(ctx) {
			denials++
			p.deny(r, true, denials)
			continue
		}
		if !c.TakeSlot(rep.key) {
			if counted {
				c.RefundRate(ctx)
			}
			denials++
			p.deny(r, false, denials)
			continue
		}
		p.mu.Lock()
		p.e.sent(p.now(), r)
		p.mu.Unlock()
		return &Ticket{Replica: rep.key, pool: p, r: r}, nil, nil
	}
}

// deny returns a granted request to the head of the gateway queue after one of
// the gateway's counters did not allow its dispatch.
func (p *Pool) deny(r *request, rateUsedUp bool, denials int) {
	delay := retryBase
	for i := 1; i < denials && delay < retryMax; i++ {
		delay *= 2
	}
	if delay > retryMax {
		delay = retryMax
	}
	p.mu.Lock()
	now := p.now()
	if p.closed {
		// Nothing will look at the queue of a closed pool again, so the request
		// is rejected here rather than put back into it.
		p.e.abandon(now, r, rateUsedUp)
		p.unlock(now)
		return
	}
	p.retryAt = now + delay
	p.e.requeue(now, r, rateUsedUp, p.retryAt)
	p.e.pump(now)
	p.unlock(now)
}

// FirstToken records that the first part of the response has arrived.
func (t *Ticket) FirstToken() {
	if t == nil {
		return
	}
	p := t.pool
	p.mu.Lock()
	p.e.firstTokenAt(p.now(), t.r)
	p.mu.Unlock()
}

// Done records the end of the request and frees its slot. outcome is OutcomeOK
// for a response that ended normally, OutcomeGaveUpRunning if the client gave
// up, and OutcomeError if the replica answered with an error.
func (t *Ticket) Done(outcome string) {
	if t == nil {
		return
	}
	p := t.pool
	p.mu.Lock()
	now := p.now()
	p.e.finish(now, t.r, outcome)
	p.e.pump(now)
	p.unlock(now)
}

// RetryHint returns the retry hint for a request that the gateway has just
// rejected at one of the two limits, under the policy reject-with-hint.
func (p *Pool) RetryHint(requestID string, l Limits) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.e.configure(l)
	if p.e.hints == nil || p.e.capacity <= 0 {
		return 0
	}
	ms := p.e.hints.rejected(requestID, p.now(), p.e.capacity, p.settings.HintFactor, p.e.rng.Float64())
	return time.Duration(ms) * time.Millisecond
}

// Dispatched records, under the policy reject-with-hint, that the gateway has
// dispatched a request: it no longer waits to retry.
func (p *Pool) Dispatched(requestID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.e.hints != nil {
		p.e.hints.dispatched(requestID)
	}
}
