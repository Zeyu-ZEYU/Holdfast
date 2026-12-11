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
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeCounters stands in for the gateway's counters. It allows everything
// unless a test asks it to deny the next rate or slot requests.
type fakeCounters struct {
	mu         sync.Mutex
	beforeSlot func() // runs before each slot is taken, to act between two steps
	denyRate   int
	denySlot   int
	rate       int
	refunds    int
	slots      map[string]int
	slotLimit  int
	exceeded   bool
}

func newFakeCounters(slotLimit int) *fakeCounters {
	return &fakeCounters{slots: map[string]int{}, slotLimit: slotLimit}
}

func (c *fakeCounters) TakeRate(context.Context) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.denyRate > 0 {
		c.denyRate--
		return false
	}
	c.rate++
	return true
}

func (c *fakeCounters) RefundRate(context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refunds++
}

func (c *fakeCounters) TakeSlot(replica string) bool {
	if c.beforeSlot != nil {
		c.beforeSlot()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.denySlot > 0 {
		c.denySlot--
		return false
	}
	c.slots[replica]++
	if c.slots[replica] > c.slotLimit {
		c.exceeded = true
	}
	return true
}

func (c *fakeCounters) free(replica string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.slots[replica]--
}

func testPool(t *testing.T, settings string) *Pool {
	t.Helper()
	s, err := ParseSettings(json.RawMessage(settings))
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewPool(s)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

type admitResult struct {
	ticket    *Ticket
	rejection *Rejection
	err       error
	after     time.Duration
}

// admit calls Admit in a goroutine and delivers its result on a channel.
func admit(p *Pool, ctx context.Context, a Arrival, l Limits, c Counters) chan admitResult {
	ch := make(chan admitResult, 1)
	start := time.Now()
	go func() {
		t, r, err := p.Admit(ctx, a, l, c)
		ch <- admitResult{t, r, err, time.Since(start)}
	}()
	return ch
}

func wait(t *testing.T, ch chan admitResult, within time.Duration) admitResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(within):
		t.Fatalf("no result within %v", within)
		return admitResult{}
	}
}

func stillHeld(t *testing.T, ch chan admitResult, d time.Duration) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("expected the request to be held, got ticket %v rejection %v err %v", r.ticket, r.rejection, r.err)
	case <-time.After(d):
	}
}

func TestPoolDispatchesHoldsAndFrees(t *testing.T) {
	p := testPool(t, `{"policy": "hold-all", "capacity": 10}`)
	c := newFakeCounters(2)
	l := Limits{Replicas: []string{"a"}, Slots: 2}
	ctx := context.Background()

	first := wait(t, admit(p, ctx, Arrival{Stream: true}, l, c), time.Second)
	second := wait(t, admit(p, ctx, Arrival{Stream: true}, l, c), time.Second)
	if first.ticket == nil || second.ticket == nil || first.ticket.Replica != "a" {
		t.Fatalf("the first two requests should be dispatched at once: %+v %+v", first, second)
	}
	third := admit(p, ctx, Arrival{Stream: true}, l, c)
	stillHeld(t, third, 150*time.Millisecond)

	first.ticket.FirstToken()
	c.free("a")
	first.ticket.Done(OutcomeOK)
	got := wait(t, third, time.Second)
	if got.ticket == nil {
		t.Fatalf("the held request should be dispatched when a slot is freed: %+v", got)
	}
	if c.exceeded {
		t.Errorf("more requests ran on the replica than its concurrency limit allows")
	}
}

func TestPoolRejectsAHeldRequestAfterItsWaitBound(t *testing.T) {
	p := testPool(t, `{"policy": "hold-all", "capacity": 10, "waitBoundSeconds": 0.3}`)
	c := newFakeCounters(1)
	l := Limits{Replicas: []string{"a"}, Slots: 1}
	ctx := context.Background()

	if r := wait(t, admit(p, ctx, Arrival{}, l, c), time.Second); r.ticket == nil {
		t.Fatalf("the first request should be dispatched: %+v", r)
	}
	r := wait(t, admit(p, ctx, Arrival{}, l, c), 2*time.Second)
	if r.rejection == nil || r.rejection.Reason != ReasonWaitBound {
		t.Fatalf("the held request should be rejected at its wait bound: %+v", r)
	}
	if r.after < 300*time.Millisecond || r.after > 600*time.Millisecond {
		t.Errorf("rejected after %v, want about 0.3 s", r.after)
	}
}

func TestPoolRemovesARequestWhoseClientGivesUp(t *testing.T) {
	p := testPool(t, `{"policy": "hold-all", "capacity": 10}`)
	c := newFakeCounters(1)
	l := Limits{Replicas: []string{"a"}, Slots: 1}

	first := wait(t, admit(p, context.Background(), Arrival{}, l, c), time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	held := admit(p, ctx, Arrival{}, l, c)
	stillHeld(t, held, 100*time.Millisecond)
	cancel()
	r := wait(t, held, time.Second)
	if !errors.Is(r.err, context.Canceled) || r.ticket != nil || r.rejection != nil {
		t.Fatalf("Admit should return the context's error: %+v", r)
	}
	p.mu.Lock()
	heldNow := p.e.queue.len()
	p.mu.Unlock()
	if heldNow != 0 {
		t.Fatalf("%d requests are still held", heldNow)
	}
	c.free("a")
	first.ticket.Done(OutcomeOK)
	if r := wait(t, admit(p, context.Background(), Arrival{}, l, c), time.Second); r.ticket == nil {
		t.Fatalf("the next request should get the freed slot: %+v", r)
	}
}

func TestPoolEnforcesTheRateLimitOnDispatch(t *testing.T) {
	p := testPool(t, `{"policy": "hold-all"}`)
	c := newFakeCounters(100)
	l := Limits{Replicas: []string{"a"}, Slots: 100, RateLimit: 2, RateWindowSeconds: 1, Rate: 2}
	var done [5]chan admitResult
	for i := range done {
		done[i] = admit(p, context.Background(), Arrival{}, l, c)
		time.Sleep(5 * time.Millisecond)
	}
	var after [5]time.Duration
	for i := range done {
		r := wait(t, done[i], 4*time.Second)
		if r.ticket == nil {
			t.Fatalf("request %d: %+v", i, r)
		}
		after[i] = r.after
	}
	if after[1] > 300*time.Millisecond {
		t.Errorf("the first two requests should be dispatched at once: %v", after)
	}
	if after[2] < 900*time.Millisecond || after[3] > 1500*time.Millisecond {
		t.Errorf("the next two requests should be dispatched one window later: %v", after)
	}
	if after[4] < 1900*time.Millisecond {
		t.Errorf("the fifth request should be dispatched two windows later: %v", after)
	}
	if c.rate != 5 {
		t.Errorf("%d dispatches were counted against the rate limit, want 5", c.rate)
	}
}

func TestPoolTriesAgainWhenACounterDeniesADispatch(t *testing.T) {
	for _, kind := range []string{"rate", "slot"} {
		t.Run(kind, func(t *testing.T) {
			p := testPool(t, `{"policy": "hold-all"}`)
			c := newFakeCounters(4)
			if kind == "rate" {
				c.denyRate = 2
			} else {
				c.denySlot = 2
			}
			l := Limits{Replicas: []string{"a", "b"}, Slots: 2, RateLimit: 50, RateWindowSeconds: 1, Rate: 50}
			r := wait(t, admit(p, context.Background(), Arrival{}, l, c), 2*time.Second)
			if r.ticket == nil {
				t.Fatalf("the request should be dispatched after the denials: %+v", r)
			}
			if kind == "slot" && c.refunds != 2 {
				t.Errorf("%d refunds of the rate limit, want 2", c.refunds)
			}
			p.mu.Lock()
			running := 0
			for _, rep := range p.e.replicas {
				running += rep.running
			}
			p.mu.Unlock()
			if running != 1 {
				t.Errorf("the pool counts %d running requests, want 1", running)
			}
		})
	}
}

func TestPoolIsSafeUnderConcurrentUse(t *testing.T) {
	p := testPool(t, `{"policy": "holdfast", "capacity": 400, "timeoutHeader": "x-timeout-ms"}`)
	c := newFakeCounters(8)
	l := Limits{Replicas: []string{"a", "b", "c", "d"}, Slots: 8}
	var served, rejected, gaveUp atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 600; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			time.Sleep(time.Duration(i) * time.Millisecond)
			ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
			defer cancel()
			a := Arrival{Stream: i%3 != 0, PromptTokens: 100 * (i % 9), Attempt: i % 2}
			if i%5 == 0 {
				a.TimeoutSeconds = 0.3
			}
			ticket, rejection, err := p.Admit(ctx, a, l, c)
			switch {
			case err != nil:
				gaveUp.Add(1)
			case rejection != nil:
				rejected.Add(1)
			default:
				time.Sleep(10 * time.Millisecond)
				ticket.FirstToken()
				time.Sleep(60 * time.Millisecond)
				c.free(ticket.Replica)
				ticket.Done(OutcomeOK)
				served.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if c.exceeded {
		t.Errorf("more requests ran on a replica than its concurrency limit allows")
	}
	if served.Load() == 0 || served.Load()+rejected.Load()+gaveUp.Load() != 600 {
		t.Errorf("served %d, rejected %d, gave up %d", served.Load(), rejected.Load(), gaveUp.Load())
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, rep := range p.e.replicas {
		if rep.running != 0 {
			t.Errorf("replica %s still counts %d running requests", rep.key, rep.running)
		}
	}
	if p.e.queue.len() != 0 || len(p.e.fc.running) != 0 {
		t.Errorf("%d requests held and %d running after all have ended", p.e.queue.len(), len(p.e.fc.running))
	}
}

func TestPoolNeedsLimitsAndACapacity(t *testing.T) {
	p := testPool(t, `{"policy": "holdfast"}`)
	c := newFakeCounters(1)
	for name, l := range map[string]Limits{
		"no concurrency limit": {Replicas: []string{"a"}, RateLimit: 5, RateWindowSeconds: 1, Rate: 5},
		"no replica":           {Slots: 4, RateLimit: 5, RateWindowSeconds: 1, Rate: 5},
		"no capacity":          {Replicas: []string{"a"}, Slots: 4},
	} {
		if _, _, err := p.Admit(context.Background(), Arrival{}, l, c); !errors.Is(err, ErrNotReady) {
			t.Errorf("%s: err %v, want ErrNotReady", name, err)
		}
	}
}

func TestRetryHint(t *testing.T) {
	p := testPool(t, `{"policy": "reject-with-hint", "requestIDHeader": "x-request-id"}`)
	l := Limits{Replicas: []string{"a"}, Slots: 4, RateLimit: 2, RateWindowSeconds: 1, Rate: 2}
	if h := p.RetryHint("r1", l); h < 800*time.Millisecond || h > 1200*time.Millisecond {
		t.Errorf("hint for one waiting request = %v, want 1 s give or take a fifth", h)
	}
	for i := 0; i < 9; i++ {
		p.RetryHint("other-"+strconv.Itoa(i), l)
	}
	// Ten requests wait and the pool serves two per second.
	if h := p.RetryHint("r1", l); h < 4*time.Second || h > 6*time.Second {
		t.Errorf("hint with ten waiting requests = %v, want 5 s give or take a fifth", h)
	}
	for i := 0; i < 9; i++ {
		p.Dispatched("other-" + strconv.Itoa(i))
	}
	if h := p.RetryHint("r1", l); h > 1200*time.Millisecond {
		t.Errorf("hint after the others were dispatched = %v, want about 1 s", h)
	}
}

func TestManagerKeepsOnePoolPerModelAndSetting(t *testing.T) {
	m := NewManager()
	defer m.Close()
	a, err := m.Pool("model", json.RawMessage(`{"policy": "hold-all"}`))
	if err != nil || a == nil {
		t.Fatalf("pool: %v %v", a, err)
	}
	if b, _ := m.Pool("model", json.RawMessage(`{"policy": "hold-all"}`)); b != a {
		t.Errorf("the same setting should give the same pool")
	}
	if b, _ := m.Pool("model", json.RawMessage(`{"policy": "holdfast"}`)); b == a || b == nil {
		t.Errorf("a changed setting should give a new pool")
	}
	if p, err := m.Pool("other", nil); p != nil || err != nil {
		t.Errorf("no setting should give no pool: %v %v", p, err)
	}
	if p, err := m.Pool("bad", json.RawMessage(`{"policy": "unknown"}`)); p != nil || err == nil {
		t.Errorf("a setting that is not valid should give an error the first time: %v %v", p, err)
	}
	if p, err := m.Pool("bad", json.RawMessage(`{"policy": "unknown"}`)); p != nil || err != nil {
		t.Errorf("and no pool and no error afterwards: %v %v", p, err)
	}
}

// A pool that has closed must not be sent a record on a channel that is no
// longer read, and a request that it has dispatched ends as usual.
func TestPoolAcceptsTheEndOfARequestAfterItClosed(t *testing.T) {
	dir := t.TempDir()
	p := testPool(t, `{"policy": "hold-all", "requestLog": "`+dir+`/requests.jsonl", "stateLog": "`+dir+`/state.jsonl"}`)
	l := Limits{Replicas: []string{"a"}, Slots: 1, RateLimit: 50, RateWindowSeconds: 1, Rate: 50}
	r := wait(t, admit(p, context.Background(), Arrival{}, l, newFakeCounters(4)), 2*time.Second)
	if r.ticket == nil {
		t.Fatalf("the request should be dispatched: %+v", r)
	}
	p.Close()
	r.ticket.FirstToken()
	r.ticket.Done(OutcomeOK) // the record of this end has nowhere to go, and must not panic
	time.Sleep(50 * time.Millisecond)
}

// A replica that leaves the routable set and comes back keeps the requests that
// the pool dispatched to it, so that the pool does not count its slots twice.
func TestPoolKeepsTheCountOfAReplicaThatLeavesAndReturns(t *testing.T) {
	p := testPool(t, `{"policy": "hold-all"}`)
	c := newFakeCounters(4)
	both := Limits{Replicas: []string{"a", "b"}, Slots: 1, RateLimit: 50, RateWindowSeconds: 1, Rate: 50}
	onlyA := Limits{Replicas: []string{"a"}, Slots: 1, RateLimit: 50, RateWindowSeconds: 1, Rate: 50}
	onlyB := Limits{Replicas: []string{"b"}, Slots: 1, RateLimit: 50, RateWindowSeconds: 1, Rate: 50}
	first := wait(t, admit(p, context.Background(), Arrival{}, onlyA, c), 2*time.Second)
	if first.ticket == nil || first.ticket.Replica != "a" {
		t.Fatalf("the first request should be dispatched to a: %+v", first)
	}
	// An arrival that does not see the replica of the running request, and then
	// one that sees it again.
	wait(t, admit(p, context.Background(), Arrival{}, onlyB, c), 2*time.Second)
	p.mu.Lock()
	p.e.configure(both)
	running := 0
	for _, rep := range p.e.replicas {
		running += rep.running
	}
	free := p.e.freeSlots()
	p.mu.Unlock()
	if running != 2 || free != 0 {
		t.Errorf("the pool counts %d running requests and %d free slots, want 2 and 0", running, free)
	}
}

// A request whose dispatch a counter refuses while the pool is closing is
// rejected, not put back into a queue that nothing will look at again.
func TestPoolRejectsADeniedDispatchWhileItCloses(t *testing.T) {
	p := testPool(t, `{"policy": "hold-all"}`)
	c := newFakeCounters(4)
	c.denySlot = 1
	c.beforeSlot = func() { p.Close() }
	l := Limits{Replicas: []string{"a"}, Slots: 1, RateLimit: 50, RateWindowSeconds: 1, Rate: 50}
	r := wait(t, admit(p, context.Background(), Arrival{}, l, c), 3*time.Second)
	if r.ticket != nil || r.rejection == nil {
		t.Fatalf("the request should be rejected, got ticket %v rejection %v err %v", r.ticket, r.rejection, r.err)
	}
}

func TestPoolTreatsStatedZeroTimeoutAsExpired(t *testing.T) {
	p := testPool(t, `{"policy": "deadline-order", "timeoutHeader": "x-timeout-ms"}`)
	c := newFakeCounters(4)
	l := Limits{Replicas: []string{"a"}, Slots: 1, RateLimit: 50, RateWindowSeconds: 1, Rate: 50}
	r := wait(t, admit(p, context.Background(), Arrival{StatedTimeout: true, TimeoutSeconds: 0}, l, c), time.Second)
	if r.ticket != nil || r.rejection == nil || r.rejection.Reason != ReasonTimeout {
		t.Fatalf("a stated zero timeout should be rejected at once: %+v", r)
	}
}
