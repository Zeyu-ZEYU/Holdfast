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
	"math"
	"math/rand"
)

// Reasons for which a request is rejected. The first group applies as soon as
// the request arrives, the second after it has been held.
const (
	// ReasonLate: the predicted replica response time alone leaves too little
	// time before the client's timeout.
	ReasonLate = "late"
	// ReasonWait: the predicted wait does not fit the wait bound, or leaves too
	// little time to serve the request before the client's timeout.
	ReasonWait = "wait"
	// ReasonFull: the gateway queue has reached its length cap.
	ReasonFull = "full"
	// ReasonRate: the rate limit is used up (when it is enforced on arrival).
	ReasonRate = "rate"
	// ReasonSlots: every replica has reached the concurrency limit.
	ReasonSlots = "slots"

	// ReasonWaitBound: the request has waited as long as its wait bound.
	ReasonWaitBound = "wait_bound"
	// ReasonTimeout: the client's timeout expired while the request was held.
	ReasonTimeout = "timeout"
)

// Outcomes of an attempt in the request log.
const (
	OutcomeOK            = "ok"              // the replica's response ended normally
	OutcomeRejected      = "rejected"        // rejected as soon as it arrived
	OutcomeExpired       = "expired"         // rejected after it was held
	OutcomeGaveUpHeld    = "gave_up_held"    // its client gave up while it was held
	OutcomeGaveUpRunning = "gave_up_running" // its client gave up after its dispatch
	OutcomeError         = "error"           // the replica answered with an error
)

type requestState int

const (
	stateNew requestState = iota
	stateHeld
	stateGranted // has a slot, and its goroutine has not yet taken the gateway's counters
	stateRunning
	stateEnded
)

// replica is one replica of the pool as this pool counts it.
type replica struct {
	key     string
	running int // requests that this pool dispatched to it and that have not ended
	blocked float64
}

// request is one attempt, from its arrival to its end.
type request struct {
	// What the gateway knows when the attempt arrives.
	id           string
	attempt      int
	first        bool // the first attempt of its request: it counts for the controller
	stream       bool
	promptTokens int
	g            group
	timeout      float64 // seconds left before the client's timeout at arrival
	stated       bool    // the client stated the timeout
	arrived      float64
	work         float64

	// What the arrival check decided.
	bound     float64 // the wait bound that applied to it
	latest    float64 // its latest dispatch time
	urgency   float64 // when it must be dispatched to be served before a stated timeout; +Inf without one
	slack     float64 // time left before the timeout, less the predicted replica response time and the margin
	response  float64 // predicted replica response time
	known     bool    // whether there was such a prediction
	predicted float64 // predicted wait at the position it took
	steps     int     // steps back from the position that its urgency gave it
	expiry    float64 // the wait after which it is rejected
	checkNs   int64   // how long the arrival check took
	checked   bool    // whether an arrival check ran on this attempt

	state       requestState
	replica     *replica
	granted     float64
	sent        float64
	firstToken  float64
	hasFirst    bool
	job         *job
	reason      string
	rejected    bool
	windowID    int  // the rate window in which its dispatch was counted
	rateCounted bool // its dispatch was counted against the rate limit
	counted     bool // it was counted against the rate limit on arrival
	rateDenied  bool // the gateway's rate limiter did not allow it on arrival

	wake chan struct{}
}

// engine is one pool as a state machine. It has no goroutines, locks or clocks:
// every method takes the current time in seconds, and the caller serializes the
// calls. Methods that can grant slots or reject held requests append these
// requests to granted and rejected, which the caller drains.
type engine struct {
	s           *Settings
	measurement *Measurement
	capacity    float64 // requests per second, as the estimates and the controller use it
	slots       int     // the concurrency limit per replica
	replicas    []*replica
	byKey       map[string]*replica
	rate        rateWindow
	gate        bool // the rate limit is enforced when a held request is dispatched

	queue     queue
	fc        *forecast
	ctl       *controller
	waitBound float64 // the wait bound of the policy holdfast, as of the last step
	lastEmpty float64 // when the gateway queue was last empty
	freedAt   []float64
	gaveUpAt  []float64
	sentAt    []float64
	hints     *hintTracker

	granted  []*request
	rejected []*request
	rateWake float64 // when to look at the queue again because the rate window ends; 0: no need

	lastRefresh  float64
	sentInterval int
	counts       map[string]int
	rec          *recorder
	rng          *rand.Rand
	nanotime     func() int64
	// firstOfEquals makes freeReplica take the first of the replicas with the
	// fewest running requests instead of a random one, for reproducible runs.
	firstOfEquals bool
	orderBuf      []group
	planOut       []float64
}

func newEngine(s *Settings, m *Measurement, rec *recorder, seed int64) *engine {
	e := &engine{s: s, measurement: m, byKey: map[string]*replica{}, counts: map[string]int{}, rec: rec,
		rng: rand.New(rand.NewSource(seed)), nanotime: func() int64 { return 0 }}
	e.fc = newForecast(s.maxWaitBound(), s.SlotTimeWindowSeconds, m)
	e.waitBound = s.HighWaitBoundSeconds
	if s.Policy == PolicyHoldfast && s.FixedWaitBoundSeconds > 0 {
		e.waitBound = s.FixedWaitBoundSeconds
	}
	if s.Policy == PolicyRejectWithHint {
		e.hints = newHintTracker()
	}
	return e
}

// Limits are the limits of a pool as the gateway resolves them for a request.
type Limits struct {
	// Replicas are the keys of the replicas that can take requests now.
	Replicas []string
	// Slots is the concurrency limit: requests that run on one replica at a time.
	Slots int
	// RateLimit requests may be dispatched per window of RateWindowSeconds;
	// zero means no rate limit.
	RateLimit         int64
	RateWindowSeconds int64
	// Rate is the rate limit in requests per second before it is rounded down.
	Rate float64
}

// configure applies the limits. It is called for every arriving request,
// because the number of replicas, and with it the rate limit, can change.
func (e *engine) configure(l Limits) {
	e.slots = l.Slots
	e.rate.set(l.RateLimit, l.RateWindowSeconds)
	e.gate = e.rate.limited() && e.s.Holds() && e.s.RateLimitOn == RateLimitOnDispatch
	capacity := e.s.Capacity
	if capacity <= 0 {
		capacity = l.Rate
	}
	capacity *= e.s.CapacityFactor
	if capacity != e.capacity {
		e.capacity = capacity
		if capacity > 0 && e.s.Policy == PolicyHoldfast && e.s.FixedWaitBoundSeconds == 0 {
			if e.ctl == nil {
				e.ctl = newController(e.s, capacity)
			} else {
				e.ctl.capacity = capacity
				e.ctl.threshold = math.Max(e.s.LowWaitBoundSeconds, e.s.RaiseRequests/capacity)
			}
		}
	}
	if len(l.Replicas) == len(e.replicas) {
		same := true
		for i, k := range l.Replicas {
			if e.replicas[i].key != k {
				same = false
				break
			}
		}
		if same {
			return
		}
	}
	next := make([]*replica, 0, len(l.Replicas))
	for _, k := range l.Replicas {
		r := e.byKey[k]
		if r == nil {
			r = &replica{key: k}
		}
		next = append(next, r)
	}
	byKey := make(map[string]*replica, len(next))
	for _, r := range next {
		byKey[r.key] = r
	}
	// A replica that is no longer routable keeps its entry while requests that
	// this pool dispatched still run on it. Their ends decrement that entry, and
	// a replica that comes back under the same key finds the count it left with
	// rather than a count of zero.
	for k, r := range e.byKey {
		if _, ok := byKey[k]; !ok && r.running > 0 {
			byKey[k] = r
		}
	}
	e.replicas, e.byKey = next, byKey
}

// ready reports whether the pool can hold requests: it needs a concurrency
// limit, at least one replica, and a capacity.
func (e *engine) ready() bool {
	return e.slots > 0 && len(e.replicas) > 0 && e.capacity > 0
}

// freeSlots returns the number of free slots of the pool.
func (e *engine) freeSlots() int {
	n := 0
	for _, r := range e.replicas {
		if r.running < e.slots {
			n += e.slots - r.running
		}
	}
	return n
}

// freeReplica returns a replica with the fewest running requests, chosen at
// random among equals, or nil if that replica has no free slot. A replica whose
// last dispatch a counter of the gateway refused is left out until its backoff
// has passed, so the one returned has the fewest of those that can be tried.
func (e *engine) freeReplica(now float64) *replica {
	var best *replica
	ties := 0
	for _, r := range e.replicas {
		if r.blocked > now {
			continue
		}
		switch {
		case best == nil || r.running < best.running:
			best, ties = r, 1
		case r.running == best.running && !e.firstOfEquals:
			ties++
			if e.rng.Intn(ties) == 0 {
				best = r
			}
		}
	}
	if best == nil || best.running >= e.slots {
		return nil
	}
	return best
}

// arrive handles an attempt that has just arrived. It returns true if the
// attempt is now held, and false, with r.reason set, if it is rejected at once.
func (e *engine) arrive(now float64, r *request) bool {
	s := e.s
	r.arrived, r.g = now, groupOf(r.stream, r.promptTokens)
	r.work = e.measurement.work(r.g)
	if e.queue.len() == 0 {
		e.lastEmpty = now
	}
	if r.first && e.ctl != nil {
		e.ctl.arrive(now, r.work)
	}
	r.expiry = s.expirySeconds()
	if s.Policy == PolicyControlledDelay && now-e.lastEmpty > s.HighWaitBoundSeconds {
		r.expiry = s.LowWaitBoundSeconds
	}
	if e.rate.limited() && s.RateLimitOn == RateLimitOnArrival {
		if r.rateDenied {
			return e.rejectOnArrival(now, r, ReasonRate)
		}
		if ok, _ := e.rate.take(now); !ok {
			return e.rejectOnArrival(now, r, ReasonRate)
		}
		r.counted = true
	}
	if s.MaxHeldRequests > 0 && e.queue.len() >= s.MaxHeldRequests {
		return e.rejectOnArrival(now, r, ReasonFull)
	}
	pos := e.queue.len()
	switch s.Policy {
	case PolicyHoldfast, PolicyArrivalCheck:
		start := e.nanotime()
		var why string
		if s.Estimate == EstimateSimple {
			pos, why = e.checkSimple(now, r)
		} else {
			pos, why = e.checkForecast(now, r)
		}
		r.checkNs = e.nanotime() - start
		r.checked = true
		if why != "" {
			return e.rejectOnArrival(now, r, why)
		}
	case PolicyDeadlineOrder:
		e.predictResponse(r)
		if r.timeout <= 0 {
			return e.rejectOnArrival(now, r, ReasonTimeout)
		}
		if s.RejectLate && r.known && r.response > r.timeout-DefaultMarginSeconds {
			return e.rejectOnArrival(now, r, ReasonLate)
		}
	}
	r.state = stateHeld
	e.queue.insert(pos, r)
	return true
}

func (e *engine) rejectOnArrival(now float64, r *request, why string) bool {
	if r.counted {
		e.rate.refund(now)
		r.counted = false
	}
	r.reason, r.rejected, r.state = why, true, stateEnded
	e.record(now, r, OutcomeRejected)
	return false
}

// next returns the position of the held request that gets the next free slot.
func (e *engine) next(now float64) int {
	q := &e.queue
	switch e.s.Policy {
	case PolicyControlledDelay:
		if now-q.reqs[0].arrived > e.s.NewestFirstAfterSeconds {
			return q.len() - 1
		}
	case PolicyDeadlineOrder:
		best, bestEnd := 0, math.Inf(1)
		for i, r := range q.reqs {
			if end := r.arrived + math.Min(r.expiry, r.timeout); end < bestEnd {
				best, bestEnd = i, end
			}
		}
		return best
	}
	return 0
}

// overdue returns the reason for which a held request may not wait any longer,
// or "".
func (e *engine) overdue(now float64, r *request) string {
	waited := now - r.arrived
	if waited > r.expiry {
		return ReasonWaitBound
	}
	if waited >= r.timeout {
		return ReasonTimeout
	}
	if e.s.Policy == PolicyDeadlineOrder && e.s.RejectLate {
		if m, known := e.fc.responseTime(r.g); known && waited+m > r.timeout-DefaultMarginSeconds {
			return ReasonLate
		}
	}
	return ""
}

// pump dispatches held requests while a replica has a free slot and the rate
// limit allows it. Each dispatched request is appended to e.granted, and each
// request that turns out to be overdue to e.rejected.
func (e *engine) pump(now float64) {
	e.rateWake = 0
	for e.queue.len() > 0 {
		rep := e.freeReplica(now)
		if rep == nil {
			return
		}
		if e.gate && !e.rate.room(now) {
			e.rateWake = e.rate.end
			return
		}
		r := e.queue.removeAt(e.next(now))
		if e.queue.len() == 0 {
			e.lastEmpty = now
		}
		if why := e.overdue(now, r); why != "" {
			e.expire(now, r, why)
			continue
		}
		r.rateCounted = e.gate
		if e.gate {
			e.rate.take(now)
			r.windowID = e.rate.id
		}
		rep.running++
		r.replica, r.granted, r.state = rep, now, stateGranted
		r.job = e.fc.dispatched(r.g, now)
		e.sentAt = append(e.sentAt, now)
		e.sentInterval++
		e.granted = append(e.granted, r)
	}
}

func (e *engine) expire(now float64, r *request, why string) {
	r.reason, r.rejected, r.state = why, true, stateEnded
	e.record(now, r, OutcomeExpired)
	e.rejected = append(e.rejected, r)
}

// sweep rejects the held requests that are overdue, dispatches what can be
// dispatched, and advances the controller. The pool calls it every 50 ms.
func (e *engine) sweep(now float64) {
	if e.queue.len() == 0 {
		e.lastEmpty = now
	}
	// What is older than these windows is of no further use to any policy.
	e.freedAt = dropBefore(e.freedAt, now-freedWindowSeconds)
	e.gaveUpAt = dropBefore(e.gaveUpAt, now-e.s.HighWaitBoundSeconds)
	e.sentAt = dropBefore(e.sentAt, now-e.s.HighWaitBoundSeconds)
	for i := 0; i < e.queue.len(); {
		r := e.queue.reqs[i]
		if why := e.overdue(now, r); why != "" {
			e.queue.removeAt(i)
			e.expire(now, r, why)
			continue
		}
		i++
	}
	e.pump(now)
	e.control(now)
	if now-e.lastRefresh >= 1.0 {
		e.fc.refresh(now)
		e.recordState(now)
		e.lastRefresh = now
	}
}

// control advances the controller by one step and applies the rule for
// clients that give up while their requests are held.
func (e *engine) control(now float64) {
	if e.ctl == nil || e.capacity <= 0 {
		return
	}
	ev := e.ctl.step(now, float64(e.queue.len())/e.capacity)
	if ev != noEvent {
		e.recordEvent(now, ev, 0, 0)
	}
	if !e.s.DisableGiveUpRule && e.ctl.lowering {
		window := e.s.HighWaitBoundSeconds
		e.gaveUpAt = dropBefore(e.gaveUpAt, now-window)
		e.sentAt = dropBefore(e.sentAt, now-window)
		if e.ctl.giveUp(len(e.gaveUpAt), len(e.sentAt), e.s.GiveUpShare) {
			e.recordEvent(now, loweredAtOnce, len(e.gaveUpAt), len(e.sentAt))
		}
	}
	e.waitBound = e.ctl.waitBound()
}

// dropBefore removes the leading times that are older than the given one.
func dropBefore(times []float64, oldest float64) []float64 {
	i := 0
	for i < len(times) && times[i] < oldest {
		i++
	}
	return times[i:]
}

// sent records that a granted request is on its way to its replica.
func (e *engine) sent(now float64, r *request) {
	r.sent, r.state = now, stateRunning
}

// requeue returns a granted request to the head of the gateway queue, because
// one of the gateway's counters did not allow its dispatch. The replica, or the
// rate limit, is not tried again before the given time.
func (e *engine) requeue(now float64, r *request, rateUsedUp bool, retryAt float64) {
	if r.state != stateGranted {
		return
	}
	e.undoGrant(r)
	if rateUsedUp {
		if e.rate.current(now) && e.rate.id == r.windowID {
			e.rate.count = e.rate.limit
			if retryAt < e.rate.end {
				e.rate.end = retryAt
			}
		}
	} else {
		if r.rateCounted && e.rate.id == r.windowID {
			e.rate.refund(now)
		}
		r.replica.blocked = retryAt
	}
	r.replica, r.job, r.state = nil, nil, stateHeld
	e.queue.insert(0, r)
}

// undoGrant takes back what the dispatch of a granted request recorded: its
// slot, the slot time that it would have begun, and its place among the recent
// dispatches. The request keeps its replica and its job until the caller has
// decided what becomes of it.
func (e *engine) undoGrant(r *request) {
	r.replica.running--
	e.fc.withdraw(r.job)
	for i := len(e.sentAt) - 1; i >= 0; i-- {
		if e.sentAt[i] == r.granted {
			e.sentAt = append(e.sentAt[:i], e.sentAt[i+1:]...)
			break
		}
	}
	if e.sentInterval > 0 {
		e.sentInterval--
	}
}

// abandon rejects a granted request whose dispatch a counter refused while the
// pool was closing, so that no request is left waiting for a pool that has
// stopped.
func (e *engine) abandon(now float64, r *request, rateUsedUp bool) {
	e.requeue(now, r, rateUsedUp, now)
	if e.queue.len() > 0 && e.queue.reqs[0] == r {
		e.expire(now, e.queue.removeAt(0), ReasonWaitBound)
	}
}

// firstTokenAt records the first part of the response of a streaming request.
func (e *engine) firstTokenAt(now float64, r *request) {
	if r.hasFirst || r.state != stateRunning {
		return
	}
	r.firstToken, r.hasFirst = now, true
	if r.stream {
		e.fc.firstTokenAfter(r.g.promptRange(), now-r.sent)
	}
}

// finish records the end of a dispatched request and frees its slot. outcome
// is one of the Outcome constants.
func (e *engine) finish(now float64, r *request, outcome string) {
	if r.state != stateRunning && r.state != stateGranted {
		return
	}
	if r.state == stateGranted {
		r.sent = now
	}
	r.replica.running--
	e.freedAt = append(e.freedAt, now)
	e.fc.ended(r.job, now)
	if outcome == OutcomeOK {
		e.fc.completedAfter(r.g, now-r.sent)
	}
	r.state = stateEnded
	e.record(now, r, outcome)
}

// cancel handles a client that gave up before its request was sent to a replica.
func (e *engine) cancel(now float64, r *request) {
	switch r.state {
	case stateHeld:
		e.queue.remove(r)
		e.gaveUpAt = append(e.gaveUpAt, now)
		r.state = stateEnded
		e.record(now, r, OutcomeGaveUpHeld)
	case stateGranted:
		// The request never reached its replica, so the time for which it held
		// the slot is not a slot time and does not count as one.
		e.undoGrant(r)
		if r.rateCounted && e.rate.id == r.windowID {
			e.rate.refund(now)
		}
		r.replica, r.job, r.state = nil, nil, stateEnded
		e.gaveUpAt = append(e.gaveUpAt, now)
		e.record(now, r, OutcomeGaveUpHeld)
	}
}

// freedWindowSeconds is the window over which the slots freed are counted.
const freedWindowSeconds = 60.0

// freedRate returns the number of slots freed per second over the last minute,
// kept between 0.25 and 1.1 times the capacity.
func (e *engine) freedRate(now float64) float64 {
	e.freedAt = dropBefore(e.freedAt, now-freedWindowSeconds)
	return math.Min(math.Max(float64(len(e.freedAt))/freedWindowSeconds, 0.25*e.capacity), 1.1*e.capacity)
}

// drain returns and clears the requests that were granted a slot or rejected
// since the last call.
func (e *engine) drain() (granted, rejected []*request) {
	granted, rejected = e.granted, e.rejected
	e.granted, e.rejected = nil, nil
	return granted, rejected
}
