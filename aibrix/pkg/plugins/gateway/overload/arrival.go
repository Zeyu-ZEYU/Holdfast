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

import "math"

const (
	// maxStepsBack is the number of steps back after which an arriving request
	// goes to the end of the gateway queue.
	maxStepsBack = 3
	// A predicted wait below this counts as none: the request can be dispatched at once.
	noWait = 1e-9
)

// predictResponse predicts the replica response time of r and computes its
// slack: the time left before the client's timeout, less that prediction and
// the margin of one second for its error. Without a prediction, the response
// time counts as zero.
func (e *engine) predictResponse(r *request) {
	r.response, r.known = e.fc.responseTime(r.g)
	r.slack = r.timeout - r.response - DefaultMarginSeconds
}

// arrivalBound returns the wait bound that applies to a request that arrives now.
func (e *engine) arrivalBound() float64 {
	if e.s.Policy == PolicyHoldfast {
		return e.waitBound
	}
	return e.s.WaitBoundSeconds
}

// rateGateAt describes the rate limit for a prediction at now, or returns nil
// if the rate limit is not enforced on dispatch.
func (e *engine) rateGateAt(now float64) *rateGate {
	if !e.gate {
		return nil
	}
	end, hasEnd, allowed := e.rate.left(now)
	return &rateGate{limit: e.rate.limit, length: e.rate.length, end: end, hasEnd: hasEnd, allowed: allowed}
}

// accept applies the two conditions of the arrival check to a request whose
// predicted wait at its position is known, and records the prediction. The
// request's latest dispatch time is the last moment at which both conditions
// hold: its arrival plus the smaller of the wait bound and its slack. The
// predicted wait must end one second before that time. A request that can be
// dispatched at once has no predicted wait and needs no such margin.
func (e *engine) accept(now float64, r *request, wait float64) bool {
	r.predicted = wait
	return !(wait > noWait && now+wait > r.latest-DefaultMarginSeconds+1e-6)
}

// checkForecast is the arrival check of Holdfast. It returns the position at
// which the request is held, or a reason for which it is rejected.
//
// The check predicts when every held request will be dispatched, with the
// arriving request at the position that it would take. A request whose client
// stated a timeout is more urgent than another if it must be dispatched sooner
// to be served before that timeout. The arriving request is placed behind every
// held request that is at least as urgent. If this place would delay a held
// request beyond its latest dispatch time, the arriving request steps back
// behind the last such request, and the check is repeated; the third step takes
// it to the end of the gateway queue. A request whose client stated no timeout
// is the least urgent and goes to the end, so the gateway queue is in
// first-in-first-out order when no client states a timeout.
func (e *engine) checkForecast(now float64, r *request) (pos int, why string) {
	r.bound = e.arrivalBound()
	e.predictResponse(r)
	r.urgency = math.Inf(1)
	if r.stated && e.s.Order == OrderUrgency {
		r.urgency = now + r.slack
	}
	if r.known && r.slack < 0 {
		r.latest = now
		return 0, ReasonLate
	}
	r.latest = now + math.Max(0, math.Min(r.bound, r.slack))

	q := &e.queue
	tail := q.len()
	for i := tail - 1; i >= 0; i-- {
		if q.urgency[i] <= r.urgency {
			pos = i + 1
			break
		}
	}
	gate, free := e.rateGateAt(now), e.freeSlots()
	if pos >= tail {
		wait := e.fc.dispatchTimeLast(q.groups, now, free, gate)
		if !e.accept(now, r, wait) {
			return 0, ReasonWait
		}
		return tail, ""
	}
	if cap(e.orderBuf) < tail+1 {
		e.orderBuf = make([]group, tail+1, 2*(tail+1))
		e.planOut = make([]float64, tail+1, 2*(tail+1))
	}
	order, out := e.orderBuf[:tail+1], e.planOut[:tail+1]
	for {
		if pos >= tail {
			wait := e.fc.dispatchTimeLast(q.groups, now, free, gate)
			if !e.accept(now, r, wait) {
				return 0, ReasonWait
			}
			return tail, ""
		}
		copy(order, q.groups[:pos])
		order[pos] = r.g
		copy(order[pos+1:], q.groups[pos:])
		e.fc.dispatchTimes(order, now, free, gate, out)
		// The last held request behind the arriving one that would be dispatched
		// less than the margin before its latest dispatch time.
		last := -1
		for k := pos; k < tail; k++ {
			if out[k+1] > q.latest[k]-now-DefaultMarginSeconds {
				last = k
			}
		}
		if last < 0 {
			break
		}
		r.steps++
		if r.steps >= maxStepsBack {
			pos = tail
		} else {
			pos = last + 1
		}
	}
	if !e.accept(now, r, out[pos]) {
		return 0, ReasonWait
	}
	return pos, ""
}

// checkSimple is the simple arrival check. It predicts the wait of the arriving
// request at the end of the gateway queue as the number of held requests plus
// one, less the free slots, divided by the rate at which slots were freed in
// the last minute. If the rate limit is lower than that rate, it divides by the
// rate limit instead.
func (e *engine) checkSimple(now float64, r *request) (pos int, why string) {
	r.bound = e.arrivalBound()
	e.predictResponse(r)
	r.urgency = math.Inf(1)
	if r.known && r.slack < 0 {
		r.latest = now
		return 0, ReasonLate
	}
	r.latest = now + math.Max(0, math.Min(r.bound, r.slack))
	pos = e.queue.len()
	if !e.accept(now, r, e.simpleWait(now, pos)) {
		return 0, ReasonWait
	}
	return pos, ""
}

// simpleWait is the simple estimate of the wait at position pos of the gateway queue.
func (e *engine) simpleWait(now float64, pos int) float64 {
	rate, free := e.freedRate(now), e.freeSlots()
	if e.gate {
		_, _, allowed := e.rate.left(now)
		rate = math.Min(rate, float64(e.rate.limit)/e.rate.length)
		if allowed < free {
			free = allowed
		}
	}
	ahead := pos + 1 - free
	if ahead <= 0 {
		return 0
	}
	return float64(ahead) / rate
}
