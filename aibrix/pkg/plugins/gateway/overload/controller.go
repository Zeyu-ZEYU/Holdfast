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

// controllerEvent is what one step of the controller changed.
type controllerEvent int

const (
	noEvent controllerEvent = iota
	startedLowering
	raised
	loweredAtOnce
)

func (e controllerEvent) String() string {
	switch e {
	case startedLowering:
		return "lower"
	case raised:
		return "raise"
	case loweredAtOnce:
		return "lower_at_once"
	}
	return ""
}

type arrivedWork struct {
	at   float64
	work float64
}

// controller is the wait-bound controller of Holdfast. It sets the wait bound B
// that the arrival check applies to arriving requests, between the high wait
// bound and the low wait bound. It observes only the first attempts that
// arrive, the number of held requests, and the clients that give up.
//
// The controller keeps a reference wait w, an estimate of how long an arriving
// request would wait if the gateway held every request: w rises by the arriving
// work divided by the capacity and falls with time, between zero and the high
// wait bound. It also keeps a waiting counter S for the waiting that the current
// overload has caused. Four rules follow.
//
//  1. It starts to lower the wait bound when S reaches the waiting allowance,
//     while the load is at least the capacity and w is at least twice the low
//     wait bound.
//  2. From then on, the wait bound falls by one second for every
//     loweringWork seconds of work that arrive, down to the low wait bound.
//  3. While it lowers the wait bound, it sets the wait bound to the low wait
//     bound at once if many clients give up while their requests are held
//     (giveUp, which the pool calls).
//  4. It raises the wait bound to the high wait bound when the arriving requests
//     have left the capacity unused for the threshold h, and the wait in the
//     gateway queue is at most h. That unused capacity counts only from
//     loadWindow seconds after it began to lower the wait bound.
type controller struct {
	capacity     float64 // C, requests per second
	high, low    float64 // the high and the low wait bound, seconds
	allowance    float64 // the waiting allowance P, seconds
	loadWindow   float64 // the time over which the load is measured, seconds
	loweringWork float64 // seconds of arriving work per second of lowering
	threshold    float64 // h = max(low, raiseRequests / C), seconds

	lowerAfter             float64 // > 0: start to lower after this time instead of rule 1's counter
	lowerAtOnce            bool    // lower in one step instead of rule 2
	raiseWithoutEmptyQueue bool    // drop the second condition of rule 4

	lowering   bool
	refWait    float64 // w
	area       float64 // S times (high - low)
	pending    float64 // work that arrived since the last step
	recent     []arrivedWork
	recentSum  float64
	last       float64
	stepped    bool
	since      float64 // when the lowering started
	aboveSince float64 // since when w has exceeded the low wait bound
	above      bool
	unused     float64 // u, the capacity that arrivals left unused, seconds
	bound      float64 // B while lowering
	atOnce     bool    // rule 3 applied in this lowering
}

func newController(s *Settings, capacity float64) *controller {
	return &controller{
		capacity: capacity, high: s.HighWaitBoundSeconds, low: s.LowWaitBoundSeconds,
		allowance: s.WaitingAllowanceSeconds, loadWindow: s.LoadWindowSeconds,
		loweringWork: s.LoweringWorkSeconds,
		threshold:    math.Max(s.LowWaitBoundSeconds, s.RaiseRequests/capacity),
		lowerAfter:   s.LowerAfterSeconds, lowerAtOnce: s.LowerAtOnce,
		raiseWithoutEmptyQueue: s.RaiseWithoutEmptyQueue,
		bound:                  s.HighWaitBoundSeconds,
	}
}

// arrive records the first attempt of a request with the given work. Every
// request counts once, whether the gateway holds or rejects it.
func (c *controller) arrive(now, work float64) {
	c.recent = append(c.recent, arrivedWork{now, work})
	c.recentSum += work
	c.pending += work
}

// load returns the work of the first attempts of the last loadWindow seconds,
// as a multiple of what the pool serves in that time: 1 is a load at the capacity.
func (c *controller) load(now float64) float64 {
	i := 0
	for i < len(c.recent) && c.recent[i].at <= now-c.loadWindow {
		c.recentSum -= c.recent[i].work
		i++
	}
	if i > 0 {
		c.recent = c.recent[i:]
	}
	return math.Max(0, c.recentSum) / (c.capacity * c.loadWindow)
}

// waitBound returns the wait bound for a request that arrives now.
func (c *controller) waitBound() float64 {
	if !c.lowering {
		return c.high
	}
	if c.lowerAtOnce || c.atOnce {
		return c.low
	}
	return c.bound
}

// waitingCounter returns S in seconds.
func (c *controller) waitingCounter() float64 { return c.area / (c.high - c.low) }

// step advances the controller to now. queueWait is the wait in the gateway
// queue, estimated as the number of held requests divided by the capacity.
func (c *controller) step(now, queueWait float64) controllerEvent {
	dt := 0.0
	if c.stepped {
		dt = math.Max(0, now-c.last)
	}
	c.last, c.stepped = now, true
	x := c.pending
	c.pending = 0
	before := c.refWait
	c.refWait = math.Min(c.high, math.Max(0, c.refWait+x/c.capacity-dt))
	load := c.load(now)

	if !c.lowering {
		if c.refWait <= c.low {
			c.area, c.above = 0, false
			return noEvent
		}
		if !c.above {
			c.aboveSince, c.above = now, true
		}
		if load >= 1 {
			c.area += (c.refWait - c.low) * dt
		} else if c.refWait < before && before > c.low {
			c.area *= (c.refWait - c.low) / (before - c.low)
		}
		due := c.area >= c.allowance*(c.high-c.low)
		if c.lowerAfter > 0 {
			due = now-c.aboveSince >= c.lowerAfter
		}
		if due && load >= 1 && c.refWait >= 2*c.low {
			c.lowering, c.since = true, now
			c.unused, c.bound, c.atOnce = 0, c.high, false
			return startedLowering
		}
		return noEvent
	}

	c.bound = math.Max(c.low, c.bound-x/(c.loweringWork*c.capacity))
	if now-c.since < c.loadWindow || load >= 1 {
		c.unused = 0
		return noEvent
	}
	c.unused = math.Max(0, c.unused+dt-x/c.capacity)
	if c.unused >= c.threshold && (c.raiseWithoutEmptyQueue || queueWait <= c.threshold) {
		c.lowering, c.above = false, false
		c.area, c.unused = 0, 0
		c.refWait = math.Min(c.high, math.Max(0, queueWait))
		return raised
	}
	return noEvent
}

// giveUp applies rule 3: gaveUp is the number of attempts whose clients gave up
// while the attempts were held, and dispatched the number of attempts that the
// pool dispatched, both over the last high-wait-bound seconds. The rule applies
// when the first number is at least the given share of both together and at
// least the number of requests that the pool serves in one second. It reports
// whether it changed the wait bound.
func (c *controller) giveUp(gaveUp, dispatched int, share float64) bool {
	if !c.lowering || c.lowerAtOnce || c.atOnce {
		return false
	}
	n := float64(gaveUp)
	if n < math.Max(1, c.capacity) || n < share*float64(gaveUp+dispatched) {
		return false
	}
	c.atOnce, c.bound = true, c.low
	return true
}
