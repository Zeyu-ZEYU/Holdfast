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
	"slices"
)

const (
	// gridStepSeconds is the step in which dispatch times are predicted.
	gridStepSeconds = 0.5
	// gridBeyondSeconds is how far beyond the longest wait bound they are predicted.
	gridBeyondSeconds = 10.0
	// freedSlotsMaxAge is how long the expected freed slots of the running
	// requests are reused before they are computed again.
	freedSlotsMaxAge = 0.05
	// measurementWeight is the number of requests that the slot times measured
	// in advance count as, for each group.
	measurementWeight = 20.0
	// A group has its own slot times once this many of its requests were
	// dispatched within the window and this many of them have freed their slots.
	ownGroupDispatched = 30
	ownGroupFreed      = 10
	// All requests together have slot times once this many have freed their slots.
	allGroupsFreed = 20
	// initialMeanSlotSeconds is the mean of the exponential slot time that the
	// pool assumes before it has any slot time on record.
	initialMeanSlotSeconds = 15.0
	// Response times: the samples kept per group and for all requests, and the
	// samples needed before a quantile is used.
	responseSamples      = 200
	responseSamplesAll   = 600
	responseMinSamples   = 10
	responseMinSampleAll = 20
)

// job is a request that the pool dispatched within the slot-time window.
type job struct {
	g       group
	start   float64 // when it was dispatched
	slot    float64 // how long it occupied its slot; set when ended
	ended   bool
	void    bool      // recorded for a dispatch that did not take place
	running int       // its index among the running jobs, or -1
	row     []float64 // its share in the expected freed slots, as last computed
}

// ring keeps the most recent samples of a quantity.
type ring struct {
	buf  []float64
	next int
}

func newRing(n int) ring { return ring{buf: make([]float64, 0, n)} }

func (r *ring) add(v float64) {
	if len(r.buf) < cap(r.buf) {
		r.buf = append(r.buf, v)
		return
	}
	r.buf[r.next] = v
	r.next = (r.next + 1) % len(r.buf)
}

func (r *ring) len() int { return len(r.buf) }

// quantile returns the q-quantile of the samples as the element at index
// floor(q*n) of the sorted samples, without interpolation.
func quantile(samples []float64, q float64, scratch []float64) (float64, []float64) {
	s := append(scratch[:0], samples...)
	slices.Sort(s)
	i := int(q * float64(len(s)))
	if i > len(s)-1 {
		i = len(s) - 1
	}
	return s[i], s
}

// forecast estimates how long requests occupy their slots and predicts from
// this when held requests can be dispatched. It also predicts the replica
// response time of a request.
type forecast struct {
	grid   []float64 // times from now at which dispatches are predicted
	window float64   // slot times come from the requests dispatched in this time

	// Slot times measured in advance.
	measured    [numGroups][]float64
	measuredAll []float64

	jobs    []*job // dispatched within the window, in the order of dispatch
	running []*job // those that still occupy their slots

	// The estimates, refreshed once per second. freed[g] is the share of the
	// requests of group g that have freed their slots within each time of the
	// grid: the group's own estimate, or that of all requests together.
	own      [numGroups]*survival
	ownFreed [numGroups][]float64
	all      *survival
	allFreed []float64
	freed    [numGroups][]float64
	gen      int

	// The expected number of slots that the running requests have freed by each
	// time of the grid.
	sum      []float64
	sumAt    float64
	sumGen   int
	sumValid bool
	rows     []float64
	pooled   int // running requests that use the estimate of all requests
	beyond   int // running requests older than every slot time on record

	// Replica response times: the time from dispatch to the first token of the
	// streaming requests, by range of the prompt length, and the running times
	// of completed requests, by group and for all requests.
	firstToken [numRanges]ring
	runTime    [numGroups]ring
	runTimeAll ring
	qFirst     [numRanges]float64
	hasFirst   [numRanges]bool
	qFirstAll  float64
	hasFirstAl bool
	qRun       [numGroups]float64
	hasRun     [numGroups]bool
	qRunAll    float64
	hasRunAll  bool
	quantile   float64

	scratch     []float64
	scratchAll  []float64
	planBuf     []float64
	obsBuf      []observation
	perGroupBuf [numGroups][]observation
}

func newForecast(maxWaitBound, window float64, m *Measurement) *forecast {
	n := int(math.Ceil((math.Max(maxWaitBound, 0) + gridBeyondSeconds + 1e-9) / gridStepSeconds))
	f := &forecast{window: window, quantile: DefaultQuantile, grid: make([]float64, n), sum: make([]float64, n)}
	for i := range f.grid {
		f.grid[i] = float64(i) * gridStepSeconds
	}
	f.allFreed = make([]float64, n)
	for i, g := range f.grid {
		f.allFreed[i] = 1 - math.Exp(-g/initialMeanSlotSeconds)
	}
	for g := range f.freed {
		f.freed[g] = f.allFreed
	}
	for r := range f.firstToken {
		f.firstToken[r] = newRing(responseSamples)
	}
	for g := range f.runTime {
		f.runTime[g] = newRing(responseSamples)
	}
	f.runTimeAll = newRing(responseSamplesAll)
	if m != nil {
		for name, times := range m.SlotTimes {
			if len(times) == 0 {
				continue
			}
			if name == "*" {
				f.measuredAll = append([]float64(nil), times...)
			} else if g, ok := parseGroupName(name); ok {
				f.measured[g] = append([]float64(nil), times...)
			}
		}
	}
	return f
}

// dispatched records that a request of group g was dispatched at now.
func (f *forecast) dispatched(g group, now float64) *job {
	j := &job{g: g, start: now, running: len(f.running)}
	f.jobs = append(f.jobs, j)
	f.running = append(f.running, j)
	if f.sumValid {
		j.row = f.freed[g]
		for k, v := range j.row {
			f.sum[k] += v
		}
	}
	return j
}

// ended records that the request freed its slot at now. A response that
// completes and a client that gives up both free the slot.
func (f *forecast) ended(j *job, now float64) {
	if j == nil || j.ended {
		return
	}
	j.ended, j.slot = true, math.Max(1e-3, now-j.start)
	f.release(j)
}

// withdraw removes a job that was recorded for a dispatch that did not take
// place. Its time does not count as a slot time.
func (f *forecast) withdraw(j *job) {
	if j == nil || j.ended {
		return
	}
	j.ended, j.void = true, true
	f.release(j)
}

// release takes a job out of the running requests and removes its share from
// the expected freed slots.
func (f *forecast) release(j *job) {
	last := len(f.running) - 1
	if j.running >= 0 && j.running <= last {
		moved := f.running[last]
		f.running[j.running] = moved
		moved.running = j.running
		f.running[last] = nil
		f.running = f.running[:last]
	}
	j.running = -1
	if f.sumValid && j.row != nil {
		for k, v := range j.row {
			f.sum[k] = math.Max(f.sum[k]-v, 0)
		}
	}
	j.row = nil
}

// expectedFreed returns, for each time of the grid, the expected number of
// slots that the running requests have freed by then. A running request that
// has run for a seconds has freed its slot t seconds from now with the chance
// (F(a+t) - F(a)) / (1 - F(a)), where F is the share of similar requests that
// free their slots within a given time. The result is computed for all running
// requests at most every 50 ms and after every refresh of the estimates. In
// between, a dispatch adds its share and an end removes its share.
func (f *forecast) expectedFreed(now float64) []float64 {
	if f.sumValid && f.sumGen == f.gen && now-f.sumAt >= 0 && now-f.sumAt < freedSlotsMaxAge {
		return f.sum
	}
	n := len(f.grid)
	if need := len(f.running) * n; cap(f.rows) < need {
		f.rows = make([]float64, need)
	} else {
		f.rows = f.rows[:need]
	}
	for k := range f.sum {
		f.sum[k] = 0
	}
	f.pooled, f.beyond = 0, 0
	for i, j := range f.running {
		s := f.own[j.g]
		if s == nil {
			s = f.all
			f.pooled++
		}
		if s == nil {
			j.row = f.allFreed
		} else {
			j.row = f.rows[i*n : (i+1)*n]
			if !s.freedAfter(now-j.start, f.grid, j.row) {
				f.beyond++
			}
		}
		for k, v := range j.row {
			f.sum[k] += v
		}
	}
	f.sumAt, f.sumGen, f.sumValid = now, f.gen, true
	return f.sum
}

// rateGate describes the rate limit for a prediction, relative to now.
type rateGate struct {
	limit   int     // requests per window
	length  float64 // seconds
	end     float64 // when the open window ends
	hasEnd  bool    // whether a window is open
	allowed int     // dispatches that the open window, or else a new one, allows
}

// dispatchTimes predicts when requests of the given groups, held in this order,
// will be dispatched, in seconds from now, and writes the times into out. A
// request that cannot be dispatched within the grid gets +Inf.
//
// At each time of the grid, the number of dispatches that free slots allow is
// the number of slots that are free now, plus the slots that the running
// requests are expected to have freed, plus the slots that the held requests
// ahead are expected to have freed after their own dispatch. With gate, a
// dispatch also needs the rate limit: what a window has left is lost when the
// window ends, and the next window begins with the first dispatch after that.
func (f *forecast) dispatchTimes(order []group, now float64, freeSlots int, gate *rateGate, out []float64) {
	n, q := len(f.grid), len(order)
	if cap(f.planBuf) < n {
		f.planBuf = make([]float64, n)
	}
	expected := f.planBuf[:n]
	copy(expected, f.expectedFreed(now))
	for i := 0; i < q; i++ {
		out[i] = math.Inf(1)
	}
	var end float64
	var hasEnd bool
	var allowed int
	if gate != nil {
		end, hasEnd, allowed = gate.end, gate.hasEnd, gate.allowed
	}
	done, prev := 0, 0
	for i := 0; i < n; i++ {
		avail := int(float64(freeSlots) + expected[i] + 1e-9)
		if avail > q {
			avail = q
		}
		j := avail
		if gate != nil {
			// The window ends between the previous time of the grid and this one
			// while requests that already have a slot wait for it: they are
			// dispatched when it ends, and their dispatch opens the next window.
			if hasEnd && i > 0 && f.grid[i-1] < end && end <= f.grid[i]+1e-9 && done < prev {
				k := prev - done
				if k > gate.limit {
					k = gate.limit
				}
				for x := done; x < done+k; x++ {
					out[x] = end
				}
				f.addDispatched(expected, i, order[done:done+k])
				done += k
				end, allowed = end+gate.length, gate.limit-k
				if done >= q {
					break
				}
			}
			if hasEnd && f.grid[i] >= end-1e-9 {
				hasEnd, allowed = false, gate.limit
			}
			if done+allowed < j {
				j = done + allowed
			}
		}
		prev = avail
		if j <= done {
			continue
		}
		if gate != nil {
			if !hasEnd {
				end, hasEnd = f.grid[i]+gate.length, true
			}
			allowed -= j - done
		}
		for x := done; x < j; x++ {
			out[x] = f.grid[i]
		}
		f.addDispatched(expected, i, order[done:j])
		done = j
		if done >= q {
			break
		}
	}
}

// dispatchTimeLast returns the predicted dispatch time, in seconds from now,
// of a request placed behind held requests of groups prefix, or +Inf if it
// cannot be dispatched within the grid. It gives the same value as
// dispatchTimes at index len(prefix), without copying prefix or filling out.
func (f *forecast) dispatchTimeLast(prefix []group, now float64, freeSlots int, gate *rateGate) float64 {
	n, q := len(f.grid), len(prefix)+1
	if cap(f.planBuf) < n {
		f.planBuf = make([]float64, n)
	}
	expected := f.planBuf[:n]
	copy(expected, f.expectedFreed(now))
	var end float64
	var hasEnd bool
	var allowed int
	if gate != nil {
		end, hasEnd, allowed = gate.end, gate.hasEnd, gate.allowed
	}
	done, prev := 0, 0
	for i := 0; i < n; i++ {
		avail := int(float64(freeSlots) + expected[i] + 1e-9)
		if avail > q {
			avail = q
		}
		j := avail
		if gate != nil {
			if hasEnd && i > 0 && f.grid[i-1] < end && end <= f.grid[i]+1e-9 && done < prev {
				k := prev - done
				if k > gate.limit {
					k = gate.limit
				}
				if done+k >= q {
					return end
				}
				f.addDispatched(expected, i, prefix[done:done+k])
				done += k
				end, allowed = end+gate.length, gate.limit-k
			}
			if hasEnd && f.grid[i] >= end-1e-9 {
				hasEnd, allowed = false, gate.limit
			}
			if done+allowed < j {
				j = done + allowed
			}
		}
		prev = avail
		if j <= done {
			continue
		}
		if gate != nil {
			if !hasEnd {
				end, hasEnd = f.grid[i]+gate.length, true
			}
			allowed -= j - done
		}
		if j >= q {
			return f.grid[i]
		}
		f.addDispatched(expected, i, prefix[done:j])
		done = j
	}
	return math.Inf(1)
}

// addDispatched adds, to the expected freed slots after the time i of the grid,
// the slots that requests of these groups free after their dispatch at that time.
func (f *forecast) addDispatched(expected []float64, i int, groups []group) {
	n := len(f.grid)
	if i+1 >= n || len(groups) == 0 {
		return
	}
	var count [numGroups]int
	for _, g := range groups {
		count[g]++
	}
	for g, c := range count {
		if c == 0 {
			continue
		}
		share, w := f.freed[g], float64(c)
		for m := i + 1; m < n; m++ {
			expected[m] += w * share[m-i]
		}
	}
}

// firstTokenAfter records the time from the dispatch of a streaming request to
// the first part of its response.
func (f *forecast) firstTokenAfter(promptRange int, seconds float64) {
	f.firstToken[promptRange].add(seconds)
}

// completedAfter records the running time of a request that completed.
func (f *forecast) completedAfter(g group, seconds float64) {
	f.runTime[g].add(seconds)
	f.runTimeAll.add(seconds)
}

// responseTime predicts the replica response time of a request of group g: the
// time from its dispatch to the first token of a streaming request, or to the
// complete response of a non-streaming one. It is a quantile over recent
// similar requests, or over all recent requests while the group has too few.
// known is false while there are too few samples of either kind.
func (f *forecast) responseTime(g group) (seconds float64, known bool) {
	if g.stream() {
		if r := g.promptRange(); f.hasFirst[r] {
			return f.qFirst[r], true
		}
		return f.qFirstAll, f.hasFirstAl
	}
	if !f.hasRunAll {
		return 0, false
	}
	if f.hasRun[g] {
		return f.qRun[g], true
	}
	return f.qRunAll, true
}

// refresh recomputes the estimates from what the pool has observed up to now.
func (f *forecast) refresh(now float64) {
	f.gen++
	f.refreshResponseTimes()
	for len(f.jobs) > 0 && now-f.jobs[0].start > f.window {
		f.jobs[0] = nil
		f.jobs = f.jobs[1:]
	}
	f.refreshSlotTimes(now)
	for g := range f.freed {
		if f.own[g] != nil {
			f.freed[g] = f.ownFreed[g]
		} else {
			f.freed[g] = f.allFreed
		}
	}
}

func (f *forecast) refreshResponseTimes() {
	q := f.quantile
	if f.runTimeAll.len() >= responseMinSampleAll {
		f.qRunAll, f.scratch = quantile(f.runTimeAll.buf, q, f.scratch)
		f.hasRunAll = true
	}
	for g := range f.runTime {
		f.hasRun[g] = f.runTime[g].len() >= responseMinSamples
		if f.hasRun[g] {
			f.qRun[g], f.scratch = quantile(f.runTime[g].buf, q, f.scratch)
		}
	}
	all := f.scratchAll[:0]
	for r := range f.firstToken {
		f.hasFirst[r] = f.firstToken[r].len() >= responseMinSamples
		if f.hasFirst[r] {
			f.qFirst[r], f.scratch = quantile(f.firstToken[r].buf, q, f.scratch)
		}
		all = append(all, f.firstToken[r].buf...)
	}
	f.scratchAll = all
	if len(all) >= responseMinSampleAll {
		f.qFirstAll, f.scratch = quantile(all, q, f.scratch)
		f.hasFirstAl = true
	}
}

func (f *forecast) refreshSlotTimes(now float64) {
	hasMeasured := f.measuredAll != nil
	for g := range f.measured {
		hasMeasured = hasMeasured || f.measured[g] != nil
	}
	if len(f.jobs) == 0 && !hasMeasured {
		return
	}
	var perGroup [numGroups][]observation
	for g := range perGroup {
		perGroup[g] = f.perGroupBuf[g][:0]
	}
	var dispatched, freed [numGroups]int
	all := f.obsBuf[:0]
	freedAll := 0
	for _, j := range f.jobs {
		if j.void {
			continue
		}
		o := observation{weight: 1}
		if j.ended {
			o.seconds, o.freed = j.slot, true
			freed[j.g]++
			freedAll++
		} else {
			o.seconds = now - j.start
		}
		dispatched[j.g]++
		perGroup[j.g] = append(perGroup[j.g], o)
		all = append(all, o)
	}
	n := len(f.grid)
	for g := range f.own {
		f.perGroupBuf[g] = perGroup[g][:0]
		if f.measured[g] == nil && !(dispatched[g] >= ownGroupDispatched && freed[g] >= ownGroupFreed) {
			f.own[g], f.ownFreed[g] = nil, nil
			continue
		}
		f.own[g] = fitSurvival(withMeasured(perGroup[g], f.measured[g]))
		if len(f.ownFreed[g]) != n {
			f.ownFreed[g] = make([]float64, n)
		}
		f.own[g].freedBy(f.grid, f.ownFreed[g])
	}
	if freedAll >= allGroupsFreed || f.measuredAll != nil {
		f.all = fitSurvival(withMeasured(all, f.measuredAll))
		if len(f.allFreed) != n {
			f.allFreed = make([]float64, n)
		}
		f.all.freedBy(f.grid, f.allFreed)
	}
	f.obsBuf = all[:0]
}

// withMeasured appends the slot times measured in advance to the observed
// ones. Together they count as measurementWeight requests.
func withMeasured(obs []observation, measured []float64) []observation {
	if measured == nil {
		return obs
	}
	out := make([]observation, 0, len(obs)+len(measured))
	out = append(out, obs...)
	w := measurementWeight / float64(len(measured))
	for _, t := range measured {
		out = append(out, observation{seconds: t, freed: true, weight: w})
	}
	return out
}
