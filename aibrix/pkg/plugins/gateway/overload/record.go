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
	"bufio"
	"encoding/json"
	"math"
	"os"
	"sync"
	"time"

	"k8s.io/klog/v2"
)

// RequestRecord is one line of the request log: one attempt, written when it
// ends. Times are in seconds.
type RequestRecord struct {
	// T is when the attempt arrived, in seconds since the Unix epoch.
	T float64 `json:"t"`
	// ID identifies the request across its attempts, if the client sent one.
	ID      string `json:"id,omitempty"`
	Attempt int    `json:"attempt"`
	Stream  bool   `json:"stream"`
	// PromptTokens is the prompt length as the gateway counted it, and Group the
	// group of similar requests that it puts the request into.
	PromptTokens int    `json:"prompt_tokens"`
	Group        string `json:"group"`
	// Timeout is the time left before the client's timeout when the attempt
	// arrived. Stated tells whether the client stated it.
	Timeout float64 `json:"timeout"`
	Stated  bool    `json:"stated,omitempty"`
	// Outcome is one of the Outcome constants, and Reason one of the Reason
	// constants for a rejected attempt.
	Outcome string `json:"outcome"`
	Reason  string `json:"reason,omitempty"`
	// Held is the time for which the attempt was held in the gateway queue.
	Held float64 `json:"held"`
	// Run is the time from the dispatch to the end, and First the time from the
	// dispatch to the first part of the response.
	Run     *float64 `json:"run,omitempty"`
	First   *float64 `json:"first,omitempty"`
	Replica string   `json:"replica,omitempty"`
	// What the arrival check saw: the wait bound, the latest dispatch time as
	// seconds after the arrival, the predicted wait, the slack, the predicted
	// replica response time, the steps back, and how long the check took in
	// microseconds.
	WaitBound     *float64 `json:"wait_bound,omitempty"`
	Latest        *float64 `json:"latest,omitempty"`
	PredictedWait *float64 `json:"predicted_wait,omitempty"`
	Slack         *float64 `json:"slack,omitempty"`
	ResponseTime  *float64 `json:"response_time,omitempty"`
	Steps         int      `json:"steps,omitempty"`
	CheckMicros   *float64 `json:"check_us,omitempty"`
}

// StateRecord is one line of the state log. The pool writes one line per
// second, and one line with Event set whenever the controller changes how it
// sets the wait bound.
type StateRecord struct {
	T float64 `json:"t"`
	// Event is "lower" when the controller starts to lower the wait bound,
	// "lower_at_once" when it sets it to the low wait bound because clients gave
	// up, and "raise" when it raises it to the high wait bound.
	Event string `json:"event,omitempty"`
	// Held and Running are the numbers of held and of running requests,
	// Dispatched the requests dispatched since the previous line.
	Held       int `json:"held"`
	Running    int `json:"running"`
	Dispatched int `json:"dispatched"`
	FreeSlots  int `json:"free_slots"`
	// The controller's state: the wait bound, the reference wait, the waiting
	// counter, the load as a multiple of the capacity, the unused capacity, and
	// whether it is lowering the wait bound.
	WaitBound      float64  `json:"wait_bound"`
	ReferenceWait  *float64 `json:"reference_wait,omitempty"`
	WaitingCounter *float64 `json:"waiting_counter,omitempty"`
	Load           *float64 `json:"load,omitempty"`
	Unused         *float64 `json:"unused,omitempty"`
	Lowering       bool     `json:"lowering,omitempty"`
	// GaveUp and Sent are the two numbers of the rule for clients that give up.
	GaveUp int `json:"gave_up,omitempty"`
	Sent   int `json:"sent,omitempty"`
	// Outcomes counts the attempts by outcome since the pool started, and
	// Dropped the records that a full queue could not take.
	Outcomes map[string]int `json:"outcomes,omitempty"`
	Dropped  int            `json:"dropped,omitempty"`
}

// recorder writes the logs of a pool. Records are queued and written by a
// goroutine, and a queue that is full drops the record rather than wait, so
// that writing a file never delays a request. The number dropped is reported in
// the state log.
type recorder struct {
	wall0    float64 // the Unix time of the pool's time zero
	requests chan any
	states   chan any
	done     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
	dropped  int // guarded by the pool's mutex, as every send is
}

func newRecorder(s *Settings, wall0 float64) *recorder {
	r := &recorder{wall0: wall0, done: make(chan struct{})}
	r.requests = startWriter(s.RequestLog, r.done, &r.wg)
	r.states = startWriter(s.StateLog, r.done, &r.wg)
	return r
}

func startWriter(path string, done chan struct{}, wg *sync.WaitGroup) chan any {
	if path == "" {
		return nil
	}
	f, err := os.Create(path)
	if err != nil {
		klog.ErrorS(err, "overload: cannot create log file", "path", path)
		return nil
	}
	ch := make(chan any, 1<<16)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer f.Close()
		w := bufio.NewWriterSize(f, 1<<16)
		enc := json.NewEncoder(w)
		flush := time.NewTicker(time.Second)
		defer flush.Stop()
		write := func(v any) {
			if err := enc.Encode(v); err != nil {
				klog.ErrorS(err, "overload: cannot write log record", "path", path)
			}
		}
		for {
			select {
			case v := <-ch:
				write(v)
			case <-flush.C:
				_ = w.Flush()
			case <-done:
				// What is already queued is written before the file is closed.
				for {
					select {
					case v := <-ch:
						write(v)
						continue
					default:
					}
					break
				}
				_ = w.Flush()
				return
			}
		}
	}()
	return ch
}

// send queues one record, or counts it as dropped when the queue is full. The
// pool's mutex is held throughout, so dropped needs no lock of its own.
func (r *recorder) send(ch chan any, v any) {
	select {
	case ch <- v:
	default:
		r.dropped++
	}
}

// stop lets the writers finish what is queued and close their files. It is
// called once, by Pool.Close.
func (r *recorder) stop() {
	if r != nil {
		r.stopOnce.Do(func() { close(r.done) })
		r.wg.Wait()
	}
}

func round(v float64, digits int) float64 {
	p := math.Pow(10, float64(digits))
	return math.Round(v*p) / p
}

func rounded(v float64, digits int) *float64 {
	if math.IsInf(v, 0) || v > 999 {
		v = 999
	}
	x := round(v, digits)
	return &x
}

// record writes the request log line of an attempt that has ended.
func (e *engine) record(now float64, r *request, outcome string) {
	e.counts[outcome]++
	if e.rec == nil || e.rec.requests == nil {
		return
	}
	rec := &RequestRecord{
		T: round(e.rec.wall0+r.arrived, 3), ID: r.id, Attempt: r.attempt, Stream: r.stream,
		PromptTokens: r.promptTokens, Group: r.g.String(), Timeout: round(r.timeout, 3), Stated: r.stated,
		Outcome: outcome, Reason: r.reason, Steps: r.steps,
	}
	if r.checked {
		us := round(float64(r.checkNs)/1e3, 2)
		rec.CheckMicros = &us
	}
	left := now
	if r.replica != nil {
		left = r.sent
		rec.Run = rounded(now-r.sent, 3)
		rec.Replica = r.replica.key
		if r.hasFirst {
			rec.First = rounded(r.firstToken-r.sent, 3)
		}
	}
	rec.Held = round(left-r.arrived, 3)
	if r.bound > 0 || r.latest > 0 {
		rec.WaitBound, rec.Latest = rounded(r.bound, 3), rounded(r.latest-r.arrived, 3)
		rec.PredictedWait, rec.Slack = rounded(r.predicted, 3), rounded(r.slack, 3)
	}
	if r.known {
		rec.ResponseTime = rounded(r.response, 3)
	}
	e.rec.send(e.rec.requests, rec)
}

func (e *engine) stateRecord(now float64) *StateRecord {
	running := 0
	for _, r := range e.replicas {
		running += r.running
	}
	rec := &StateRecord{T: round(e.rec.wall0+now, 3), Held: e.queue.len(), Running: running,
		FreeSlots: e.freeSlots(), WaitBound: round(e.arrivalBound(), 3)}
	if c := e.ctl; c != nil {
		rec.ReferenceWait, rec.WaitingCounter = rounded(c.refWait, 3), rounded(c.waitingCounter(), 3)
		rec.Load, rec.Unused, rec.Lowering = rounded(c.load(now), 3), rounded(c.unused, 3), c.lowering
	}
	return rec
}

// recordState writes the line that the state log gets once per second.
func (e *engine) recordState(now float64) {
	sent := e.sentInterval
	e.sentInterval = 0
	if e.rec == nil || e.rec.states == nil {
		return
	}
	rec := e.stateRecord(now)
	rec.Dispatched, rec.Dropped = sent, e.rec.dropped
	rec.Outcomes = make(map[string]int, len(e.counts))
	for k, v := range e.counts {
		rec.Outcomes[k] = v
	}
	e.rec.send(e.rec.states, rec)
}

// recordEvent writes a line of the state log for a change of the controller.
func (e *engine) recordEvent(now float64, ev controllerEvent, gaveUp, sent int) {
	e.counts[ev.String()]++
	if e.rec == nil || e.rec.states == nil {
		return
	}
	rec := e.stateRecord(now)
	rec.Event, rec.GaveUp, rec.Sent = ev.String(), gaveUp, sent
	e.rec.send(e.rec.states, rec)
}
