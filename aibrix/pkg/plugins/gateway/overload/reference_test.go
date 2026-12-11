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
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// The files in testdata hold reference cases: for each one, the inputs of a computation and the
// result that this package must produce for them. The tests below run the same computations here
// and compare. prototype/test_reference.py runs the same cases against the implementation in
// prototype/, which was written separately from this one, so that the two agree case by case.
//
// The cases cover the estimate of how long requests occupy their slots, the predicted dispatch
// times, both arrival checks, the controller step by step, and whole pools: thirteen scenarios of
// one to three thousand arrivals each, down to which replica took every request, when it was
// dispatched, and when the controller changed the wait bound.

const tolerance = 1e-9

func loadReference(t testing.TB, name string, v any) {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var r io.Reader = f
	if strings.HasSuffix(name, ".gz") {
		z, err := gzip.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		defer z.Close()
		r = z
	}
	if err := json.NewDecoder(r).Decode(v); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
}

func close2(a, b, tol float64) bool {
	if math.IsInf(a, 1) || math.IsInf(b, 1) {
		return math.IsInf(a, 1) && math.IsInf(b, 1)
	}
	return math.Abs(a-b) <= tol*math.Max(1, math.Max(math.Abs(a), math.Abs(b)))
}

// orInf reads a number that the reference files write as null when it is infinite.
func orInf(v *float64) float64 {
	if v == nil {
		return math.Inf(1)
	}
	return *v
}

// refGroup returns the group of a request of the given type and range.
func refGroup(stream bool, promptRange int) group {
	if stream {
		return group(promptRange + numRanges)
	}
	return group(promptRange)
}

// tokensOf returns a prompt length that falls into the given range.
func tokensOf(promptRange int) int {
	if promptRange < len(promptBounds) {
		return promptBounds[promptRange]
	}
	return promptBounds[len(promptBounds)-1] + 1
}

func TestLimitWindowReference(t *testing.T) {
	var cases [][3]float64
	loadReference(t, "limit_window.json", &cases)
	for _, c := range cases {
		limit, window := LimitWindow(c[0])
		if float64(limit) != c[1] || float64(window) != c[2] {
			t.Errorf("LimitWindow(%v) = %d per %d s, want %v per %v s", c[0], limit, window, c[1], c[2])
		}
	}
}

func TestSurvivalReference(t *testing.T) {
	var cases []struct {
		Seconds    []float64   `json:"seconds"`
		Freed      []bool      `json:"freed"`
		Weights    []float64   `json:"weights"`
		Times      []float64   `json:"times"`
		Share      []float64   `json:"share"`
		Ages       []float64   `json:"ages"`
		FreedAfter [][]float64 `json:"freed_after"`
		Beyond     int         `json:"beyond"`
		FreedBy    []float64   `json:"freed_by"`
	}
	loadReference(t, "survival.json.gz", &cases)
	grid := make([]float64, 81)
	for i := range grid {
		grid[i] = float64(i) * 0.5
	}
	for ci, c := range cases {
		obs := make([]observation, len(c.Seconds))
		for i := range obs {
			obs[i] = observation{seconds: c.Seconds[i], freed: c.Freed[i], weight: 1}
			if c.Weights != nil {
				obs[i].weight = c.Weights[i]
			}
		}
		s := fitSurvival(obs)
		for i := range c.Times {
			if s.times[i] != c.Times[i] {
				t.Fatalf("case %d: time %d = %v, want %v", ci, i, s.times[i], c.Times[i])
			}
		}
		for i := range c.Share {
			if !close2(s.share[i], c.Share[i], tolerance) {
				t.Fatalf("case %d: share %d = %v, want %v", ci, i, s.share[i], c.Share[i])
			}
		}
		out := make([]float64, len(grid))
		s.freedBy(grid, out)
		for k := range out {
			if !close2(out[k], c.FreedBy[k], tolerance) {
				t.Fatalf("case %d: freed by %v s = %v, want %v", ci, grid[k], out[k], c.FreedBy[k])
			}
		}
		beyond := 0
		for a, age := range c.Ages {
			if !s.freedAfter(age, grid, out) {
				beyond++
			}
			for k := range out {
				if !close2(out[k], c.FreedAfter[a][k], tolerance) {
					t.Fatalf("case %d: age %v, freed after %v s = %v, want %v", ci, age, grid[k], out[k], c.FreedAfter[a][k])
				}
			}
		}
		if beyond != c.Beyond {
			t.Errorf("case %d: %d requests beyond every slot time on record, want %d", ci, beyond, c.Beyond)
		}
	}
}

// poolState is the state of a pool in a reference case.
type poolState struct {
	Replicas   int                  `json:"replicas"`
	Slots      int                  `json:"slots"`
	Capacity   float64              `json:"capacity"`
	Rate       float64              `json:"rate"`
	Now        float64              `json:"now"`
	Jobs       [][]any              `json:"jobs"` // dispatch time, streaming, range, slot time or null
	Running    []int                `json:"running"`
	Measured   map[string][]float64 `json:"measured"`
	FirstToken map[string][]float64 `json:"first_token"`
	RunTimes   [][]any              `json:"run_times"` // streaming, range, seconds
	RateWindow []float64            `json:"rate_window"`
	WaitBound  float64              `json:"wait_bound"`
}

func replicaKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "replica-" + strconv.Itoa(i)
	}
	return keys
}

// engineOf builds an engine in the state of a reference case.
func engineOf(t testing.TB, st *poolState, s *Settings) *engine {
	t.Helper()
	s.Capacity = st.Capacity
	if err := s.Complete(); err != nil {
		t.Fatal(err)
	}
	e := newEngine(s, &Measurement{SlotTimes: st.Measured}, nil, 1)
	e.firstOfEquals = true
	limit, window := LimitWindow(st.Rate)
	e.configure(Limits{Replicas: replicaKeys(st.Replicas), Slots: st.Slots, RateLimit: limit, RateWindowSeconds: window, Rate: st.Rate})
	for i, n := range st.Running {
		e.replicas[i].running = n
	}
	for _, j := range st.Jobs {
		job := e.fc.dispatched(refGroup(j[1].(bool), int(j[2].(float64))), j[0].(float64))
		if j[3] != nil {
			job.ended, job.slot = true, j[3].(float64)
			e.fc.release(job)
		}
	}
	for r := 0; r < numRanges; r++ {
		for _, v := range st.FirstToken[strconv.Itoa(r)] {
			e.fc.firstTokenAfter(r, v)
		}
	}
	for _, x := range st.RunTimes {
		e.fc.completedAfter(refGroup(x[0].(bool), int(x[1].(float64))), x[2].(float64))
	}
	e.fc.refresh(st.Now)
	if st.RateWindow != nil {
		e.rate.open, e.rate.end, e.rate.count = true, st.RateWindow[0], int(st.RateWindow[1])
	}
	return e
}

func TestDispatchTimesReference(t *testing.T) {
	var cases []struct {
		poolState
		Order         [][]any    `json:"order"`
		DispatchTimes []*float64 `json:"dispatch_times"`
		ExpectedFreed []float64  `json:"expected_freed"`
	}
	loadReference(t, "dispatch_times.json.gz", &cases)
	for ci, c := range cases {
		e := engineOf(t, &c.poolState, &Settings{Policy: PolicyHoldfast})
		order := make([]group, len(c.Order))
		for i, o := range c.Order {
			order[i] = refGroup(o[0].(bool), int(o[1].(float64)))
		}
		out := make([]float64, len(order))
		e.fc.dispatchTimes(order, c.Now, e.freeSlots(), e.rateGateAt(c.Now), out)
		for k, v := range e.fc.expectedFreed(c.Now) {
			if !close2(v, c.ExpectedFreed[k], 1e-8) {
				t.Fatalf("case %d: expected freed slots at %v s = %v, want %v", ci, e.fc.grid[k], v, c.ExpectedFreed[k])
			}
		}
		for i := range out {
			if want := orInf(c.DispatchTimes[i]); !close2(out[i], want, tolerance) {
				t.Fatalf("case %d: request %d of %d dispatched after %v s, want %v", ci, i, len(out), out[i], want)
			}
		}
	}
}

type referenceRequest struct {
	Stream  bool    `json:"stream"`
	Range   int     `json:"range"`
	Timeout float64 `json:"timeout"`
	Stated  bool    `json:"stated"`
}

func (q referenceRequest) request() *request {
	return &request{stream: q.Stream, promptTokens: tokensOf(q.Range), g: refGroup(q.Stream, q.Range),
		timeout: q.Timeout, stated: q.Stated, first: true}
}

func TestArrivalCheckReference(t *testing.T) {
	var cases []struct {
		poolState
		Held          [][]any          `json:"held"` // streaming, range, latest dispatch time, urgency or null
		Request       referenceRequest `json:"request"`
		Position      *int             `json:"position"`
		Reason        *string          `json:"reason"`
		Latest        float64          `json:"latest"`
		Slack         float64          `json:"slack"`
		Urgency       *float64         `json:"urgency"`
		Known         bool             `json:"known"`
		PredictedWait *float64         `json:"predicted_wait"`
		Steps         int              `json:"steps"`
	}
	loadReference(t, "arrival_check.json.gz", &cases)
	admitted, late, wait, stepped := 0, 0, 0, 0
	for ci, c := range cases {
		e := engineOf(t, &c.poolState, &Settings{Policy: PolicyHoldfast, TimeoutHeader: "x-timeout-ms"})
		e.waitBound = c.WaitBound
		for _, h := range c.Held {
			r := &request{g: refGroup(h[0].(bool), int(h[1].(float64))), latest: h[2].(float64), urgency: math.Inf(1)}
			if h[3] != nil {
				r.urgency = h[3].(float64)
			}
			e.queue.push(r)
		}
		r := c.Request.request()
		pos, why := e.checkForecast(c.Now, r)
		wantWhy := ""
		if c.Reason != nil {
			wantWhy = map[string]string{"late": ReasonLate, "door": ReasonWait}[*c.Reason]
		}
		if why != wantWhy {
			t.Fatalf("case %d: reason %q, want %q (predicted wait %v, latest %v)", ci, why, wantWhy, r.predicted, r.latest-c.Now)
		}
		if c.Position != nil && pos != *c.Position {
			t.Fatalf("case %d: position %d, want %d", ci, pos, *c.Position)
		}
		if !close2(r.latest, c.Latest, tolerance) || !close2(r.slack, c.Slack, tolerance) || !close2(r.urgency, orInf(c.Urgency), tolerance) {
			t.Fatalf("case %d: latest %v slack %v urgency %v, want %v %v %v", ci, r.latest, r.slack, r.urgency, c.Latest, c.Slack, orInf(c.Urgency))
		}
		if r.known != c.Known || r.steps != c.Steps {
			t.Fatalf("case %d: known %v steps %d, want %v %d", ci, r.known, r.steps, c.Known, c.Steps)
		}
		if wantWhy != ReasonLate && !close2(r.predicted, orInf(c.PredictedWait), tolerance) {
			t.Fatalf("case %d: predicted wait %v, want %v", ci, r.predicted, orInf(c.PredictedWait))
		}
		switch {
		case why == ReasonLate:
			late++
		case why == ReasonWait:
			wait++
		default:
			admitted++
		}
		if r.steps > 0 {
			stepped++
		}
	}
	t.Logf("%d cases: %d admitted, %d rejected as late, %d for the wait, %d stepped back", len(cases), admitted, late, wait, stepped)
	if admitted == 0 || late == 0 || wait == 0 || stepped == 0 {
		t.Errorf("the reference cases do not cover every result")
	}
}

func TestSimpleCheckReference(t *testing.T) {
	var cases []struct {
		poolState
		FreedAt       []float64        `json:"freed_at"`
		Held          int              `json:"held"`
		Request       referenceRequest `json:"request"`
		Admitted      bool             `json:"admitted"`
		Reason        *string          `json:"reason"`
		Latest        float64          `json:"latest"`
		Slack         float64          `json:"slack"`
		PredictedWait *float64         `json:"predicted_wait"`
	}
	loadReference(t, "simple_check.json.gz", &cases)
	admitted := 0
	for ci, c := range cases {
		e := engineOf(t, &c.poolState, &Settings{Policy: PolicyArrivalCheck, WaitBoundSeconds: c.WaitBound, TimeoutHeader: "x-timeout-ms"})
		e.freedAt = append([]float64(nil), c.FreedAt...)
		for i := 0; i < c.Held; i++ {
			e.queue.push(&request{g: refGroup(true, 0), latest: c.Now + 25, urgency: math.Inf(1)})
		}
		r := c.Request.request()
		_, why := e.checkSimple(c.Now, r)
		wantWhy := ""
		if c.Reason != nil {
			wantWhy = map[string]string{"late": ReasonLate, "door": ReasonWait}[*c.Reason]
		}
		if why != wantWhy || (why == "") != c.Admitted {
			t.Fatalf("case %d: reason %q, want %q", ci, why, wantWhy)
		}
		if !close2(r.latest, c.Latest, tolerance) || !close2(r.slack, c.Slack, tolerance) {
			t.Fatalf("case %d: latest %v slack %v, want %v %v", ci, r.latest, r.slack, c.Latest, c.Slack)
		}
		if wantWhy != ReasonLate && !close2(r.predicted, orInf(c.PredictedWait), tolerance) {
			t.Fatalf("case %d: predicted wait %v, want %v", ci, r.predicted, orInf(c.PredictedWait))
		}
		if c.Admitted {
			admitted++
		}
	}
	if admitted == 0 || admitted == len(cases) {
		t.Errorf("the reference cases do not cover both results: %d of %d admitted", admitted, len(cases))
	}
}

func TestControllerReference(t *testing.T) {
	var cases []struct {
		Capacity               float64      `json:"capacity"`
		Allowance              float64      `json:"allowance"`
		LoweringWork           float64      `json:"lowering_work"`
		LowerAtOnce            bool         `json:"lower_at_once"`
		RaiseWithoutEmptyQueue bool         `json:"raise_without_empty_queue"`
		LowerAtOnceAt          *float64     `json:"lower_at_once_at"`
		Arrivals               [][2]float64 `json:"arrivals"`
		// QueueWait is the wait in the gateway queue at every step, 50 ms apart.
		QueueWait []float64 `json:"queue_wait"`
		// Checks hold, for every step with an event, the step after it, and every
		// tenth step: the step, the event, the reference wait, the area, the wait
		// bound, the unused capacity and the load.
		Checks [][]any `json:"checks"`
	}
	loadReference(t, "controller.json.gz", &cases)
	names := map[string]controllerEvent{"": noEvent, "to_floor": startedLowering, "to_horizon": raised}
	for ci, c := range cases {
		s := &Settings{Policy: PolicyHoldfast, WaitingAllowanceSeconds: c.Allowance, LoweringWorkSeconds: c.LoweringWork,
			LowerAtOnce: c.LowerAtOnce, RaiseWithoutEmptyQueue: c.RaiseWithoutEmptyQueue}
		if err := s.Complete(); err != nil {
			t.Fatal(err)
		}
		ctl := newController(s, c.Capacity)
		next, check, events := 0, 0, 0
		for k, queueWait := range c.QueueWait {
			now := float64(k) * 0.05
			for next < len(c.Arrivals) && c.Arrivals[next][0] <= now {
				ctl.arrive(c.Arrivals[next][0], c.Arrivals[next][1])
				next++
			}
			ev := ctl.step(now, queueWait)
			if c.LowerAtOnceAt != nil && now == *c.LowerAtOnceAt {
				if !ctl.lowering || ctl.atOnce {
					t.Fatalf("case %d: at %v s the controller is not lowering gradually", ci, now)
				}
				ctl.atOnce, ctl.bound = true, ctl.low
			}
			if check >= len(c.Checks) || int(c.Checks[check][0].(float64)) != k {
				if ev != noEvent {
					t.Fatalf("case %d: at %v s event %q, want none", ci, now, ev)
				}
				continue
			}
			want := c.Checks[check]
			check++
			if ev != names[want[1].(string)] {
				t.Fatalf("case %d: at %v s event %q, want %q", ci, now, ev, want[1])
			}
			if ev != noEvent {
				events++
			}
			got := [5]float64{ctl.refWait, ctl.area, ctl.waitBound(), ctl.unused, ctl.load(now)}
			for i, name := range [5]string{"reference wait", "area", "wait bound", "unused capacity", "load"} {
				if !close2(got[i], want[2+i].(float64), 1e-8) {
					t.Fatalf("case %d: at %v s %s = %v, want %v", ci, now, name, got[i], want[2+i])
				}
			}
		}
		if events == 0 || check != len(c.Checks) {
			t.Errorf("case %d: %d events, %d of %d checks", ci, events, check, len(c.Checks))
		}
	}
}

// A scenario is a whole pool on a list of arrivals. Every arrival carries what
// its client and its replica will do: when the client gives up, how long the
// request occupies its slot, and when the first token arrives.
type scenarioArrival struct {
	T            float64 `json:"t"`
	Stream       bool    `json:"stream"`
	PromptTokens int     `json:"prompt_tokens"`
	Attempt      int     `json:"attempt"`
	Timeout      float64 `json:"timeout"`
	Stated       bool    `json:"stated"`
	GivesUp      float64 `json:"gives_up"`
	Service      float64 `json:"service"`
	First        float64 `json:"first"`
}

type scenarioResult struct {
	Outcome       *string  `json:"outcome"`
	Reason        *string  `json:"reason"`
	Replica       *int     `json:"replica"`
	Sent          *float64 `json:"sent"`
	Left          *float64 `json:"left"`
	Latest        *float64 `json:"latest"`
	PredictedWait *float64 `json:"predicted_wait"`
	Steps         int      `json:"steps"`
}

type scenario struct {
	Name     string               `json:"name"`
	Replicas int                  `json:"replicas"`
	Slots    int                  `json:"slots"`
	Capacity float64              `json:"capacity"`
	Rate     float64              `json:"rate"`
	Window   float64              `json:"window"`
	Horizon  float64              `json:"horizon"`
	Work     map[string]float64   `json:"work"`
	Measured map[string][]float64 `json:"measured"`
	Arrivals []scenarioArrival    `json:"arrivals"`
	Results  []scenarioResult     `json:"results"`
	Events   [][]any              `json:"events"`
}

// scenarioSettings are the settings under which each scenario was computed.
var scenarioSettings = map[string]Settings{
	"holdfast_two_overloads":         {Policy: PolicyHoldfast, TimeoutHeader: "x-timeout-ms"},
	"holdfast_stated_timeouts":       {Policy: PolicyHoldfast, TimeoutHeader: "x-timeout-ms"},
	"holdfast_unstated_urgent":       {Policy: PolicyHoldfast, TimeoutHeader: "x-timeout-ms"},
	"holdfast_retries_no_rate_limit": {Policy: PolicyHoldfast, TimeoutHeader: "x-timeout-ms"},
	"holdfast_mixed":                 {Policy: PolicyHoldfast, TimeoutHeader: "x-timeout-ms"},
	"arrival_check_30":               {Policy: PolicyArrivalCheck, WaitBoundSeconds: 30},
	"arrival_check_2":                {Policy: PolicyArrivalCheck, WaitBoundSeconds: 2},
	"arrival_check_30_stated":        {Policy: PolicyArrivalCheck, WaitBoundSeconds: 30, TimeoutHeader: "x-timeout-ms"},
	"hold_all":                       {Policy: PolicyHoldAll, WaitBoundSeconds: 30},
	"queue_length_cap":               {Policy: PolicyQueueLengthCap, WaitBoundSeconds: 30, MaxHeldRequests: 220},
	"controlled_delay":               {Policy: PolicyControlledDelay},
	"deadline_order":                 {Policy: PolicyDeadlineOrder, WaitBoundSeconds: 30, TimeoutHeader: "x-timeout-ms"},
	"deadline_order_reject_late":     {Policy: PolicyDeadlineOrder, WaitBoundSeconds: 30, TimeoutHeader: "x-timeout-ms", RejectLate: true},
}

var scenarioReasons = map[string]string{"door": ReasonWait, "late": ReasonLate, "full": ReasonFull, "ttl": ReasonWaitBound,
	"deadline": ReasonTimeout, "infeasible": ReasonLate}

type scenarioEvent struct {
	at   float64
	seq  int
	kind int
	i    int
}

const (
	evArrive = iota
	evSweep
	evFirst
	evEnd
	evGiveUp
)

// eventHeap orders events by time and, at equal times, by when they were scheduled.
type eventHeap []scenarioEvent

func (h *eventHeap) push(e scenarioEvent) {
	*h = append(*h, e)
	for i := len(*h) - 1; i > 0; {
		p := (i - 1) / 2
		if !(*h)[i].before((*h)[p]) {
			break
		}
		(*h)[i], (*h)[p] = (*h)[p], (*h)[i]
		i = p
	}
}

func (h *eventHeap) pop() scenarioEvent {
	old := *h
	top := old[0]
	n := len(old) - 1
	old[0] = old[n]
	*h = old[:n]
	for i := 0; ; {
		l, r, m := 2*i+1, 2*i+2, i
		if l < n && (*h)[l].before((*h)[m]) {
			m = l
		}
		if r < n && (*h)[r].before((*h)[m]) {
			m = r
		}
		if m == i {
			break
		}
		(*h)[i], (*h)[m] = (*h)[m], (*h)[i]
		i = m
	}
	return top
}

func (e scenarioEvent) before(o scenarioEvent) bool {
	if e.at != o.at {
		return e.at < o.at
	}
	return e.seq < o.seq
}

// runScenario runs the arrivals of a scenario through an engine and returns
// what happened to each arrival and what the controller did.
func runScenario(t testing.TB, sc *scenario, s Settings) ([]scenarioResult, [][2]any, *engine) {
	t.Helper()
	s.Capacity, s.SlotTimeWindowSeconds = sc.Capacity, sc.Window
	if s.Policy == PolicyHoldfast {
		s.LoweringWorkSeconds = 1 / 0.3333
	}
	if err := s.Complete(); err != nil {
		t.Fatal(err)
	}
	e := newEngine(&s, &Measurement{Work: sc.Work, SlotTimes: sc.Measured}, nil, 1)
	e.firstOfEquals = true
	limit, window := LimitWindow(sc.Rate)
	e.configure(Limits{Replicas: replicaKeys(sc.Replicas), Slots: sc.Slots, RateLimit: limit, RateWindowSeconds: window, Rate: sc.Rate})

	var events eventHeap
	seq := 0
	push := func(at float64, kind, i int) {
		seq++
		events.push(scenarioEvent{at, seq, kind, i})
	}
	for i, a := range sc.Arrivals {
		push(a.T, evArrive, i)
	}
	// The pool sweeps every 50 ms until the end of the scenario.
	for k := 1; float64(k)*0.05 <= sc.Horizon; k++ {
		push(float64(k)*0.05, evSweep, -1)
	}

	reqs := make([]*request, len(sc.Arrivals))
	results := make([]scenarioResult, len(sc.Arrivals))
	var changes [][2]any
	str := func(v string) *string { return &v }
	num := func(v float64) *float64 { return &v }
	settle := func(now float64) {
		granted, rejected := e.drain()
		for _, r := range granted {
			i := r.attempt
			e.sent(now, r)
			idx, _ := strconv.Atoi(strings.TrimPrefix(r.replica.key, "replica-"))
			results[i].Replica, results[i].Sent = &idx, num(now)
			if r.stream {
				push(now+sc.Arrivals[i].First, evFirst, i)
			}
			push(now+sc.Arrivals[i].Service, evEnd, i)
		}
		for _, r := range rejected {
			i := r.attempt
			results[i].Outcome, results[i].Reason, results[i].Left = str(OutcomeExpired), str(r.reason), num(now)
			reqs[i] = nil
		}
	}
	counts := map[string]int{}
	for len(events) > 0 {
		ev := events.pop()
		now, i := ev.at, ev.i
		switch ev.kind {
		case evArrive:
			a := sc.Arrivals[i]
			// attempt carries the index of the arrival; first tells the engine
			// whether it is a first attempt.
			r := &request{id: "q" + strconv.Itoa(i), attempt: i, first: a.Attempt == 0, stream: a.Stream, promptTokens: a.PromptTokens}
			switch {
			case a.Stated && s.TimeoutHeader != "":
				r.timeout, r.stated = a.Timeout, true
			case a.Stream:
				r.timeout = s.StreamTimeoutSeconds
			default:
				r.timeout = s.NonStreamTimeoutSeconds
			}
			held := e.arrive(now, r)
			if r.latest != 0 {
				results[i].Latest, results[i].PredictedWait, results[i].Steps = num(r.latest-now), num(r.predicted), r.steps
			}
			if !held {
				results[i].Outcome, results[i].Reason, results[i].Left = str(OutcomeRejected), str(r.reason), num(now)
				break
			}
			reqs[i] = r
			push(now+a.GivesUp, evGiveUp, i)
			e.pump(now)
			settle(now)
		case evSweep:
			e.sweep(now)
			settle(now)
		case evFirst:
			if r := reqs[i]; r != nil && r.state == stateRunning {
				e.firstTokenAt(now, r)
			}
		case evEnd:
			if r := reqs[i]; r != nil && r.state == stateRunning {
				e.finish(now, r, OutcomeOK)
				results[i].Outcome, results[i].Left = str(OutcomeOK), num(now)
				reqs[i] = nil
				e.pump(now)
				settle(now)
			}
		case evGiveUp:
			r := reqs[i]
			if r == nil {
				break
			}
			if r.state == stateHeld {
				e.cancel(now, r)
				results[i].Outcome, results[i].Left = str(OutcomeGaveUpHeld), num(now)
			} else if r.state == stateRunning && (!r.hasFirst || !r.stream) {
				e.finish(now, r, OutcomeGaveUpRunning)
				results[i].Outcome, results[i].Left = str(OutcomeGaveUpRunning), num(now)
			} else {
				break
			}
			reqs[i] = nil
			e.pump(now)
			settle(now)
		}
		for _, name := range []string{"lower", "raise", "lower_at_once"} {
			if e.counts[name] != counts[name] {
				counts[name] = e.counts[name]
				changes = append(changes, [2]any{name, now})
			}
		}
	}
	return results, changes, e
}

func TestScenarioReference(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("testdata", "scenarios", "*.json.gz"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no scenarios: %v", err)
	}
	for _, file := range files {
		var sc scenario
		loadReference(t, filepath.Join("scenarios", filepath.Base(file)), &sc)
		s, ok := scenarioSettings[sc.Name]
		if !ok {
			t.Errorf("no settings for scenario %s", sc.Name)
			continue
		}
		t.Run(sc.Name, func(t *testing.T) {
			results, changes, _ := runScenario(t, &sc, s)
			outcomes := map[string]int{}
			for i, want := range sc.Results {
				got := results[i]
				describe := func() string {
					return fmt.Sprintf("arrival %d at %.3f s: got %s, want %s", i, sc.Arrivals[i].T, describeResult(got), describeResult(want))
				}
				if want.Outcome == nil || got.Outcome == nil {
					t.Fatalf("%s (an arrival without an outcome)", describe())
				}
				outcomes[*got.Outcome]++
				if *got.Outcome != *want.Outcome {
					t.Fatal(describe())
				}
				if want.Reason != nil && (got.Reason == nil || *got.Reason != scenarioReasons[*want.Reason]) {
					t.Fatal(describe())
				}
				if (want.Replica == nil) != (got.Replica == nil) || want.Replica != nil && (*want.Replica != *got.Replica || !sameTime(*want.Sent, *got.Sent)) {
					t.Fatal(describe())
				}
				if !sameTime(*want.Left, *got.Left) {
					t.Fatal(describe())
				}
				if want.Latest != nil {
					if got.Latest == nil || !sameTime(*got.Latest, *want.Latest) || got.Steps != want.Steps {
						t.Fatal(describe())
					}
					if !(want.Reason != nil && *want.Reason == "late") && !close2(orInf(got.PredictedWait), orInf(want.PredictedWait), 2e-6) {
						t.Fatal(describe())
					}
				}
			}
			if len(changes) != len(sc.Events) {
				t.Fatalf("controller: %v, want %v", changes, sc.Events)
			}
			for k, want := range sc.Events {
				if changes[k][0] != want[0] || !sameTime(changes[k][1].(float64), want[1].(float64)) {
					t.Fatalf("controller: %v, want %v", changes, sc.Events)
				}
			}
			t.Logf("%d arrivals: %v; controller: %v", len(results), outcomes, changes)
		})
	}
}

// sameTime compares a time with one that a reference file stores to six decimals.
func sameTime(a, b float64) bool { return math.Abs(a-b) < 2e-6 }

func describeResult(r scenarioResult) string {
	p := func(v *float64) string {
		if v == nil {
			return "-"
		}
		return strconv.FormatFloat(*v, 'f', 6, 64)
	}
	s := "outcome "
	if r.Outcome != nil {
		s += *r.Outcome
	} else {
		s += "-"
	}
	if r.Reason != nil {
		s += " (" + *r.Reason + ")"
	}
	if r.Replica != nil {
		s += " replica " + strconv.Itoa(*r.Replica)
	}
	return s + " sent " + p(r.Sent) + " left " + p(r.Left) + " latest " + p(r.Latest) + " predicted wait " + p(r.PredictedWait) + " steps " + strconv.Itoa(r.Steps)
}
