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
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestSettingsDefaults(t *testing.T) {
	s, err := ParseSettings(json.RawMessage(`{"policy": "holdfast"}`))
	if err != nil {
		t.Fatal(err)
	}
	want := Settings{Policy: PolicyHoldfast, HighWaitBoundSeconds: 30, LowWaitBoundSeconds: 2, WaitBoundSeconds: 30,
		WaitingAllowanceSeconds: 60, StreamTimeoutSeconds: 60, NonStreamTimeoutSeconds: 120, AttemptHeader: "x-stainless-retry-count",
		CapacityFactor: 1, SlotTimeWindowSeconds: 90, LoadWindowSeconds: 5, LoweringWorkSeconds: 3, GiveUpShare: 0.1,
		RaiseRequests: 45, Estimate: EstimateForecast, Order: OrderUrgency, RateLimitOn: RateLimitOnDispatch,
		NewestFirstAfterSeconds: 1, HintFactor: 1}
	if *s != want {
		t.Errorf("defaults:\n got %+v\nwant %+v", *s, want)
	}
	if s, _ := ParseSettings(json.RawMessage(`{"policy": "arrival-check", "waitBoundSeconds": 2}`)); s.Estimate != EstimateSimple || s.WaitBoundSeconds != 2 {
		t.Errorf("arrival-check should use the simple estimate and keep its wait bound: %+v", s)
	}
	if s, err := ParseSettings(nil); s != nil || err != nil {
		t.Errorf("no setting: %v %v", s, err)
	}
}

func TestSettingsAreChecked(t *testing.T) {
	for _, raw := range []string{
		`{}`,
		`{"policy": "something"}`,
		`{"policy": "holdfast", "lowWaitBoundSeconds": 40}`,
		`{"policy": "holdfast", "giveUpShare": 1.5}`,
		`{"policy": "holdfast", "estimate": "guess"}`,
		`{"policy": "holdfast", "order": "random"}`,
		`{"policy": "holdfast", "rateLimitOn": "never"}`,
		`{"policy": "holdfast", "waitingAllowanceSeconds": -1}`,
		`{"policy": "queue-length-cap"}`,
		`{"policy": "deadline-order"}`,
		`{"policy": "reject-with-hint"}`,
		`{"policy": "holdfast"`,
	} {
		if s, err := ParseSettings(json.RawMessage(raw)); err == nil {
			t.Errorf("%s: no error, settings %+v", raw, s)
		}
	}
}

func TestGroups(t *testing.T) {
	for _, c := range []struct {
		stream bool
		tokens int
		name   string
	}{
		{true, 0, "stream:0"}, {true, 128, "stream:0"}, {true, 129, "stream:1"}, {false, 1024, "nonstream:3"},
		{false, 1025, "nonstream:4"}, {false, 8192, "nonstream:6"}, {false, 8193, "nonstream:7"}, {true, 100000, "stream:7"},
	} {
		g := groupOf(c.stream, c.tokens)
		if g.String() != c.name || GroupName(c.stream, c.tokens) != c.name {
			t.Errorf("group of stream=%v tokens=%d is %s, want %s", c.stream, c.tokens, g, c.name)
		}
		if back, ok := parseGroupName(c.name); !ok || back != g {
			t.Errorf("parseGroupName(%s) = %v %v", c.name, back, ok)
		}
	}
	for _, name := range []string{"", "stream", "stream:8", "stream:-1", "other:1", "*"} {
		if _, ok := parseGroupName(name); ok {
			t.Errorf("parseGroupName(%q) should fail", name)
		}
	}
}

func TestMeasurementFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "measurement.json")
	if err := os.WriteFile(path, []byte(`{"work": {"nonstream:7": 3.4, "*": 0.6}, "slotTimes": {"nonstream:7": [60, 90], "*": [2, 4]}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := LoadMeasurement(path)
	if err != nil {
		t.Fatal(err)
	}
	if w := m.work(groupOf(false, 9000)); w != 3.4 {
		t.Errorf("work of a long request = %v, want 3.4", w)
	}
	if w := m.work(groupOf(true, 100)); w != 0.6 {
		t.Errorf("work of another request = %v, want 0.6", w)
	}
	if w := (&Measurement{}).work(groupOf(true, 100)); w != 1 {
		t.Errorf("work without a measurement = %v, want 1", w)
	}
	f := newForecast(30, 90, m)
	if len(f.measured[groupOf(false, 9000)]) != 2 || len(f.measuredAll) != 2 {
		t.Errorf("the forecast did not take the measured slot times")
	}
	if err := os.WriteFile(path, []byte(`{"work": {"long": 3}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadMeasurement(path); err == nil {
		t.Errorf("an unknown group name should be an error")
	}
	if m, err := LoadMeasurement(""); err != nil || m == nil {
		t.Errorf("no file: %v %v", m, err)
	}
}

func TestQueueKeepsItsArraysInStep(t *testing.T) {
	var q queue
	mk := func(id string, g group, latest float64) *request {
		return &request{id: id, g: g, latest: latest, urgency: latest + 1}
	}
	a, b, c, d := mk("a", 1, 10), mk("b", 2, 20), mk("c", 3, 30), mk("d", 4, 40)
	q.push(a)
	q.push(c)
	q.insert(1, b)
	q.insert(0, d)
	check := func(want ...*request) {
		t.Helper()
		if q.len() != len(want) {
			t.Fatalf("length %d, want %d", q.len(), len(want))
		}
		for i, r := range want {
			if q.reqs[i] != r || q.groups[i] != r.g || q.latest[i] != r.latest || q.urgency[i] != r.urgency {
				t.Fatalf("position %d holds %s (group %d, latest %v), want %s", i, q.reqs[i].id, q.groups[i], q.latest[i], r.id)
			}
		}
	}
	check(d, a, b, c)
	if !q.remove(b) || q.remove(b) {
		t.Fatalf("remove should succeed once")
	}
	check(d, a, c)
	if got := q.removeAt(0); got != d {
		t.Fatalf("removeAt(0) = %s", got.id)
	}
	check(a, c)
	q.push(b)
	if got := q.removeAt(2); got != b {
		t.Fatalf("removeAt(2) = %s", got.id)
	}
	check(a, c)
}

func TestRateWindow(t *testing.T) {
	var w rateWindow
	w.set(2, 1)
	if ok, opened := w.take(10.0); !ok || !opened {
		t.Fatalf("the first request opens a window")
	}
	if ok, opened := w.take(10.4); !ok || opened {
		t.Fatalf("the second request fits the window")
	}
	if w.room(10.9) {
		t.Fatalf("the window is used up")
	}
	if ok, _ := w.take(10.9); ok {
		t.Fatalf("a third request does not fit")
	}
	if end, hasEnd, allowed := w.left(10.5); !hasEnd || math.Abs(end-0.5) > 1e-12 || allowed != 0 {
		t.Fatalf("left = %v %v %v", end, hasEnd, allowed)
	}
	w.refund(10.95)
	if !w.room(10.95) {
		t.Fatalf("a refund makes room")
	}
	// The window ended at 11.0. The next request, at 11.7, opens the next window,
	// which lasts until 12.7.
	if !w.room(11.2) {
		t.Fatalf("an ended window has room")
	}
	if ok, opened := w.take(11.7); !ok || !opened || w.end != 12.7 {
		t.Fatalf("the next window should begin with the first request after the last one ended: end %v", w.end)
	}
	var none rateWindow
	if ok, _ := none.take(0); !ok || !none.room(0) {
		t.Fatalf("without a limit every request fits")
	}
}

func lowering(t *testing.T, mutate func(*Settings)) *controller {
	t.Helper()
	s := &Settings{Policy: PolicyHoldfast}
	if mutate != nil {
		mutate(s)
	}
	if err := s.Complete(); err != nil {
		t.Fatal(err)
	}
	c := newController(s, 10)
	// Twice the capacity until the controller starts to lower the wait bound.
	for k := 0; k < 100000; k++ {
		now := float64(k) * 0.05
		c.arrive(now, 1)
		if c.step(now, 0) == startedLowering {
			return c
		}
	}
	t.Fatal("the controller never started to lower the wait bound")
	return nil
}

func TestGiveUpRule(t *testing.T) {
	// The capacity is 10 requests per second and the share a tenth.
	for _, c := range []struct {
		gaveUp, dispatched int
		want               bool
	}{
		{9, 0, false},    // fewer than the pool serves in one second
		{10, 0, true},    // as many as it serves in one second
		{10, 90, true},   // exactly a tenth of both
		{10, 91, false},  // less than a tenth
		{15, 200, false}, // more than one second's worth, but less than a tenth
		{30, 200, true},
	} {
		ctl := lowering(t, nil)
		if got := ctl.giveUp(c.gaveUp, c.dispatched, 0.1); got != c.want {
			t.Errorf("giveUp(%d, %d) = %v, want %v", c.gaveUp, c.dispatched, got, c.want)
		}
		if c.want && ctl.waitBound() != 2 {
			t.Errorf("the wait bound should be the low wait bound at once, is %v", ctl.waitBound())
		}
	}
	ctl := lowering(t, nil)
	if !ctl.giveUp(50, 0, 0.1) || ctl.giveUp(50, 0, 0.1) {
		t.Errorf("the rule applies once in a lowering")
	}
	s := &Settings{Policy: PolicyHoldfast}
	_ = s.Complete()
	if newController(s, 10).giveUp(50, 0, 0.1) {
		t.Errorf("the rule does not apply while the wait bound is high")
	}
}

func TestLoweringVariants(t *testing.T) {
	gradual := lowering(t, nil)
	if gradual.waitBound() != 30 {
		t.Errorf("the wait bound should start to fall from the high wait bound, is %v", gradual.waitBound())
	}
	// 30 requests arrive: three seconds of work at a capacity of 10, so the
	// wait bound falls by one second.
	for i := 0; i < 30; i++ {
		gradual.arrive(gradual.last, 1)
	}
	gradual.step(gradual.last+0.05, 0)
	if math.Abs(gradual.waitBound()-29) > 1e-9 {
		t.Errorf("after three seconds of work the wait bound is %v, want 29", gradual.waitBound())
	}

	atOnce := lowering(t, func(s *Settings) { s.LowerAtOnce = true })
	if atOnce.waitBound() != 2 {
		t.Errorf("lowerAtOnce: the wait bound is %v, want 2", atOnce.waitBound())
	}

	// With the allowance out of reach, only the time since the reference wait
	// exceeded the low wait bound starts the lowering.
	timed := lowering(t, func(s *Settings) { s.LowerAfterSeconds = 20; s.WaitingAllowanceSeconds = 1e9 })
	if d := timed.since - timed.aboveSince; math.Abs(d-20) > 0.051 {
		t.Errorf("lowerAfterSeconds: lowering started %v s after the reference wait exceeded the low wait bound, want 20", d)
	}
	counted := lowering(t, nil)
	if math.Abs(counted.waitingCounter()-60) > 1 {
		t.Errorf("the lowering should start when the waiting counter reaches the allowance of 60 s, counter %v", counted.waitingCounter())
	}
}

func newTestEngine(t *testing.T, s Settings, l Limits) *engine {
	t.Helper()
	if err := s.Complete(); err != nil {
		t.Fatal(err)
	}
	e := newEngine(&s, &Measurement{}, nil, 1)
	e.firstOfEquals = true
	e.configure(l)
	return e
}

func TestFixedWaitBoundSwitchesTheControllerOff(t *testing.T) {
	e := newTestEngine(t, Settings{Policy: PolicyHoldfast, FixedWaitBoundSeconds: 2}, Limits{Replicas: []string{"a"}, Slots: 1, RateLimit: 5, RateWindowSeconds: 1, Rate: 5})
	if e.ctl != nil || e.arrivalBound() != 2 {
		t.Fatalf("controller %v, wait bound %v", e.ctl, e.arrivalBound())
	}
	for k := 0; k < 200; k++ {
		e.sweep(float64(k) * 0.05)
	}
	if e.arrivalBound() != 2 {
		t.Errorf("the wait bound changed to %v", e.arrivalBound())
	}
}

func TestRateLimitOnArrival(t *testing.T) {
	e := newTestEngine(t, Settings{Policy: PolicyHoldAll, RateLimitOn: RateLimitOnArrival}, Limits{Replicas: []string{"a"}, Slots: 1, RateLimit: 2, RateWindowSeconds: 1, Rate: 2})
	if e.gate {
		t.Fatalf("the rate limit must not be enforced on dispatch")
	}
	mk := func() *request { return &request{stream: true, timeout: 60, first: true} }
	first, second, third := mk(), mk(), mk()
	if !e.arrive(0.0, first) || !e.arrive(0.1, second) {
		t.Fatalf("two requests fit the window")
	}
	if e.arrive(0.2, third) || third.reason != ReasonRate {
		t.Fatalf("the third request should be rejected for the rate limit, reason %q", third.reason)
	}
	denied := mk()
	denied.rateDenied = true
	if e.arrive(1.5, denied) || denied.reason != ReasonRate {
		t.Fatalf("a request that the gateway's rate limiter denied should be rejected")
	}
	e.pump(1.5)
	granted, _ := e.drain()
	if len(granted) != 1 || granted[0] != first || granted[0].rateCounted {
		t.Fatalf("the first request should be dispatched without another count: %v", granted)
	}
}

func TestQueueLengthCap(t *testing.T) {
	e := newTestEngine(t, Settings{Policy: PolicyQueueLengthCap, MaxHeldRequests: 2}, Limits{Replicas: []string{"a"}, Slots: 1, Rate: 1})
	e.s.Capacity = 1
	mk := func() *request { return &request{stream: true, timeout: 60, first: true} }
	running := mk()
	e.arrive(0, running)
	e.pump(0)
	if g, _ := e.drain(); len(g) != 1 {
		t.Fatalf("the first request should be dispatched")
	}
	if !e.arrive(0.1, mk()) || !e.arrive(0.2, mk()) {
		t.Fatalf("two requests can be held")
	}
	last := mk()
	if e.arrive(0.3, last) || last.reason != ReasonFull {
		t.Fatalf("a request that arrives at the cap should be rejected at once, reason %q", last.reason)
	}
}

func TestHintTracker(t *testing.T) {
	h := newHintTracker()
	if ms := h.rejected("a", 0, 10, 1, 0.5); ms != 1000 {
		t.Errorf("one waiting request: %d ms, want 1000", ms)
	}
	for i := 0; i < 39; i++ {
		h.rejected("other-"+strconv.Itoa(i), 1, 10, 1, 0.5)
	}
	// 40 requests wait and the pool serves 10 per second.
	if ms := h.rejected("a", 2, 10, 1, 0.0); ms != 3200 {
		t.Errorf("forty waiting requests, lowest factor: %d ms, want 3200", ms)
	}
	if ms := h.rejected("a", 2, 10, 2, 0.5); ms != 8000 {
		t.Errorf("hint factor 2: %d ms, want 8000", ms)
	}
	// A retry of an earlier request refreshes only that request, and must not
	// keep older entries behind it in order once they pass two minutes.
	h.rejected("a", 110, 10, 1, 0.5)
	if ms := h.rejected("z", 125, 10, 1, 0.5); ms != 1000 || len(h.at) != 2 {
		t.Errorf("after two minutes with one retried request: %d ms and %d waiting, want 1000 and 2", ms, len(h.at))
	}
	if ms := h.rejected("z", 235, 10, 1, 0.5); ms != 1000 || len(h.at) != 1 {
		t.Errorf("after two more minutes: %d ms and %d waiting, want 1000 and 1", ms, len(h.at))
	}
}
