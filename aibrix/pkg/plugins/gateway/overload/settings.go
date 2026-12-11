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
	"fmt"
	"math"
	"os"
)

// The policies that a pool can run. A model without the "overload" setting is
// not handled by this package and keeps the gateway's own behavior.
const (
	// PolicyHoldfast is the arrival check of Holdfast with the wait-bound controller.
	PolicyHoldfast = "holdfast"
	// PolicyArrivalCheck is the simple arrival check with a fixed wait bound and
	// first-in-first-out order.
	PolicyArrivalCheck = "arrival-check"
	// PolicyControlledDelay gives a new request the high wait bound if the gateway
	// queue was empty at some time within the last high-wait-bound seconds, and the
	// low wait bound otherwise. Once a queue forms, the newest request is dispatched
	// first.
	PolicyControlledDelay = "controlled-delay"
	// PolicyHoldAll holds every request in first-in-first-out order and rejects a
	// request once it has waited as long as the wait bound.
	PolicyHoldAll = "hold-all"
	// PolicyQueueLengthCap is hold-all with a cap on the number of held requests:
	// a request that arrives while that many are held is rejected at once.
	PolicyQueueLengthCap = "queue-length-cap"
	// PolicyDeadlineOrder holds every request and dispatches the request with the
	// earliest deadline first.
	PolicyDeadlineOrder = "deadline-order"
	// PolicyRejectWithHint keeps the gateway's own rejection at the two limits and
	// adds a retry hint to each rejection.
	PolicyRejectWithHint = "reject-with-hint"
)

// The two ways to predict the wait of a request in the gateway queue.
const (
	// EstimateForecast predicts when every held request will be dispatched.
	EstimateForecast = "forecast"
	// EstimateSimple divides the position of a request at the end of the gateway
	// queue by the rate at which slots were freed recently.
	EstimateSimple = "simple"
)

// The orders of the gateway queue under the policy "holdfast".
const (
	// OrderUrgency places a request whose client stated a timeout ahead of less
	// urgent ones, as far as every request behind it keeps its latest dispatch time.
	OrderUrgency = "urgency"
	// OrderFIFO keeps the gateway queue in first-in-first-out order.
	OrderFIFO = "fifo"
)

// The two moments at which the rate limit can be enforced for a held request.
const (
	RateLimitOnDispatch = "dispatch"
	RateLimitOnArrival  = "arrival"
)

// Defaults of the settings.
const (
	DefaultHighWaitBoundSeconds    = 30.0
	DefaultLowWaitBoundSeconds     = 2.0
	DefaultWaitingAllowanceSeconds = 60.0
	DefaultStreamTimeoutSeconds    = 60.0
	DefaultNonStreamTimeoutSeconds = 120.0
	DefaultLoadWindowSeconds       = 5.0
	DefaultLoweringWorkSeconds     = 3.0
	DefaultGiveUpShare             = 0.1
	DefaultRaiseRequests           = 45.0
	DefaultAttemptHeader           = "x-stainless-retry-count"
	DefaultSlotTimeWindowSeconds   = 90.0
	DefaultQuantile                = 0.75
	DefaultMarginSeconds           = 1.0
)

// Settings are the settings of one pool. They are the value of the field
// "overload" in a profile of the model's config (annotation
// model.aibrix.ai/config), beside requestsInflight and
// requestsPerSecondPerReplica. Only Policy is required.
type Settings struct {
	// Policy is one of the Policy constants.
	Policy string `json:"policy"`

	// HighWaitBoundSeconds and LowWaitBoundSeconds are the two ends between which
	// the controller of Holdfast sets the wait bound, and the two wait bounds of
	// controlled-delay. A held request is rejected once it has waited as long as
	// the high wait bound.
	HighWaitBoundSeconds float64 `json:"highWaitBoundSeconds,omitempty"`
	LowWaitBoundSeconds  float64 `json:"lowWaitBoundSeconds,omitempty"`
	// WaitBoundSeconds is the fixed wait bound of arrival-check, hold-all,
	// queue-length-cap and deadline-order. The arrival check admits a request
	// whose predicted wait fits it; the other three hold a request until they
	// reject it for having waited that long. A request that the arrival check
	// admitted waits at most HighWaitBoundSeconds, because an actual wait can
	// exceed a predicted one. Default: HighWaitBoundSeconds.
	WaitBoundSeconds float64 `json:"waitBoundSeconds,omitempty"`
	// WaitingAllowanceSeconds is the waiting that an overload may cause before
	// the controller starts to lower the wait bound.
	WaitingAllowanceSeconds float64 `json:"waitingAllowanceSeconds,omitempty"`

	// StreamTimeoutSeconds and NonStreamTimeoutSeconds are the timeouts that the
	// gateway assumes for a client that states none: for the first token of a
	// streaming request and for the complete response of a non-streaming one.
	StreamTimeoutSeconds    float64 `json:"streamTimeoutSeconds,omitempty"`
	NonStreamTimeoutSeconds float64 `json:"nonStreamTimeoutSeconds,omitempty"`
	// AttemptHeader names the request header that carries the retry counter of
	// an attempt (0 or absent for a first attempt).
	AttemptHeader string `json:"attemptHeader,omitempty"`
	// TimeoutHeader names the request header in which a client states the time
	// left before its timeout, in milliseconds. Without it, no client can state
	// a timeout.
	TimeoutHeader string `json:"timeoutHeader,omitempty"`
	// RequestIDHeader names the request header that identifies a request across
	// its attempts. The policy reject-with-hint needs it, and the request log
	// records it.
	RequestIDHeader string `json:"requestIDHeader,omitempty"`

	// Capacity is the number of requests that the pool completes per second when
	// every slot is occupied. Default: the rate limit before it is rounded down
	// (requestsPerSecondPerReplica times the number of replicas).
	Capacity float64 `json:"capacity,omitempty"`
	// CapacityFactor scales the capacity that the controller uses. Default: 1.
	CapacityFactor float64 `json:"capacityFactor,omitempty"`
	// MeasurementFile is a file with the work and the slot times of each group of
	// similar requests, measured in advance in a full pool (see Measurement).
	MeasurementFile string `json:"measurementFile,omitempty"`
	// SlotTimeWindowSeconds is the time over which the pool learns slot times from
	// the requests that it dispatched.
	SlotTimeWindowSeconds float64 `json:"slotTimeWindowSeconds,omitempty"`

	// LoadWindowSeconds is the time over which the controller measures the load.
	LoadWindowSeconds float64 `json:"loadWindowSeconds,omitempty"`
	// LoweringWorkSeconds is the arriving work, in seconds of the pool's capacity,
	// for which the controller lowers the wait bound by one second.
	LoweringWorkSeconds float64 `json:"loweringWorkSeconds,omitempty"`
	// GiveUpShare is the share of the attempts that left the gateway queue because
	// their clients gave up at which the controller sets the wait bound to the low
	// wait bound at once.
	GiveUpShare float64 `json:"giveUpShare,omitempty"`
	// RaiseRequests sets the threshold for raising the wait bound in a pool with a
	// small capacity: the threshold is the larger of the low wait bound and
	// RaiseRequests divided by the capacity.
	RaiseRequests float64 `json:"raiseRequests,omitempty"`

	// Estimate is one of the Estimate constants. Default: forecast for holdfast,
	// simple for arrival-check.
	Estimate string `json:"estimate,omitempty"`
	// Order is one of the Order constants. Default: urgency.
	Order string `json:"order,omitempty"`
	// RateLimitOn is one of the RateLimitOn constants. Default: dispatch.
	RateLimitOn string `json:"rateLimitOn,omitempty"`

	// FixedWaitBoundSeconds, when positive, switches the controller off: the
	// arrival check of Holdfast then applies this wait bound to every request.
	FixedWaitBoundSeconds float64 `json:"fixedWaitBoundSeconds,omitempty"`
	// LowerAfterSeconds, when positive, makes the controller start to lower the
	// wait bound once the reference wait has exceeded the low wait bound for this
	// long, in place of the waiting counter.
	LowerAfterSeconds float64 `json:"lowerAfterSeconds,omitempty"`
	// LowerAtOnce makes the controller set the wait bound to the low wait bound in
	// one step when it starts to lower it.
	LowerAtOnce bool `json:"lowerAtOnce,omitempty"`
	// DisableGiveUpRule switches off the rule for clients that give up while their
	// requests are held.
	DisableGiveUpRule bool `json:"disableGiveUpRule,omitempty"`
	// RaiseWithoutEmptyQueue makes the controller raise the wait bound as soon as
	// the arriving requests have left enough capacity unused, whatever waiting is
	// left in the gateway queue.
	RaiseWithoutEmptyQueue bool `json:"raiseWithoutEmptyQueue,omitempty"`

	// MaxHeldRequests is the queue-length cap: the number of requests that a
	// policy holds at once, above which an arriving request is rejected at
	// once. queue-length-cap requires it; any other policy that holds requests
	// takes it as a second bound beside its wait bound.
	MaxHeldRequests int `json:"maxHeldRequests,omitempty"`
	// RejectLate makes deadline-order reject a held request once its predicted
	// replica response time exceeds the time left before its client's timeout.
	RejectLate bool `json:"rejectLate,omitempty"`
	// NewestFirstAfterSeconds is the wait of the oldest held request after which
	// controlled-delay dispatches the newest request first. Default: 1.
	NewestFirstAfterSeconds float64 `json:"newestFirstAfterSeconds,omitempty"`
	// HintFactor scales the retry hint of reject-with-hint. Default: 1.
	HintFactor float64 `json:"hintFactor,omitempty"`

	// RequestLog and StateLog are files to which the pool writes one JSON object
	// per line: every attempt when it ends, and the state of the pool once per
	// second together with every change that the controller makes. Empty: no such
	// log.
	RequestLog string `json:"requestLog,omitempty"`
	StateLog   string `json:"stateLog,omitempty"`
}

// ParseSettings reads the value of the field "overload" of a config profile and
// fills in the defaults. It returns nil for an empty value.
func ParseSettings(raw json.RawMessage) (*Settings, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	s := &Settings{}
	if err := json.Unmarshal(raw, s); err != nil {
		return nil, fmt.Errorf("overload settings: %w", err)
	}
	if err := s.Complete(); err != nil {
		return nil, err
	}
	return s, nil
}

// Complete fills in the defaults and checks the values.
func (s *Settings) Complete() error {
	switch s.Policy {
	case PolicyHoldfast, PolicyArrivalCheck, PolicyControlledDelay, PolicyHoldAll,
		PolicyQueueLengthCap, PolicyDeadlineOrder, PolicyRejectWithHint:
	case "":
		return fmt.Errorf("overload settings: policy is required")
	default:
		return fmt.Errorf("overload settings: unknown policy %q", s.Policy)
	}
	setDefault(&s.HighWaitBoundSeconds, DefaultHighWaitBoundSeconds)
	setDefault(&s.LowWaitBoundSeconds, DefaultLowWaitBoundSeconds)
	setDefault(&s.WaitBoundSeconds, s.HighWaitBoundSeconds)
	setDefault(&s.WaitingAllowanceSeconds, DefaultWaitingAllowanceSeconds)
	setDefault(&s.StreamTimeoutSeconds, DefaultStreamTimeoutSeconds)
	setDefault(&s.NonStreamTimeoutSeconds, DefaultNonStreamTimeoutSeconds)
	setDefault(&s.CapacityFactor, 1)
	setDefault(&s.SlotTimeWindowSeconds, DefaultSlotTimeWindowSeconds)
	setDefault(&s.LoadWindowSeconds, DefaultLoadWindowSeconds)
	setDefault(&s.LoweringWorkSeconds, DefaultLoweringWorkSeconds)
	setDefault(&s.GiveUpShare, DefaultGiveUpShare)
	setDefault(&s.RaiseRequests, DefaultRaiseRequests)
	setDefault(&s.NewestFirstAfterSeconds, 1)
	setDefault(&s.HintFactor, 1)
	if s.AttemptHeader == "" {
		s.AttemptHeader = DefaultAttemptHeader
	}
	if s.Estimate == "" {
		s.Estimate = EstimateForecast
		if s.Policy == PolicyArrivalCheck {
			s.Estimate = EstimateSimple
		}
	}
	if s.Order == "" {
		s.Order = OrderUrgency
	}
	if s.RateLimitOn == "" {
		s.RateLimitOn = RateLimitOnDispatch
	}

	if s.Estimate != EstimateForecast && s.Estimate != EstimateSimple {
		return fmt.Errorf("overload settings: unknown estimate %q", s.Estimate)
	}
	if s.Order != OrderUrgency && s.Order != OrderFIFO {
		return fmt.Errorf("overload settings: unknown order %q", s.Order)
	}
	if s.RateLimitOn != RateLimitOnDispatch && s.RateLimitOn != RateLimitOnArrival {
		return fmt.Errorf("overload settings: unknown rateLimitOn %q", s.RateLimitOn)
	}
	if s.LowWaitBoundSeconds < 0 || s.HighWaitBoundSeconds <= s.LowWaitBoundSeconds {
		return fmt.Errorf("overload settings: need 0 <= lowWaitBoundSeconds < highWaitBoundSeconds")
	}
	for name, v := range map[string]float64{
		"waitBoundSeconds": s.WaitBoundSeconds, "waitingAllowanceSeconds": s.WaitingAllowanceSeconds,
		"streamTimeoutSeconds": s.StreamTimeoutSeconds, "nonStreamTimeoutSeconds": s.NonStreamTimeoutSeconds,
		"capacityFactor": s.CapacityFactor, "slotTimeWindowSeconds": s.SlotTimeWindowSeconds,
		"loadWindowSeconds": s.LoadWindowSeconds, "loweringWorkSeconds": s.LoweringWorkSeconds,
		"raiseRequests": s.RaiseRequests, "newestFirstAfterSeconds": s.NewestFirstAfterSeconds,
		"hintFactor": s.HintFactor,
	} {
		if !(v > 0) || math.IsInf(v, 0) {
			return fmt.Errorf("overload settings: %s must be positive", name)
		}
	}
	if s.Capacity < 0 || s.FixedWaitBoundSeconds < 0 || s.LowerAfterSeconds < 0 || s.MaxHeldRequests < 0 {
		return fmt.Errorf("overload settings: capacity, fixedWaitBoundSeconds, lowerAfterSeconds and maxHeldRequests must not be negative")
	}
	if !(s.GiveUpShare > 0 && s.GiveUpShare < 1) {
		return fmt.Errorf("overload settings: giveUpShare must lie between 0 and 1")
	}
	if s.Policy == PolicyQueueLengthCap && s.MaxHeldRequests == 0 {
		return fmt.Errorf("overload settings: queue-length-cap needs maxHeldRequests")
	}
	if s.Policy == PolicyDeadlineOrder && s.TimeoutHeader == "" {
		return fmt.Errorf("overload settings: deadline-order needs timeoutHeader")
	}
	if s.Policy == PolicyRejectWithHint && s.RequestIDHeader == "" {
		return fmt.Errorf("overload settings: reject-with-hint needs requestIDHeader")
	}
	return nil
}

func setDefault(v *float64, d float64) {
	if *v == 0 {
		*v = d
	}
}

// Holds reports whether the policy keeps a gateway queue. The only policy
// that does not is reject-with-hint.
func (s *Settings) Holds() bool {
	return s.Policy != PolicyRejectWithHint
}

// maxWaitBound is the longest wait bound that the policy can give a request.
func (s *Settings) maxWaitBound() float64 {
	switch s.Policy {
	case PolicyHoldfast:
		if s.FixedWaitBoundSeconds > 0 {
			return s.FixedWaitBoundSeconds
		}
		return s.HighWaitBoundSeconds
	case PolicyControlledDelay:
		return s.HighWaitBoundSeconds
	default:
		return s.WaitBoundSeconds
	}
}

// expirySeconds is the wait after which a held request is rejected.
func (s *Settings) expirySeconds() float64 {
	switch s.Policy {
	case PolicyHoldfast, PolicyControlledDelay, PolicyArrivalCheck:
		return s.HighWaitBoundSeconds
	default:
		return s.WaitBoundSeconds
	}
}

// Measurement holds what was measured in advance in a full pool, for each
// group of similar requests. A group is named by GroupName; the name "*"
// stands for all requests together.
type Measurement struct {
	// Work is the average slot time of the group divided by the average slot
	// time of all requests.
	Work map[string]float64 `json:"work,omitempty"`
	// SlotTimes are slot times of requests of the group, in seconds.
	SlotTimes map[string][]float64 `json:"slotTimes,omitempty"`
}

// LoadMeasurement reads a measurement file. An empty path gives an empty
// measurement: every request then has the work 1, and slot times come only
// from the requests that the pool dispatches.
func LoadMeasurement(path string) (*Measurement, error) {
	m := &Measurement{}
	if path == "" {
		return m, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("measurement file: %w", err)
	}
	if err := json.Unmarshal(b, m); err != nil {
		return nil, fmt.Errorf("measurement file %s: %w", path, err)
	}
	for name := range m.Work {
		if _, ok := parseGroupName(name); !ok && name != "*" {
			return nil, fmt.Errorf("measurement file %s: unknown group %q", path, name)
		}
	}
	for name := range m.SlotTimes {
		if _, ok := parseGroupName(name); !ok && name != "*" {
			return nil, fmt.Errorf("measurement file %s: unknown group %q", path, name)
		}
	}
	return m, nil
}

// work returns the work of a request of group g.
func (m *Measurement) work(g group) float64 {
	if m == nil || len(m.Work) == 0 {
		return 1
	}
	if w, ok := m.Work[g.String()]; ok {
		return w
	}
	if w, ok := m.Work["*"]; ok {
		return w
	}
	return 1
}
