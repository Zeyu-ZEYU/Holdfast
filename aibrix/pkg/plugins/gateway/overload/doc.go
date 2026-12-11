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

// Package overload implements overload control in the gateway. It decides what
// happens to a request that cannot be dispatched as soon as it arrives: the
// gateway holds it in the gateway queue or rejects it, and a held request may
// wait for a bounded time.
//
// # Terms
//
// A pool is the set of replicas that serve one model. The operator configures
// two limits for a pool in the model's config profile: the concurrency limit
// (requestsInflight, requests that run on one replica at a time) and the rate
// limit (requestsPerSecondPerReplica, requests dispatched per second). A
// dispatched request occupies one slot of its replica until it ends.
//
// The wait bound is the longest time for which a policy lets a request wait in
// the gateway queue. A request is served if its client receives the first token
// of a streaming response, or the complete response of a non-streaming one,
// before the client's timeout.
//
// # Holdfast
//
// The policy "holdfast" adds two mechanisms to the gateway queue.
//
// The arrival check (arrival.go, forecast.go) runs as soon as a request
// arrives. It predicts when every held request will be dispatched, from the
// free slots, from how long the running requests have already occupied their
// slots, and from the rate limit. It holds the arriving request only if its
// predicted wait fits the wait bound and leaves time for the replica to respond
// before the client's timeout. When clients state their timeouts, a request
// whose client gives up sooner waits ahead of others, as long as every request
// behind it is still predicted to be dispatched in time.
//
// The wait-bound controller (controller.go) sets the wait bound that the
// arrival check applies. The wait bound is high when an overload begins. The
// controller lowers it once the overload has caused a set amount of waiting,
// and raises it again once the overload has ended and little waiting is left
// in the gateway queue.
//
// Both limits are enforced when a request leaves the gateway queue (pool.go):
// a held request is dispatched to a replica with the fewest running requests
// as soon as that replica has a free slot and the rate limit allows another
// dispatch. The setting rateLimitOn moves the rate limit to the arrival of a
// request, where the gateway enforces it for a pool that holds nothing.
//
// # Other policies
//
// The package also provides the policies that Holdfast is compared with:
// "arrival-check" (a simple arrival check with a fixed wait bound),
// "controlled-delay", "hold-all", "queue-length-cap", "deadline-order" and
// "reject-with-hint". A model without the "overload" setting keeps the
// gateway's own behavior: a request is rejected as soon as either limit is
// reached.
//
// # Structure
//
//	settings.go    settings of a pool and their defaults
//	group.go       groups of similar requests
//	survival.go    Kaplan-Meier estimate of how long requests occupy their slots
//	forecast.go    slot times, predicted dispatch times, replica response times
//	ratewindow.go  the rate limit as a count per fixed window
//	queue.go       the gateway queue
//	arrival.go     the arrival checks
//	controller.go  the wait-bound controller
//	engine.go      one pool as a state machine without goroutines or clocks
//	pool.go        the pool as the gateway uses it: goroutines, timers, counters
//	manager.go     the pools of all models
//	hint.go        retry hints for rejected requests
//	record.go      logs of requests, of the pool's state, and of events
package overload
