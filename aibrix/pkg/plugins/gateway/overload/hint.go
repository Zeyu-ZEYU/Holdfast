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
	// hintMemorySeconds is how long a rejected request counts as waiting to retry.
	hintMemorySeconds = 120.0
)

type hintEntry struct {
	id string
	at float64
}

// hintTracker computes retry hints for the policy reject-with-hint. A hint
// tells a rejected client when to retry: the time that the pool needs to serve
// the requests that were rejected recently and have not been dispatched since.
type hintTracker struct {
	// at holds, for each request that waits to retry, when it was last
	// rejected, and order holds the rejections in that order, oldest first. An
	// id that is no longer in at, or whose time differs, is a stale entry of
	// order.
	at    map[string]float64
	order []hintEntry
}

func newHintTracker() *hintTracker {
	return &hintTracker{at: map[string]float64{}}
}

// forget drops the requests that were rejected longer ago than the memory, and
// the entries of order that a later rejection or a dispatch has replaced.
func (h *hintTracker) forget(now float64) {
	i := 0
	for ; i < len(h.order); i++ {
		e := h.order[i]
		t, ok := h.at[e.id]
		if !ok || t != e.at {
			continue // dispatched or rejected again since
		}
		if now-t < hintMemorySeconds {
			break
		}
		delete(h.at, e.id)
	}
	h.order = h.order[i:]
}

// rejected records a rejection and returns the hint in milliseconds: the number
// of waiting requests divided by the capacity, times the factor, at least one
// second, times a random value between 0.8 and 1.2 so that the clients do not
// all return at the same moment. random is a value in [0, 1).
func (h *hintTracker) rejected(id string, now, capacity, factor, random float64) int {
	h.forget(now)
	h.at[id] = now
	h.order = append(h.order, hintEntry{id: id, at: now})
	return int(1000 * math.Max(1, factor*float64(len(h.at))/capacity) * (0.8 + 0.4*random))
}

// dispatched records that a request was dispatched: it no longer waits to retry.
// Its place in order is dropped when the entries before it are.
func (h *hintTracker) dispatched(id string) {
	delete(h.at, id)
}
