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

// rateEpsilon absorbs rounding in a rate that is the product of a rate per
// replica and a number of replicas.
const rateEpsilon = 1e-9

// maxRateWindowSeconds is the longest window of a rate below one request per second.
const maxRateWindowSeconds = 3600

// LimitWindow converts a rate in requests per second into the pair that the
// gateway's rate limiter enforces: limit requests per window of windowSeconds.
// A rate of one request per second or more gives floor(rate) requests per
// second. A lower rate gives one request per ceil(1/rate) seconds. A rate of
// zero or less means no limit, and both results are zero.
func LimitWindow(rate float64) (limit int64, windowSeconds int64) {
	if rate <= 0 {
		return 0, 0
	}
	if rate >= 1 {
		return int64(math.Floor(rate + rateEpsilon)), 1
	}
	w := int64(math.Ceil(1/rate - rateEpsilon))
	if w < 1 {
		w = 1
	}
	if w > maxRateWindowSeconds {
		w = maxRateWindowSeconds
	}
	return 1, w
}

// rateWindow counts dispatches against the rate limit as the gateway's rate
// limiter does: in fixed windows, where a window begins with the first request
// that is counted after the previous window has ended. The pool keeps this
// count itself because the predicted dispatch times need to know when the open
// window ends and how many dispatches it still allows.
type rateWindow struct {
	limit  int     // requests per window; 0: no rate limit
	length float64 // seconds
	open   bool    // a window has been opened at some time
	end    float64 // when the last opened window ends
	count  int     // requests counted in it
	id     int     // number of windows opened so far
}

func (w *rateWindow) set(limit int64, windowSeconds int64) {
	w.limit, w.length = int(limit), float64(windowSeconds)
}

func (w *rateWindow) limited() bool { return w.limit > 0 }

// current reports whether the last opened window is still open at now.
func (w *rateWindow) current(now float64) bool { return w.open && now < w.end }

// room reports whether one more request can be counted at now.
func (w *rateWindow) room(now float64) bool {
	return !w.limited() || !w.current(now) || w.count < w.limit
}

// take counts one request at now. It returns false, and counts nothing, when
// the open window is used up. opened reports whether this request began a new
// window.
func (w *rateWindow) take(now float64) (ok bool, opened bool) {
	if !w.limited() {
		return true, false
	}
	if !w.current(now) {
		w.open, w.end, w.count = true, now+w.length, 0
		w.id++
		opened = true
	}
	if w.count >= w.limit {
		return false, opened
	}
	w.count++
	return true, opened
}

// refund gives back the count of a request that was counted and then not
// dispatched, if its window is still open.
func (w *rateWindow) refund(now float64) {
	if w.limited() && w.current(now) && w.count > 0 {
		w.count--
	}
}

// left returns, relative to now, when the open window ends and how many
// requests it still allows. Without an open window, hasEnd is false and
// allowed is the whole limit.
func (w *rateWindow) left(now float64) (end float64, hasEnd bool, allowed int) {
	if w.current(now) {
		return w.end - now, true, w.limit - w.count
	}
	return 0, false, w.limit
}
