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
	"slices"
	"sort"
)

// observation is one observed slot time. A request that has freed its slot
// contributes the time for which it occupied the slot. A request that is still
// running contributes the time for which it has run so far, with freed false.
type observation struct {
	seconds float64
	freed   bool
	weight  float64
}

// survival is the Kaplan-Meier estimate of the share of requests that still
// occupy their slots t seconds after their dispatch. It is a step function:
// share[i] holds from times[i-1] (or from zero, for i = 0) until times[i]. It
// stays flat after the last time, so nothing is predicted beyond what was
// observed. evTimes and evShare hold the distinct times at which a slot was
// freed and the share after each, which gives the same value at every t without
// stepping over running requests or tied times.
type survival struct {
	times       []float64
	share       []float64
	evTimes     []float64
	evShare     []float64
	bucket      []int32
	bucketScale float64
	maxEvTime   float64
}

// fitSurvival computes the estimate from observations. The estimate counts the
// requests that are still running: such a request is known to occupy its slot
// for at least the time it has run. At equal times, a freed slot counts before
// a running request.
func fitSurvival(obs []observation) *survival {
	slices.SortStableFunc(obs, func(a, b observation) int {
		if a.seconds < b.seconds {
			return -1
		}
		if a.seconds > b.seconds {
			return 1
		}
		if a.freed != b.freed {
			if a.freed {
				return -1
			}
			return 1
		}
		return 0
	})
	n := len(obs)
	s := &survival{
		times:   make([]float64, n),
		share:   make([]float64, n+1),
		evShare: make([]float64, 1, 64),
	}
	s.evShare[0] = 1
	atRisk := make([]float64, n)
	sum := 0.0
	for i := n - 1; i >= 0; i-- {
		sum += obs[i].weight
		atRisk[i] = sum
	}
	s.share[0] = 1
	cur := 1.0
	for i, o := range obs {
		s.times[i] = o.seconds
		if o.freed {
			cur *= 1 - o.weight/atRisk[i]
			if m := len(s.evTimes); m > 0 && s.evTimes[m-1] == o.seconds {
				s.evShare[m] = cur
			} else {
				s.evTimes = append(s.evTimes, o.seconds)
				s.evShare = append(s.evShare, cur)
			}
		}
		s.share[i+1] = cur
	}
	if m := len(s.evTimes); m > 0 {
		s.maxEvTime = s.evTimes[m-1]
		if m >= 64 && s.maxEvTime > s.evTimes[0] && s.evTimes[0] >= 0 {
			nb := m / 8
			if nb > 4096 {
				nb = 4096
			}
			if nb >= 8 {
				s.bucketScale = float64(nb) / s.maxEvTime
				s.bucket = make([]int32, nb+2)
				j := 0
				for b := 0; b <= nb+1; b++ {
					// Smallest index whose timestamp can satisfy evTimes[idx] > t for any t with int(t*scale) >= b.
					lowT := float64(b) / s.bucketScale
					for j < m && s.evTimes[j] < lowT-1e-12 {
						j++
					}
					s.bucket[b] = int32(j)
				}
			}
		}
	}
	return s
}

// index returns the number of observed times that are at most t.
func (s *survival) index(t float64) int {
	return sort.Search(len(s.times), func(i int) bool { return s.times[i] > t })
}

// evIndex returns the number of distinct freed-slot times that are at most t.
func (s *survival) evIndex(t float64) int {
	ev := s.evTimes
	n := len(ev)
	if n == 0 || t < ev[0] {
		return 0
	}
	if t >= s.maxEvTime {
		return n
	}
	lo, hi := 0, n
	if len(s.bucket) > 0 {
		b := int(t * s.bucketScale)
		if b >= 0 && b+1 < len(s.bucket) {
			lo = int(s.bucket[b])
			hi = int(s.bucket[b+1]) + 1
			if hi > n {
				hi = n
			}
			// Guard against float rounding at bucket edges.
			for lo > 0 && ev[lo-1] > t {
				lo--
			}
			for hi < n && ev[hi] <= t {
				hi++
			}
		}
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if ev[mid] <= t {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// at returns the share of requests that still occupy their slots after t seconds.
func (s *survival) at(t float64) float64 {
	return s.evShare[s.evIndex(t)]
}

// freedBy writes into out, for each time of the grid, the share of requests
// that have freed their slots within that time of their dispatch.
func (s *survival) freedBy(grid, out []float64) {
	for k, g := range grid {
		out[k] = 1 - s.evShare[s.evIndex(g)]
	}
}

// noSupport is the share below which a running request counts as older than
// every freed slot on record.
const noSupport = 1e-9

// freedAfter writes into out, for a request that has already run for age
// seconds, the chance that it has freed its slot within each time of the grid
// from now. It returns false, with out all zero, if the request has run longer
// than every request whose slot time is on record: the estimate then says
// nothing about when it will end.
func (s *survival) freedAfter(age float64, grid, out []float64) bool {
	i := s.evIndex(age)
	base := s.evShare[i]
	if !(base > noSupport) {
		for k := range out {
			out[k] = 0
		}
		return false
	}
	invBase := 1 / base
	n := len(s.evTimes)
	prevI := i
	val := 0.0
	for k, g := range grid {
		if g > 0 && i < n {
			i = s.evIndex(age + g)
			if i != prevI {
				prevI = i
				val = 1 - s.evShare[i]*invBase
			}
		}
		out[k] = val
	}
	return true
}
