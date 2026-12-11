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

// queue is the gateway queue of one pool: the held requests in the order in
// which they will be dispatched. Beside the requests, it keeps their groups,
// latest dispatch times and urgencies in arrays of their own, because the
// arrival check reads these for every held request.
type queue struct {
	reqs    []*request
	groups  []group
	latest  []float64
	urgency []float64
}

func (q *queue) len() int { return len(q.reqs) }

// insert places r at position pos, where 0 is the head.
func (q *queue) insert(pos int, r *request) {
	q.reqs = append(q.reqs, nil)
	copy(q.reqs[pos+1:], q.reqs[pos:])
	q.reqs[pos] = r
	q.groups = append(q.groups, 0)
	copy(q.groups[pos+1:], q.groups[pos:])
	q.groups[pos] = r.g
	q.latest = append(q.latest, 0)
	copy(q.latest[pos+1:], q.latest[pos:])
	q.latest[pos] = r.latest
	q.urgency = append(q.urgency, 0)
	copy(q.urgency[pos+1:], q.urgency[pos:])
	q.urgency[pos] = r.urgency
}

func (q *queue) push(r *request) { q.insert(len(q.reqs), r) }

// removeAt takes the request at position pos out of the queue.
func (q *queue) removeAt(pos int) *request {
	r := q.reqs[pos]
	if pos == 0 {
		q.reqs[0] = nil
		q.reqs, q.groups, q.latest, q.urgency = q.reqs[1:], q.groups[1:], q.latest[1:], q.urgency[1:]
		return r
	}
	last := len(q.reqs) - 1
	copy(q.reqs[pos:], q.reqs[pos+1:])
	q.reqs[last] = nil
	q.reqs = q.reqs[:last]
	q.groups = append(q.groups[:pos], q.groups[pos+1:]...)
	q.latest = append(q.latest[:pos], q.latest[pos+1:]...)
	q.urgency = append(q.urgency[:pos], q.urgency[pos+1:]...)
	return r
}

// remove takes r out of the queue and reports whether it was held.
func (q *queue) remove(r *request) bool {
	for i, x := range q.reqs {
		if x == r {
			q.removeAt(i)
			return true
		}
	}
	return false
}
