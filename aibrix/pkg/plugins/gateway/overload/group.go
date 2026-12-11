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
	"strconv"
	"strings"
)

// promptBounds separate the ranges of the prompt length, in tokens. A prompt of
// at most promptBounds[i] tokens falls into range i, and a longer one into the
// last range.
var promptBounds = [...]int{128, 256, 512, 1024, 2048, 4096, 8192}

const (
	numRanges = len(promptBounds) + 1
	numGroups = 2 * numRanges
)

// group identifies a group of similar requests: requests of the same type,
// streaming or non-streaming, whose prompt lengths fall into the same range.
// Groups 0 to numRanges-1 are non-streaming, the others streaming.
type group uint8

// rangeOf returns the range of a prompt length.
func rangeOf(promptTokens int) int {
	for i, b := range promptBounds {
		if promptTokens <= b {
			return i
		}
	}
	return len(promptBounds)
}

// groupOf returns the group of a request.
func groupOf(stream bool, promptTokens int) group {
	g := rangeOf(promptTokens)
	if stream {
		g += numRanges
	}
	return group(g)
}

func (g group) stream() bool { return int(g) >= numRanges }

func (g group) promptRange() int { return int(g) % numRanges }

// String names a group as "stream:R" or "nonstream:R", where R is the range of
// the prompt length, from 0 to 7.
func (g group) String() string {
	if g.stream() {
		return "stream:" + strconv.Itoa(g.promptRange())
	}
	return "nonstream:" + strconv.Itoa(g.promptRange())
}

// GroupName returns the name under which a measurement file lists the group
// of a request.
func GroupName(stream bool, promptTokens int) string {
	return groupOf(stream, promptTokens).String()
}

func parseGroupName(name string) (group, bool) {
	kind, rest, ok := strings.Cut(name, ":")
	if !ok {
		return 0, false
	}
	r, err := strconv.Atoi(rest)
	if err != nil || r < 0 || r >= numRanges {
		return 0, false
	}
	switch kind {
	case "stream":
		return group(r + numRanges), true
	case "nonstream":
		return group(r), true
	}
	return 0, false
}
