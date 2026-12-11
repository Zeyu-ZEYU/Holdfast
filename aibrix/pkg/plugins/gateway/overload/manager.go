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
	"sync"
)

// Manager keeps one pool for every model whose config profile has the
// "overload" setting.
type Manager struct {
	mu      sync.Mutex
	pools   map[string]*Pool
	invalid map[string]string // model -> the setting that was reported as not valid
}

// NewManager returns a manager without pools.
func NewManager() *Manager {
	return &Manager{pools: map[string]*Pool{}, invalid: map[string]string{}}
}

// Pool returns the pool of a model for the given value of the "overload"
// setting, and nil if the value is empty. The pool is created when the model's
// first request arrives. If the setting has changed since, the pool is replaced:
// the old pool rejects the requests that it still holds, and the requests that
// it has dispatched end as usual. A setting that is not valid gives an error
// the first time and no pool afterwards.
func (m *Manager) Pool(model string, raw json.RawMessage) (*Pool, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if p := m.pools[model]; p != nil {
		if p.raw == string(raw) {
			return p, nil
		}
		delete(m.pools, model)
		go p.Close()
	}
	if m.invalid[model] == string(raw) {
		return nil, nil
	}
	s, err := ParseSettings(raw)
	var p *Pool
	if err == nil && s != nil {
		p, err = NewPool(s)
	}
	if err != nil || p == nil {
		m.invalid[model] = string(raw)
		return nil, err
	}
	delete(m.invalid, model)
	p.raw = string(raw)
	m.pools[model] = p
	return p, nil
}

// Close stops every pool.
func (m *Manager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for model, p := range m.pools {
		p.Close()
		delete(m.pools, model)
	}
}
