/*
Copyright 2026 The Kubernetes Authors.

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

package sessionstate

import (
	"time"

	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
)

const sessionStateKey fwkplugin.StateKey = "session-state"

type sessionRecord struct {
	state       SessionState
	firstSeenAt time.Time
}

func (r *sessionRecord) Clone() fwkplugin.StateData {
	if r == nil {
		return nil
	}
	clone := *r
	return &clone
}

func (p *Producer) getState(identity string) SessionState {
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()

	record := p.getOrCreate(identity, now)
	state := record.state
	state.Duration = now.Sub(record.firstSeenAt)
	record.state.LastSeenAt = now
	return state
}

func (p *Producer) recordDispatch(identity string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	record := p.getOrCreate(identity, time.Now())
	record.state.TurnsTaken++
	record.state.InFlightRequests++
}

func (p *Producer) recordResponse(identity string, naturallyCompleted bool, inputTokens, outputTokens int64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	data, err := p.pluginState.Read(identity, sessionStateKey)
	if err != nil {
		return
	}
	record := data.(*sessionRecord)
	if record.state.InFlightRequests == 0 {
		return
	}
	record.state.InFlightRequests--
	if naturallyCompleted {
		record.state.CompletedRequests++
		record.state.TotalInputTokens += inputTokens
		record.state.TotalOutputTokens += outputTokens
	}
}

// getOrCreate is called with p.mu held.
func (p *Producer) getOrCreate(identity string, now time.Time) *sessionRecord {
	data, _ := p.pluginState.ReadOrWrite(identity, sessionStateKey, &sessionRecord{
		state:       SessionState{LastSeenAt: now},
		firstSeenAt: now,
	})
	return data.(*sessionRecord)
}
