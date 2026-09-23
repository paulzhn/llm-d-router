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
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrc "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requestcontrol"
)

func TestSessionStateConcurrentUpdates(t *testing.T) {
	t.Parallel()

	producer := newTestProducer(t)
	const requests = 100

	var group sync.WaitGroup
	for range requests {
		group.Add(1)
		go func() {
			defer group.Done()
			request := requestWithAgentIdentity("session-a")
			assert.NoError(t, producer.PreRequest(context.Background(), request, nil))
			producer.ResponseBody(context.Background(), request, finalResponse(fwkrc.TerminationCauseNatural, 2, 3), nil)
		}()
	}
	group.Wait()

	request := requestWithAgentIdentity("session-a")
	require.NoError(t, producer.Produce(context.Background(), request, nil))
	state, ok := ReadSessionState(request)
	require.True(t, ok)
	assert.Equal(t, int64(requests), state.TurnsTaken)
	assert.Zero(t, state.InFlightRequests)
	assert.Equal(t, int64(requests), state.CompletedRequests)
	assert.Equal(t, int64(2*requests), state.TotalInputTokens)
	assert.Equal(t, int64(3*requests), state.TotalOutputTokens)
}

func TestSessionStateIdentitiesAreIsolated(t *testing.T) {
	t.Parallel()

	producer := newTestProducer(t)
	first := requestWithAgentIdentity("session-a")
	require.NoError(t, producer.PreRequest(context.Background(), first, nil))
	producer.ResponseBody(context.Background(), first, finalResponse(fwkrc.TerminationCauseNatural, 2, 3), nil)

	other := requestWithAgentIdentity("session-b")
	require.NoError(t, producer.Produce(context.Background(), other, nil))
	state, ok := ReadSessionState(other)
	require.True(t, ok)
	assert.Zero(t, state.TurnsTaken)
	assert.Zero(t, state.CompletedRequests)

	next := requestWithAgentIdentity("session-a")
	require.NoError(t, producer.Produce(context.Background(), next, nil))
	state, ok = ReadSessionState(next)
	require.True(t, ok)
	assert.Equal(t, int64(1), state.TurnsTaken)
	assert.Equal(t, int64(1), state.CompletedRequests)
}

func TestSessionStateExpiresAfterInactivity(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	handle := fwkplugin.NewEppHandle(ctx, nil)
	parameters := json.RawMessage(`{"evictionTtlSeconds":0.02,"evictionSweepSeconds":0.005}`)
	plg, err := Factory(SessionStateProducerType, fwkplugin.StrictDecoder(parameters), handle)
	require.NoError(t, err)
	producer := plg.(*Producer)

	first := requestWithAgentIdentity("session-a")
	require.NoError(t, producer.Produce(ctx, first, nil))
	require.NoError(t, producer.PreRequest(ctx, first, resultWithProfiles(1)))
	assert.Eventually(t, func() bool {
		_, ok := producer.pluginState.LastAccessTime("session-a")
		return !ok
	}, 2*time.Second, 5*time.Millisecond)

	next := requestWithAgentIdentity("session-a")
	require.NoError(t, producer.Produce(ctx, next, nil))
	state, ok := ReadSessionState(next)
	require.True(t, ok)
	assert.Zero(t, state.TurnsTaken)
	assert.Zero(t, state.Duration)
}
