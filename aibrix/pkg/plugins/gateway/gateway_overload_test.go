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

package gateway

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	configPb "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	envoyTypePb "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	v1 "k8s.io/api/core/v1"

	"github.com/vllm-project/aibrix/pkg/constants"
	"github.com/vllm-project/aibrix/pkg/plugins/gateway/overload"
	"github.com/vllm-project/aibrix/pkg/plugins/gateway/ratelimiter"
	"github.com/vllm-project/aibrix/pkg/types"
	"github.com/vllm-project/aibrix/pkg/utils"
)

// podWithOverload returns a pod whose config profile sets the two limits and
// the overload setting.
func podWithOverload(name string, rps float64, inflight int64, setting string) *v1.Pod {
	pod := podWithReplicaLimits(name, rps, inflight)
	var cfg map[string]any
	if err := json.Unmarshal([]byte(pod.Annotations[constants.ModelAnnoConfig]), &cfg); err != nil {
		panic(err)
	}
	cfg["profiles"].(map[string]any)["default"].(map[string]any)["overload"] = json.RawMessage(setting)
	raw, err := json.Marshal(cfg)
	if err != nil {
		panic(err)
	}
	pod.Annotations[constants.ModelAnnoConfig] = string(raw)
	return pod
}

func overloadTestContext(id string, pods []*v1.Pod, headers map[string]string) *types.RoutingContext {
	rc := types.NewRoutingContext(context.Background(), "", "m", "hello", id, "")
	rc.Stream = true
	rc.ReqHeaders = map[string]string{}
	rc.ClientHeaders = map[string]string{}
	for k, v := range headers {
		rc.ClientHeaders[k] = v
	}
	applyConfigProfile(rc, pods)
	return rc
}

func overloadHeader(resp *extProcPb.ProcessingResponse, key string) string {
	for _, h := range resp.GetImmediateResponse().GetHeaders().GetSetHeaders() {
		if h.GetHeader().GetKey() == key {
			return string(h.GetHeader().GetRawValue()) + h.GetHeader().GetValue()
		}
	}
	return ""
}

type overloadAdmission struct {
	address string
	resp    *extProcPb.ProcessingResponse
}

func TestApplyConfigProfile_Overload(t *testing.T) {
	pods := []*v1.Pod{
		podWithOverload("a", 3.0225, 32, `{"policy": "holdfast"}`),
		podWithOverload("b", 3.0225, 32, `{"policy": "holdfast"}`),
	}
	rc := overloadTestContext("r", pods, nil)
	assert.JSONEq(t, `{"policy": "holdfast"}`, string(rc.ConfigProfile.Overload))
	assert.Equal(t, int64(6), rc.ConfigProfile.RequestsPerSecond)
	assert.InDelta(t, 6.045, rc.ConfigProfile.RateBeforeRounding, 1e-9)
	assert.Equal(t, int64(32), rc.ConfigProfile.RequestsInflight)

	plain := overloadTestContext("r", []*v1.Pod{podWithReplicaLimits("a", 5, 8)}, nil)
	assert.Empty(t, plain.ConfigProfile.Overload)
	assert.Nil(t, (&Server{}).overloadPool(plain, "m"))
}

func TestOverloadControl_HoldsDispatchesAndRejects(t *testing.T) {
	mockCache := &MockCache{}
	mockCache.On("AdmitPodRunningRequest", "a", "ns", int64(1)).Return(true, nil)
	s := &Server{cache: mockCache, modelRateLimiter: ratelimiter.NewNoopRateLimiter()}
	defer s.Shutdown()
	pod := podWithOverload("a", 100, 1, `{"policy": "hold-all", "waitBoundSeconds": 0.4}`)
	pods := &utils.PodArray{Pods: []*v1.Pod{pod}}

	// The first request is dispatched at once and takes the only slot.
	first := overloadTestContext("r1", pods.Pods, nil)
	pool := s.overloadPool(first, "m")
	require.NotNil(t, pool)
	require.True(t, pool.Settings().Holds())
	address, resp := s.admitWithOverloadControl(context.Background(), pool, first, pods, "m")
	require.Nil(t, resp)
	assert.NotEmpty(t, address)
	assert.True(t, first.ReplicaInflightAdmitted)
	require.NotNil(t, first.OverloadTicket)
	assert.Equal(t, pod, first.TargetPod())

	admit := func(ctx context.Context, rc *types.RoutingContext) chan overloadAdmission {
		ch := make(chan overloadAdmission, 1)
		go func() {
			address, resp := s.admitWithOverloadControl(ctx, pool, rc, pods, "m")
			ch <- overloadAdmission{address, resp}
		}()
		return ch
	}

	// The second request is held until the first one ends.
	second := overloadTestContext("r2", pods.Pods, nil)
	held := admit(context.Background(), second)
	select {
	case got := <-held:
		t.Fatalf("the second request should be held, got %+v", got)
	case <-time.After(150 * time.Millisecond):
	}
	finishOverload(&processState{routerCtx: first, completed: true})
	assert.Nil(t, first.OverloadTicket)
	select {
	case got := <-held:
		require.Nil(t, got.resp)
		assert.Equal(t, address, got.address)
	case <-time.After(time.Second):
		t.Fatal("the second request should be dispatched when the first one ends")
	}

	// The third request is rejected once it has waited as long as the wait bound.
	third := overloadTestContext("r3", pods.Pods, nil)
	start := time.Now()
	select {
	case got := <-admit(context.Background(), third):
		require.NotNil(t, got.resp)
		assert.Equal(t, envoyTypePb.StatusCode_TooManyRequests, got.resp.GetImmediateResponse().GetStatus().GetCode())
		assert.Equal(t, overload.ReasonWaitBound, overloadHeader(got.resp, HeaderErrorOverload))
		assert.GreaterOrEqual(t, time.Since(start), 400*time.Millisecond)
	case <-time.After(2 * time.Second):
		t.Fatal("the third request should be rejected at its wait bound")
	}

	// A request whose client gives up leaves the gateway queue.
	fourth := overloadTestContext("r4", pods.Pods, nil)
	ctx, cancel := context.WithCancel(context.Background())
	gone := admit(ctx, fourth)
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case got := <-gone:
		require.NotNil(t, got.resp)
		assert.Equal(t, "gave_up", overloadHeader(got.resp, HeaderErrorOverload))
		assert.Nil(t, fourth.OverloadTicket)
	case <-time.After(time.Second):
		t.Fatal("the fourth request should return when its client gives up")
	}

	// When the second request ends, the slot is free again.
	finishOverload(&processState{routerCtx: second})
	fifth := overloadTestContext("r5", pods.Pods, nil)
	select {
	case got := <-admit(context.Background(), fifth):
		require.Nil(t, got.resp)
	case <-time.After(time.Second):
		t.Fatal("the fifth request should be dispatched at once")
	}
}

func TestOverloadArrival_ReadsTheConfiguredHeaders(t *testing.T) {
	pods := []*v1.Pod{podWithOverload("a", 10, 4, `{"policy": "holdfast", "timeoutHeader": "X-Client-Timeout-Ms", "requestIDHeader": "x-request-key"}`)}
	rc := overloadTestContext("gateway-id", pods, map[string]string{
		"x-stainless-retry-count": "2", "x-client-timeout-ms": "15000", "x-request-key": "abc",
	})
	s, err := overload.ParseSettings(rc.ConfigProfile.Overload)
	require.NoError(t, err)
	a := overloadArrival(rc, s)
	assert.Equal(t, "abc", a.RequestID)
	assert.Equal(t, 2, a.Attempt)
	assert.True(t, a.Stream)
	assert.True(t, a.StatedTimeout)
	assert.InDelta(t, 15.0, a.TimeoutSeconds, 1e-9)
	assert.Greater(t, a.PromptTokens, 0)

	expired := overloadArrival(overloadTestContext("gateway-id", pods, map[string]string{"x-client-timeout-ms": "0"}), s)
	assert.True(t, expired.StatedTimeout)
	assert.Zero(t, expired.TimeoutSeconds)

	plain := overloadArrival(overloadTestContext("gateway-id", pods, nil), s)
	assert.Equal(t, "gateway-id", plain.RequestID)
	assert.Zero(t, plain.Attempt)
	assert.False(t, plain.StatedTimeout)
	assert.Zero(t, plain.TimeoutSeconds)
}

// The headers that a pool's settings name reach the overload control through the
// request-headers handler, which keeps every header of the request.
func TestOverloadArrival_FromTheRequestHeadersHandler(t *testing.T) {
	headers := []*configPb.HeaderValue{
		{Key: pathKey, RawValue: []byte(PathCompletions)},
		{Key: "X-Stainless-Retry-Count", RawValue: []byte("1")},
		{Key: "x-client-timeout-ms", RawValue: []byte("2500")},
		{Key: "x-client-request-id", RawValue: []byte("run/7")},
	}
	req := &extProcPb.ProcessingRequest{Request: &extProcPb.ProcessingRequest_RequestHeaders{
		RequestHeaders: &extProcPb.HttpHeaders{Headers: &configPb.HeaderMap{Headers: headers}},
	}}
	rootSpan := trace.SpanFromContext(context.Background())
	_, _, _, rc, _ := (&Server{}).HandleRequestHeaders(context.Background(), "gateway-id", rootSpan, req)
	require.NotNil(t, rc)
	assert.Equal(t, "1", rc.ClientHeaders["x-stainless-retry-count"])

	s, err := overload.ParseSettings(json.RawMessage(`{"policy": "holdfast", "timeoutHeader": "x-client-timeout-ms", "requestIDHeader": "x-client-request-id"}`))
	require.NoError(t, err)
	a := overloadArrival(rc, s)
	assert.Equal(t, "run/7", a.RequestID)
	assert.Equal(t, 1, a.Attempt)
	assert.InDelta(t, 2.5, a.TimeoutSeconds, 1e-9)
}

func TestWithRetryHint(t *testing.T) {
	s := &Server{}
	defer s.Shutdown()
	pods := &utils.PodArray{Pods: []*v1.Pod{podWithOverload("a", 2, 4, `{"policy": "reject-with-hint", "requestIDHeader": "x-request-key"}`)}}
	rc := overloadTestContext("r1", pods.Pods, map[string]string{"x-request-key": "abc"})
	pool := s.overloadPool(rc, "m")
	require.NotNil(t, pool)
	assert.False(t, pool.Settings().Holds())

	rejected := s.withRetryHint(replicaInflightExceededResponse("m", 4), pool, rc, pods)
	ms, err := strconv.Atoi(overloadHeader(rejected, HeaderRetryAfterMs))
	require.NoError(t, err)
	assert.GreaterOrEqual(t, ms, 800)
	assert.LessOrEqual(t, ms, 1200)
	assert.NotEmpty(t, overloadHeader(rejected, HeaderRetryAfter))

	// A response that does not reject at one of the two limits gets no hint.
	other := s.withRetryHint(buildErrorResponse(envoyTypePb.StatusCode_BadRequest, "bad", "", ""), pool, rc, pods)
	assert.Empty(t, overloadHeader(other, HeaderRetryAfterMs))
	// And no model without the policy gets one.
	assert.Empty(t, overloadHeader(s.withRetryHint(replicaInflightExceededResponse("m", 4), nil, rc, pods), HeaderRetryAfterMs))
}
