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
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	envoyTypePb "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"github.com/vllm-project/aibrix/pkg/plugins/gateway/overload"
	"github.com/vllm-project/aibrix/pkg/types"
	"github.com/vllm-project/aibrix/pkg/utils"
)

// This file connects the gateway to its overload control (package overload).
//
// A model whose config profile has the "overload" setting gets a pool. Without
// the setting, the gateway enforces the two limits of the profile when a request
// arrives and rejects the request as soon as either is reached. With it, the
// request goes to the pool at that point instead: the pool dispatches it at
// once, holds it in the gateway queue, or rejects it, as its policy says. While
// a request is held, HandleRequestBody does not return, so the gateway withholds
// its answer to Envoy and Envoy keeps the request. When the pool dispatches the
// request, the gateway takes the dispatch through the same two counters that
// enforce the limits otherwise: the model's rate limiter and the atomic
// admission of a running request on the replica.

const (
	// HeaderErrorOverload is set on a response that rejects a request by the
	// decision of the overload control. Its value is the reason.
	HeaderErrorOverload = "x-error-overload"
	// HeaderRetryAfterMs carries a retry hint in milliseconds.
	HeaderRetryAfterMs = "retry-after-ms"
	// HeaderRetryAfter carries the same hint in whole seconds.
	HeaderRetryAfter = "retry-after"
	// ErrorCodeOverloadRejected is the error code of such a response.
	ErrorCodeOverloadRejected = "overload_rejected"
)

// overloadManagerOf returns the server's pool manager, which is built on first
// use. Every reader goes through it, so that the field is written once, under
// the Once, and read only after that write.
func (s *Server) overloadManagerOf() *overload.Manager {
	s.overloadOnce.Do(func() {
		if s.overloadManager == nil {
			s.overloadManager = overload.NewManager()
		}
	})
	return s.overloadManager
}

// overloadPool returns the pool of the model if its resolved config profile has
// the overload setting, and nil otherwise.
func (s *Server) overloadPool(routingCtx *types.RoutingContext, model string) *overload.Pool {
	cp := routingCtx.ConfigProfile
	if cp == nil || len(cp.Overload) == 0 {
		return nil
	}
	pool, err := s.overloadManagerOf().Pool(model, cp.Overload)
	if err != nil {
		klog.ErrorS(err, "overload settings are not valid; the model keeps the gateway's own behavior", "model", model)
		return nil
	}
	return pool
}

// overloadLimits returns the limits of the pool as resolved for this request.
func overloadLimits(routingCtx *types.RoutingContext, pods []*v1.Pod) (overload.Limits, map[string]*v1.Pod) {
	cp := routingCtx.ConfigProfile
	ready := utils.FilterRoutablePods(pods)
	l := overload.Limits{
		Replicas:          make([]string, 0, len(ready)),
		Slots:             int(cp.RequestsInflight),
		RateLimit:         cp.RequestsPerSecond,
		RateWindowSeconds: cp.RateWindowSeconds,
		Rate:              cp.RateBeforeRounding,
	}
	byKey := make(map[string]*v1.Pod, len(ready))
	for _, pod := range ready {
		key := utils.GeneratePodKey(pod.Namespace, pod.Name)
		l.Replicas = append(l.Replicas, key)
		byKey[key] = pod
	}
	return l, byKey
}

// requestHeader returns the value of a request header, or "" if the name is
// empty or the request has no such header.
func requestHeader(routingCtx *types.RoutingContext, name string) string {
	if name == "" {
		return ""
	}
	return strings.TrimSpace(routingCtx.ClientHeaders[strings.ToLower(name)])
}

// overloadRequestID returns the id that identifies the request across its
// attempts: the value of the configured header, or else the gateway's own id
// of this attempt.
func overloadRequestID(routingCtx *types.RoutingContext, s *overload.Settings) string {
	if id := requestHeader(routingCtx, s.RequestIDHeader); id != "" {
		return id
	}
	return routingCtx.RequestID
}

// overloadArrival describes the attempt to the pool: whether it is a first
// attempt or a retry, whether it is streaming, the length of its prompt as the
// gateway's tokenizer counts it, and the timeout if the client stated one.
func overloadArrival(routingCtx *types.RoutingContext, s *overload.Settings) overload.Arrival {
	a := overload.Arrival{RequestID: overloadRequestID(routingCtx, s), Stream: routingCtx.Stream}
	if n, err := strconv.Atoi(requestHeader(routingCtx, s.AttemptHeader)); err == nil && n > 0 {
		a.Attempt = n
	}
	if raw := requestHeader(routingCtx, s.TimeoutHeader); raw != "" {
		if ms, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(ms) && !math.IsInf(ms, 0) {
			if ms > 0 {
				a.TimeoutSeconds = ms / 1000
			}
			a.StatedTimeout = true
		}
	}
	if n, err := routingCtx.PromptLength(); err == nil {
		a.PromptTokens = n
	}
	return a
}

// overloadCounters gives a pool the gateway's counters for the two limits of
// the model that the request is for.
type overloadCounters struct {
	s          *Server
	model      string
	routingCtx *types.RoutingContext
	pods       map[string]*v1.Pod
}

// pod returns the replica of a key. A request's own snapshot holds the replicas
// that its model had when it arrived; one that joined while the request waited
// comes from the cache.
func (c *overloadCounters) pod(replica string) *v1.Pod {
	if pod := c.pods[replica]; pod != nil {
		return pod
	}
	namespace, name, ok := utils.ParsePodKey(replica)
	if !ok {
		return nil
	}
	pod, err := c.s.cache.GetPod(name, namespace)
	if err != nil {
		return nil
	}
	c.pods[replica] = pod
	return pod
}

// TakeRate counts one dispatch against the model's rate limit, as
// enforceModelRPS does for a request that is not held.
func (c *overloadCounters) TakeRate(ctx context.Context) bool {
	cp := c.routingCtx.ConfigProfile
	if cp.RequestsPerSecond <= 0 {
		return true
	}
	window := rateWindow(cp.RateWindowSeconds)
	newVal, err := c.s.modelRateLimiter.Incr(ctx, modelRPSKey(c.model), 1, window...)
	if err != nil {
		// The pool has counted this dispatch against the rate limit itself.
		klog.V(4).ErrorS(err, "fail to increment RPS for model", "model", c.model)
		return true
	}
	if newVal > cp.RequestsPerSecond {
		c.RefundRate(ctx)
		return false
	}
	return true
}

func (c *overloadCounters) RefundRate(ctx context.Context) {
	c.s.decrModelRPS(ctx, c.model, c.routingCtx)
}

// TakeSlot reserves one slot of the replica, as enforceReplicaInflight does for
// a request that is not held.
func (c *overloadCounters) TakeSlot(replica string) bool {
	pod := c.pod(replica)
	if pod == nil {
		// A replica that the gateway no longer knows takes no request.
		return false
	}
	admitted, err := c.s.cache.AdmitPodRunningRequest(pod.Name, pod.Namespace, c.routingCtx.ConfigProfile.RequestsInflight)
	if err != nil {
		return true
	}
	if admitted {
		c.routingCtx.ReplicaInflightAdmitted = true
	}
	return admitted
}

// admitWithOverloadControl passes the request to the pool. It returns the
// address of the replica that the request is dispatched to, which can be after
// the request was held, or the response that rejects the request.
func (s *Server) admitWithOverloadControl(ctx context.Context, pool *overload.Pool, routingCtx *types.RoutingContext,
	pods types.PodList, model string) (string, *extProcPb.ProcessingResponse) {
	limits, byKey := overloadLimits(routingCtx, pods.All())
	arrival := overloadArrival(routingCtx, pool.Settings())
	counters := &overloadCounters{s: s, model: model, routingCtx: routingCtx, pods: byKey}

	ticket, rejection, err := pool.Admit(ctx, arrival, limits, counters)
	switch {
	case errors.Is(err, overload.ErrNotReady):
		klog.ErrorS(err, "overload control cannot serve the model", "requestID", routingCtx.RequestID, "model", model)
		return "", buildErrorResponse(envoyTypePb.StatusCode_ServiceUnavailable, err.Error(),
			ErrorCodeServiceUnavailable, "", HeaderErrorRouting, "true")
	case err != nil:
		// The client gave up while its request was held.
		klog.V(4).InfoS("request left the gateway queue", "requestID", routingCtx.RequestID, "model", model, "reason", err.Error())
		return "", buildErrorResponse(envoyTypePb.StatusCode_RequestTimeout, "the client closed the request while it was held",
			"", "", HeaderErrorOverload, "gave_up")
	case rejection != nil:
		klog.V(4).InfoS("request rejected by overload control", "requestID", routingCtx.RequestID, "model", model, "reason", rejection.Reason)
		return "", overloadRejectedResponse(model, rejection.Reason)
	}
	pod := counters.pod(ticket.Replica)
	routingCtx.SetTargetPod(pod)
	address := routingCtx.TargetAddress()
	if address == "" {
		// The replica has no address to send to, so the request does not occupy
		// a slot of it.
		ticket.Done(overload.OutcomeError)
		klog.ErrorS(nil, "overload control chose a replica without an address", "requestID", routingCtx.RequestID,
			"model", model, "replica", ticket.Replica)
		return "", buildErrorResponse(envoyTypePb.StatusCode_ServiceUnavailable, "no replica is available",
			ErrorCodeServiceUnavailable, "", HeaderErrorRouting, "true")
	}
	routingCtx.OverloadTicket = ticket
	return address, nil
}

func overloadRejectedResponse(model, reason string) *extProcPb.ProcessingResponse {
	return buildErrorResponseWithType(envoyTypePb.StatusCode_TooManyRequests,
		fmt.Sprintf("model: %v cannot serve the request in time: %v", model, reason),
		ErrorTypeOverloaded, ErrorCodeOverloadRejected, "",
		HeaderErrorOverload, reason)
}

// finishOverload reports the end of a request to its pool, which frees the
// request's slot and dispatches the next held request. It runs after the
// cache has taken the request out of the replica's running requests.
func finishOverload(st *processState) {
	if st.routerCtx == nil || st.routerCtx.OverloadTicket == nil {
		return
	}
	outcome := overload.OutcomeGaveUpRunning
	switch {
	case st.isRespError:
		outcome = overload.OutcomeError
	case st.completed:
		outcome = overload.OutcomeOK
	}
	st.routerCtx.OverloadTicket.Done(outcome)
	st.routerCtx.OverloadTicket = nil
}

// withRetryHint adds a retry hint to a response that rejects a request at one
// of the two limits, if the policy of the pool is reject-with-hint.
func (s *Server) withRetryHint(resp *extProcPb.ProcessingResponse, pool *overload.Pool, routingCtx *types.RoutingContext,
	pods types.PodList) *extProcPb.ProcessingResponse {
	if pool == nil || pool.Settings().Policy != overload.PolicyRejectWithHint || resp.GetImmediateResponse() == nil {
		return resp
	}
	atLimit := false
	for _, h := range resp.GetImmediateResponse().GetHeaders().GetSetHeaders() {
		key := h.GetHeader().GetKey()
		atLimit = atLimit || key == HeaderErrorModelRPSExceeded || key == HeaderErrorReplicaInflightExceeded
	}
	if !atLimit {
		return resp
	}
	limits, _ := overloadLimits(routingCtx, pods.All())
	hint := pool.RetryHint(overloadRequestID(routingCtx, pool.Settings()), limits)
	if hint <= 0 {
		return resp
	}
	headers := resp.GetImmediateResponse().GetHeaders()
	headers.SetHeaders = buildEnvoyProxyHeaders(headers.SetHeaders,
		HeaderRetryAfterMs, strconv.FormatInt(hint.Milliseconds(), 10),
		HeaderRetryAfter, strconv.FormatInt((hint.Milliseconds()+999)/1000, 10))
	return resp
}

// noteDispatched tells a pool with the policy reject-with-hint that the
// gateway has dispatched the request.
func (s *Server) noteDispatched(pool *overload.Pool, routingCtx *types.RoutingContext) {
	if pool != nil && pool.Settings().Policy == overload.PolicyRejectWithHint {
		pool.Dispatched(overloadRequestID(routingCtx, pool.Settings()))
	}
}
