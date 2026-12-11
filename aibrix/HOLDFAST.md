# What Holdfast adds to AIBrix

This directory is [AIBrix](https://github.com/vllm-project/aibrix) 0.8.0, the tag `v0.8.0`
(`453ab36d`), with the changes below on top, so that the parts that are AIBrix's and the parts that
are Holdfast's can be told apart.

## New

```
pkg/plugins/gateway/overload/        overload control: the settings of a pool, the estimate of how
                                     long requests occupy their slots, the predicted dispatch
                                     times, the two arrival checks, the wait-bound controller, the
                                     gateway queue, and the pool that ties them together
pkg/plugins/gateway/gateway_overload.go   where the gateway hands a request to its pool, takes a
                                     dispatch through the counters of the two limits, and reports
                                     the first part of a response and the end of a request
```

Both have their tests beside them, and `pkg/plugins/gateway/overload/testdata/` holds the reference
cases that the overload control is compared with.

## Changed

| File | Change |
|---|---|
| `pkg/plugins/gateway/configprofiles/configprofiles.go` | a profile may carry the field `overload`, the settings of the pool's overload control |
| `pkg/types/router_context.go` | the resolved profile carries that field and the rate limit before it is rounded; a request carries every header under its lower-case name, and the ticket of the request once its pool has dispatched it |
| `pkg/plugins/gateway/util.go` | both are filled in when a request's profile is resolved |
| `pkg/plugins/gateway/gateway_req_headers.go` | every request header is kept, so that the overload control can read the headers that a pool's settings name |
| `pkg/plugins/gateway/gateway_req_body.go` | a model with the `overload` field passes its requests to its pool where the gateway otherwise enforces the two limits |
| `pkg/plugins/gateway/gateway_rsp_body.go` | the first part of a streaming response is reported to the pool |
| `pkg/plugins/gateway/gateway.go` | the server keeps one pool per model, and the end of every request is reported to its pool after the request has left the replica's count |

A model without the `overload` field takes none of these paths: the gateway rejects a request as
soon as either of its two limits is reached, as it did before.

## Two changes that are not Holdfast's

Two further changes are not part of the overload control.

| File | Change |
|---|---|
| `pkg/plugins/gateway/types.go`, `gateway_rsp_body.go` and their tests | a fix from AIBrix itself, pull request #3102: a streamed request is finalized on its last chunk rather than its first, which matters when every chunk carries a running usage object |
| `pkg/cache/discovery/static.go` | a static endpoints file may set annotations on a model's pods, which is what carries a pool's configuration in a deployment without Kubernetes |
