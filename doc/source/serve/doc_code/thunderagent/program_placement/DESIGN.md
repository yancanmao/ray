# Program placement and request admission for Ray Serve LLM 2.60

## Implemented extension

Install this directory in the runtime environment of every Serve node. Start a named
Ray actor implementing PlacementPolicy. The normal build_openai_app builder, model
deployment and URL stay the same. Enable the adapter through the LLMConfig of the
model that should use it:

```yaml
deployment_config:
  request_router_config:
    request_router_class: rtc_serve_placement.ProgramPlacementRouter
    request_router_kwargs:
      actor_name: request-controller
      actor_namespace: my-serving-app
```

Omit request_router_config for the native Serve configuration. No import of this
package occurs on that path. The adapter targets standard handle-based ingress.
Use the configured Serve session header for program identity. A body-only
program_id requires the ingress adapter in the next stage. With the adapter
enabled, unidentified requests use two random candidates and Serve queue probing.
This fallback does not implement Ray's locality or LoRA-specific candidate ranking.

PlacementRequest carries the Serve-generated internal request ID, session ID,
multiplexed model ID and current full replica IDs. select_replica returns one of
those IDs or None. Serve can invoke it repeatedly after rejection, membership
changes, or backoff. The base RequestRouter matches the selected replica to
the same pending request. FIFO matching would allow another request to receive
that decision. Missing policy actors, actor loss, deferral and stale IDs cause
a retry via Serve's backoff. The client may cancel. An unavailable policy can
leave identified requests waiting indefinitely. Actor names and namespaces
are operator configuration. Clients supply neither an actor nor a target.

## ThunderAgent admission contract under development

The request path is client → shared controller → model. The ingress owns each
request's lifetime, the controller owns program state and reservations, and the
router consults the placement decision. Keep the actual ThunderAgent scheduler
in the controller provider. An ingress replica or handle-local router must not
own an independent copy of the program queue.

| Operation | Owner and semantics |
| --- | --- |
| admit(app, model, program_id, operation_id) | Ingress generates an operation ID before waiting. The controller queues or returns an idempotent lease for one model replica generation. Scope program identity by app and model. |
| select_replica(snapshot) | Router consults an existing decision. A speculative attempt cannot double-charge capacity. The ingress-generated operation ID must be explicitly correlated with the downstream handle call before enabling admission. |
| finish(operation_id, outcome) | Ingress releases request accounting after complete stream consumption, downstream failure, or client cancellation, including cancellation while admission is pending. Duplicate finish is harmless. |
| release_program(app, model, program_id) | Explicit program completion releases retained state across tool gaps. Finishing one HTTP request does not release the program. |
| replica membership and KV samples | Controller versions measurements by full replica identity. A departed incarnation invalidates its decision. Re-admission before dispatch must revoke the previous reservation atomically. |

Unknown capacity must not grant a lease. Owner restart requires lease recovery or
an explicit failure of affected requests. A disconnect alone does not prove an
engine stopped generating. Settle execution capacity after downstream cancellation
is acknowledged. Business timeouts use -1 and translate to None at library boundaries.

## Acceptance stages

1. Two live Serve replicas: concurrent distinct programs reach exactly the
   requested replica, and a second turn remains on the same replica. Exercise
   deferral, stale targets, a missing provider and cancellation.
2. Standard OpenAI ingress and LLMServer: verify body/header normalization,
   operation-ID propagation, cancellation during admission and mid-stream,
   duplicate finish, and replica removal with active leases.
3. Plug in the pinned ThunderAgent scheduler; compare its event trace with
   standalone execution. Repeat the saturated SWE benchmark on native and plugin
   configurations. Results measured for the earlier HTTP gateway do not qualify
   this adapter or its future admission provider.

## Running the first acceptance test

From this directory install the optional wheel with `python -m pip install .`,
then run `python -m pytest -qs test_live_placement.py` in a fresh environment
with pytest. The test starts its own local Ray cluster and a single CPU deployment's
two replicas. It checks the actual executing
replica identities against the actor's decisions and redeploys the same application
using the native configuration. No model weights are required.

### Observed rollout behavior on 2.60.0

After same-name redeployment with native options, a previously initialized driver
handle still consulted the old policy. A fresh caller process using the same
application and deployment names reached the model without contacting the policy.
Serve caches deployment handles in the client and initializes the request router
on a handle only once. Treat enable/disable as a configuration rollout. Drain old
callers and replace ingress processes that own old handles before tearing down
the policy actor. A zero-downtime transition of all live callers needs a separate
acceptance test.

### Correlation and queue ownership

The public request ID can be supplied by the client. Use the Serve internal
request ID only to correlate retries of one handle invocation. Do not assume
the ingress invocation and its downstream model invocation share that ID.
For the next stage, the controller should issue an opaque operation token at
admission. The ingress must carry that token across the model handle hop,
overwriting any client-provided value on the trusted channel. The router must
validate its application, model and replica generation with the controller.
The session ID identifies a program across tool calls; it cannot distinguish
two concurrent operations of the same program.

Admission must take place before invoking the model handle. Serve bounds the
number of concurrent routing tasks. Deferring many program requests inside
choose_replicas can consume those slots and delay an otherwise eligible request.
A missing provider or stale placement can use router backoff as a recovery path;
the durable program queue belongs in the shared controller.

Local acceptance on 2026-11-29 used the installed Ray 2.60.0 macOS arm64
wheel. The two interleaved programs produced executing replica suffixes
`eok18f31, fd0lop07, eok18f31, fd0lop07`. The same test exercised provider
startup after submission, stale-target cancellation, ordinary calls and native
redeployment from a fresh caller. Pytest reported `1 passed in 19.51s`.
This was a CPU Serve handle test. OpenAI HTTP streaming, LLMServer, engine KV
telemetry and the pinned ThunderAgent admission implementation are later gates.
