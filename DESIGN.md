## Overview:

This document describes the design of a rate limiter for our API gateway that protects our backends from abuse and resource starvation, with per-user, per-IP, and per-API-key limits.

The design takes the architecture of Uber's Global Rate Limiter, in which each node enforces limits locally and a control plane that sees aggregated load steers it, but keeps per-node token buckets as the enforcement mechanism. Uber later replaced token buckets with probabilistic dropping. We are deliberately testing whether token buckets, driven by control-plane-assigned refill-rate shares, can avoid the problems that led Uber to move away from them, in a setting (an HTTP gateway with user, IP, and API-key limits) where deterministic rate-limit headers and hard caps matter. If the evaluation criteria in [Prior art and known risks](#prior-art-and-known-risks) are not met, we fall back to drop-by-ratio for the affected rules.

## Context:

A rate limiter is a defensive mechanism used in distributed systems to keep the frequency of an operation from exceeding a defined limit and causing server errors.

Without rate limiting, any user can bombard the server with requests, causing spikes that starve other users. The most common reason to use a rate limiter is to avoid resource starvation and improve the availability of API-based services. It also helps contain load-based denial of service (DoS) from a single source: other users aren't starved even when one client bombards the API with a large number of requests.

Another reason is preventing brute-force attacks on security-sensitive functionality like login and promo codes. Requests to these features are limited per user or per IP, so brute-force attempts become impractical.

With auto-scaling on a pay-per-use model, rate limiting also puts a cap on how far resources scale, which helps control operational costs. Without it, resources can scale out of proportion and lead to runaway bills.

This project aims to design and implement a production-ready rate limiter. The goal is both practical and educational.

## Goals & Non-Goals:

**Goals**:

1. Enforce rate limits at the API gateway per user, IP, and API key, to prevent resource starvation and load-based denial of service from a single source.
2. Limit excessive requests accurately: exact per instance for local rules, and approximate but bounded across instances for global rules (bounds are defined in [Prior art and known risks](#prior-art-and-known-risks)).
3. Keep the check fast. Proposed target: p99 added overhead under 1ms, with no network call on the request path.
4. Provide approximate global rate limiting across multiple instances through a control plane that assigns each instance a share of the limit, while enforcement stays local.
5. Reject over-limit requests with HTTP 429 and standard rate-limit headers.
6. Fail safely: a failure in the limiter, the controller, or config loading must not take down the gateway or the backend.
7. Support per-user, per-IP, and per-API-key limits through configuration, without code changes for each new rule.
8. Evaluate whether token buckets driven by control-plane-assigned shares avoid the fairness and instance-spike problems reported for per-host token buckets.

**Non-Goals**:

1. Building a full-featured rules engine or admin UI for managing rate-limiting policies.
2. Supporting complex multi-dimensional rules in the first version.
3. Implementing client-side rate limiting.
4. Achieving perfect global consistency across multiple data centers / regions.
5. Providing detailed analytics, dashboards, or billing integration based on rate limiting usage.
6. Supporting soft throttling / request queuing.
7. Mitigating large distributed attacks from many IPs. That belongs at the CDN/WAF, and this limiter complements it.

## Milestones:

|Milestone|Description|Target Date|
|---|---|---|
|Start|Write design document|Dec 19 2026|
|M1|Core rate limiting algorithm|TBD|
|M2|API gateway + per-user / per-API-key support|TBD|
|M3|Global layer: usage reports, controller, directives (observe-only first)|TBD|
|M4|Headers, error handling (429) + basic monitoring|TBD|
|M5|Load testing + fault tolerance testing + experiment validation|TBD|
|M6|Documentation + final review|TBD|

## Existing Solution:

Currently there is no way of controlling or limiting the request rate. This leaves us vulnerable to load-based denial of service from a single source, brute-force attacks, and resource exhaustion.

The current workflow is:

1. User submits a request.
2. Backend accepts it.
3. On success, the response is sent back.

This makes us vulnerable to bad actors, for example a malicious or poorly written script that sends 500 requests per second to our endpoints from a single IP. Because there is no rate limiting:

1. Backend CPU and database connections get quickly saturated.
2. Legitimate users start experiencing high latency or timeouts.
3. In the worst case, the service becomes completely unavailable.
4. We are also more exposed to brute-force attacks on both unauthenticated endpoints such as `/login` and authenticated endpoints.

This lack of protection is the core problem this design aims to solve. Large distributed attacks from many IPs are out of scope (see Non-Goals).

## Prior art and known risks:

This design is modeled on Uber's Global Rate Limiter (GRL), described in [Uber's Rate Limiting System](https://www.uber.com/gb/en/blog/ubers-rate-limiting-system/). In GRL, enforcement happens locally in each node, and a control plane (rate-limit clients in the data plane, zone-level aggregators, and controllers) collects aggregated load and pushes directives back down. GRL started with a per-node token bucket, later added a drop-by-ratio mode for large callers, and eventually consolidated on control-plane-directed probabilistic dropping, retiring token buckets. The reasons reported were unfair division of capacity among callers, premature drops on individual bursty hosts while global load was still under the limit, and the complexity of running two mechanisms side by side.

**What we keep:** local enforcement, and a control plane that steers nodes using aggregated load.

**What we change:** the enforcement mechanism. Instead of random drops, each instance runs a token bucket whose refill rate the control plane assigns.

**Why try it anyway:** our clients need deterministic `Retry-After`, `RateLimit-Remaining` and `RateLimit-Reset` values, brute-force protection wants a hard cap rather than a fixed fraction of attempts getting through, and we need burst capacity. Probabilistic dropping is a poorer fit for those requirements. We also run far fewer instances than Uber's fleet, so we don't need GRL's multi-tier hierarchy. Whether that makes Uber's problems disappear is unknown. Uber's post describes problems at its scale and for its use case, and doesn't show that this approach fails in ours. We treat each of them as a hypothesis to test.

### Known risks and how we address them:

|Problem Uber reported|Our mitigation|How we test it|
|---|---|---|
|Capacity divided unfairly among many callers (hypothesis: our mapping to instances and clients is interpreted)|Shares allocated in proportion to per-instance demand, with a floor|Many-clients-vs-one-limit load test|
|Bursty hosts dropped requests early even when global load was under the limit|Divide refill rate, not capacity|Skewed load balancer test, measuring false rejections of legitimate traffic|
|Complexity of running two mechanisms|One enforcement mechanism only. The control plane sends refill shares, not drop ratios|n/a (design constraint)|
|Enforcement lag behind real-time traffic, on the order of 2 to 3 seconds in Uber's system|The global layer covers only long-window rules. The burst rule stays local|Overshoot measurement on the burst rule|

The tests are specified in [Experiment validation](#experiment-validation).

### Evaluation criteria and off-ramp:

Thresholds are placeholders to be set from shadow-mode data. The structure is fixed now.

The experiment succeeds if, for the global-scope (sustained) rule, after tuning:

1. **Overshoot:** the admitted rate for a hot key stays within **X%** of its limit, measured after 3 sync intervals, across N instances.
2. **False rejections:** under a skewed load balancer, legitimate traffic below the limit sees at most **Y%** rejections.
3. **Latency and cost:** the added check latency stays within the Goal 3 target, and report and directive sizes stay within their caps.
4. **Controller outage:** an outage costs no availability, and accuracy degrades only to the default-share bound.

**Off-ramp:** if these are not met after tuning (hot-key threshold, sync interval, share floor), we switch the sustained rule to drop-by-ratio. Local token buckets stay for the burst rule and for computing rate-limit headers. Key extraction, all-or-nothing consumption, and the 429 behavior are unchanged either way.

## Proposed Solution:

**High Level Architecture**: ![[Pasted image 20261216103436.png]]

Components (Go repo: pure limiter core package, gateway binary, controller binary):

- **Gateway instance:** runs the limiter: key extraction, in-memory token buckets, a small table of directives, and a background reporter. Enforcement never waits on the network.
- **Controller (global layer):** receives usage reports for hot keys, computes per-instance shares, and returns directives. Holds only soft state. Communicates with instances over gRPC/protobuf authenticated with a shared bearer token.
- **Config file:** a local YAML file on each binary, polled every 2 seconds.

**Detailed Design**:

1. **Identification keys**:
    - An **identity key** is an identity type plus a value, e.g. `user:123`, `ip:203.0.113.7`, `apikey:abc`.
    - Supported identity types:
        - `user`: preferred when the request is authenticated.
        - `ip`: always available, so it serves as the fallback and as additional protection.
        - `apikey`: used when the request carries one.
    - A single request can produce several identity keys (an authenticated request with an API key yields all three). Each key is checked against every rule that applies to its identity type.
    - The IP is taken from the connection source. `X-Forwarded-For` is only trusted when the immediate peer is a known proxy or load balancer. IPv6 addresses are keyed by /64.
    - Unauthenticated endpoints such as `/login` have no `user` key, so they are limited by `ip` only.
    - Raw identity values stay local to the instance. Reports, directives, and controller state identify a key only by a **key token**: an opaque HMAC-derived token of the identity key (cluster secret). Logs carry at most a truncated key token. Raw IPs, user IDs, and API keys are never sent to the controller or logged.
2. **Rate limiter rules / configuration**:
    - We support multiple simultaneous limits. For this design we enforce two rules at once: a short-window burst rule and a longer-window sustained rule. A request is allowed only if every applicable bucket has a token (with the pre-auth read-only check described in item 6).
    - Each rule names exactly one identity type (`user`, `ip`, or `apikey`), has a capacity, a refill rate, a scope, an optional list of endpoint matchers, and a mode (`off`, `shadow`, `enforce`). An endpoint matcher is an exact path or a path prefix matched against the normalized request path (no query string); a rule with no matchers applies to all endpoints. Every matching rule applies; there is no first-match.
    - Rules and modes live in a local YAML config file on each binary, polled every 2 seconds. A valid reload swaps atomically; an invalid reload is rejected and the last good config stays active. At startup, missing or invalid config leaves the gateway running with no rules (fail-open) and the controller in `off`, with error logs and alerting. A config service is deferred.
    - Scope:
        - `local`: every instance enforces the full rule independently. With N instances the effective limit can approach N times the configured one. We accept this for short windows.
        - `global`: the control plane assigns each instance a share of the refill rate (see item 5).

|Rule|Capacity (tokens)|Refill rate|Scope|
|---|---|---|---|
|Burst protection|10|10 tokens / second|local|
|Sustained limit|100|100 tokens / minute (~1.67/s)|global|

```
- These numbers are configurable placeholders to be tuned from shadow-mode traffic data. Limits apply per identity key, and IP limits need to be higher than per-user limits because many legitimate users can share one IP.
- A rule's refill window is the time an empty bucket takes to refill to capacity (capacity / refill rate). Config validation only allows `scope: global` for rules whose refill window is at least 10x the sync interval. With a 1-second sync interval, the sustained rule qualifies and the burst rule doesn't.
- A static IP allowlist of source CIDRs exempts requests from rules on the `ip` identity key only; user and API-key rules still apply.
```

3. **Algorithm choice:** Token bucket
    - Each bucket stores a token count and a last-refill timestamp (O(1) state per key), and refills lazily when it is checked, with no timers.
    - Capacity (burst) and refill rate (sustained) are separate parameters.
    - For global rules, capacity is kept undivided across instances while only the refill rate is split (see item 5).
    - Bucket state is deterministic, which gives exact `Retry-After`, `Remaining`, and `Reset` values and a hard cap for brute-force protection.
    - Each instance enforces in memory with no per-request coordination, so the enforcement path stays simple, low-latency, and resilient.
    - The control plane never sits on the request path. It only adjusts refill rates (see item 5).
    - This choice is the subject of the experiment described in [Prior art and known risks](#prior-art-and-known-risks).
4. **Storage**:
    - Token bucket state is held in memory on each instance, keyed by `(rule, identity key)`. The bucket table is bounded (configurable, default cap 100,000 buckets per instance) and evicts the least-recently-used bucket at the cap, incrementing `ratelimit_evictions_total`; a recreated bucket starts full. Memory and cardinality behavior are load-tested in M5.
    - No persistent or shared storage is required for the buckets themselves. Buckets start full after a restart, rolling deploy, or eviction.
    - The controller holds only soft state, keyed by `(rule, key token)`: recent usage reports and computed shares, rebuilt from reports within a few sync intervals.
5. **Global layer (control plane)**:
    
    With N instances and independent buckets, a client whose requests are spread across instances can get up to N times its limit. For rules with `scope: global`, the global layer corrects this by assigning each instance a share of the key's refill rate. It is never on the request path. All values marked _proposed_ are starting points to tune.
    
    - **Protocol and authentication:** instances and the controller communicate over gRPC/protobuf using one unary RPC per sync interval: the request carries the instance ID and its hot-key report; the response carries directives and the current N. A shared bearer token in gRPC call metadata authenticates instances. The RPC deadline is well under the sync interval (_proposed_: 500ms with a 1s interval); a failed or late call is a missed interval and is never retried on the request path.
    - **Instances and liveness (N):** each instance has a configured instance ID and sends a report every sync interval even when it has no hot keys (an empty report is a heartbeat). The controller treats instances seen within 3 sync intervals as live, computes N from that set, and returns N in each response. Instances cache the last known N and use a configurable `instance_count_hint` at startup (default 1) until the first successful exchange. Scale-out/scale-in changes N within about 3 intervals.
    - **Bucket parameters:** for a global rule, an instance's bucket has the full capacity C and a refill rate of `share × R`, where R is the rule's refill rate. The shares for a key sum to 1 across instances. The default share is `1/N`, where N is the number of live gateway instances.
    - **Divide refill rate, not capacity:** splitting capacity would turn a burst of 10 across 5 instances into 2 tokens each, and legitimate clients under the limit would be rejected whenever requests land unevenly. Keeping capacity undivided means that after an idle period a client can briefly exceed the limit by up to about N times the capacity, but the sustained rate stays correct. This post-idle burst is accepted for v1 and measured in M5.
    - **Reporting (instance to controller):**
        - Every sync interval (_proposed_: 1s), each instance reports usage for its **hot keys only**, keyed by `(key token, rule)`: allowed and rejected counts since the last report. Rejections are included because they are a demand signal. Raw identity values are never sent.
        - A hot key is an identity key on an instance whose bucket is below 50% of capacity (_proposed_) or that rejected a request since the last report. It stops being hot after the bucket has stayed above the threshold for 3 intervals.
        - Reports are capped at the top `K_report` hot keys by that instance's demand (_proposed_: `K_report` = 1,000). Keys beyond the cap stay on default shares on that instance.
        - Cold keys cost nothing. This keeps control-plane traffic bounded no matter how many keys exist, including during a cardinality attack.
    - **Share computation (controller):**
        - For each `(key token, rule)`, demand per instance is a smoothed (EWMA, _proposed_ time constant: 3 intervals) sum of allowed + rejected counts. D is the total demand across live instances.
        - `share_i = max(floor, demand_i / D)`, then renormalized so the shares sum to 1. The floor (_proposed_: 10% of the default share) lets an instance with no recent demand still refill. If D is 0, shares are `1/N`.
        - When total demand is below the limit, each instance's refill rate is approximately at least its own demand, so legitimate traffic isn't throttled. When demand exceeds the limit, every instance is throttled by the same fraction, R/D. In steady state this is the fraction drop-by-ratio would drop, but applied deterministically through refill rate.
    - **Directives (controller to instance):**
        - A directive is `(key token, rule, share, ttl)`. Directives for the controller's `K_directive` hottest keys by aggregate demand (_proposed_: `K_directive` = 1,000) are returned in each response, including keys the instance hasn't seen. An instance's directive table is bounded by `K_directive`. If traffic shifts to that instance, its bucket is already adjusted.
        - TTL is 3 sync intervals (_proposed_). Applying a new share only changes the bucket's refill rate: the bucket refills at the old rate up to now, then switches.
    - **Failure behavior:**
        - No request ever waits on the controller.
        - If the controller is unreachable, instances keep applying the last directives until their TTL expires, then fall back to default shares (`limit/N`) for every global rule. Accuracy degrades. Availability does not. There is no fail-open fallback for global rules on controller outage; an operator who wants traffic to pass during a skewed-load outage can set the rule to `shadow` in config.
    - **Controller state and availability:** state is soft, keyed by key tokens, and rebuilt from reports within a few sync intervals. v1 runs a single active controller with no leader election or HA, supervised with fast restart. Controller outage costs no availability and degrades accuracy only to the default-share bound.
    - **Controller modes** (set in controller config): `off` (skip share computation; instances use default shares), `observe` (compute and log shares, but send no share directives; instances use default shares), `apply` (compute and send directives).
6. **Request processing flow**:
    - A request arrives at the gateway.
    - Extract the IP identity key from the connection source (or trusted `X-Forwarded-For`). If the source is in the IP allowlist, rules on the `ip` identity key are skipped; rules on `user` and `apikey` still apply.
    - Pre-auth stage: perform a read-only (no-consume) check of applicable `ip` rules so `/login` and costly authentication/API-key validation are protected early. A request with an empty applicable IP bucket is rejected 429 here.
    - Authenticate / validate credentials. Attach `user` and/or `apikey` identity keys only after successful validation, so unvalidated credentials never create buckets.
    - Match rules: every rule whose identity type matches and whose endpoint matcher (exact path or path prefix against the normalized path without query; none = all endpoints) matches applies.
    - Post-auth stage: perform one authoritative all-or-nothing check across all applicable buckets for every matching rule and identity key, including the IP bucket. Find or create each bucket; a new bucket for a global rule starts with the refill rate from the directive held for `(rule, key token)`, or the default share if there is none.
    - If every bucket has at least one token, consume one token from each and allow the request. If any bucket is empty, reject with 429 and `Retry-After`, and consume nothing.
    - Allowed and rejected counts on global-rule buckets are incremented in memory. The background reporter reads them off the request path.
    - Shadow rules use the same bucket simulation: would-be-allowed requests consume a token, would-be-rejected requests do not, but every request passes, no 429 is sent, and shadow rules contribute no rate-limit headers. Would-rejections are logged and counted in `ratelimit_would_reject_total`. Switching a rule `shadow` -> `enforce` carries over bucket state; a rule in `off` has no buckets or checks.
    - Only an allowed request continues to the application.
7. **Client response**:
    
    _Allowed requests_ pass through to the application, and the response carries rate-limit headers derived from the selected bucket.
    
    _Rejected requests_ get `429 Too Many Requests` with:
    

|Header|Value|
|---|---|
|`Retry-After`|Whole seconds, rounded up, until the request could succeed: the ceiling of the longest wait among all empty buckets, since every bucket must have a token.|
|`RateLimit-Limit`|Capacity of the selected bucket.|
|`RateLimit-Remaining`|Tokens left in the selected bucket, rounded down (0 on a rejection).|
|`RateLimit-Reset`|Whole seconds, rounded up, until the selected bucket is full again.|

```
- The selected bucket is chosen by fill ratio (`tokens / capacity`), not absolute tokens. On an allowed request it is the bucket with the smallest fill ratio (ties broken deterministically by rule ID); on a rejected request it is the empty bucket with the longest wait, ties broken by smallest fill ratio.
- Header values describe the instance-local bucket the request hit. For a global rule, `RateLimit-Limit` is that bucket's full capacity C and `RateLimit-Reset` is the time for that bucket to refill at its current shared refill rate; `RateLimit-Reset` means time-to-full, not a fixed-window reset.
- A rejected request consumes no tokens, so a client that retries immediately doesn't extend its own lockout.
- The response body is a small JSON error (`{"error": "rate_limited", "retry_after": 3}`). It never exposes which key, rule name, or other internal identifiers triggered the limit. The headers do reveal the applicable limit, which is intentional so well-behaved clients can back off.
- If the limiter itself fails and the request is let through (fail-open), no rate-limit headers are added. If no enforced rule applies (including IP-allowlisted requests with only IP rules matching), the request passes with no rate-limit headers; shadow rules never contribute headers.
- Header names are the IETF draft names `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset`, plus `Retry-After` on 429. No `X-RateLimit-*` aliases and no `RateLimit-Policy` header in v1.
```

## Alternative Solutions:

**Algorithms**:

|Algorithm|How it works|Pros|Cons|Verdict|
|---|---|---|---|---|
|Fixed window counter|Count requests per key per time window|Simplest, O(1) state|Up to 2x the limit can pass around a window boundary|Rejected: boundary bursts defeat burst protection|
|Sliding window log|Store a timestamp per request|Exact|Memory grows with the limit (up to 100 timestamps per key at 100/min), costly at scale|Rejected: memory cost|
|Sliding window counter|Weighted blend of current and previous window counts|O(1) state, smooth|Approximate, no explicit burst capacity|Runner-up|
|Leaky bucket|Constant outflow rate|Smooth output|As a queue it adds latency (queuing is a non-goal); as a meter it behaves like a token bucket|Rejected|
|Token bucket|Tokens refill at a fixed rate up to a capacity|O(1) state (tokens + last-refill timestamp), lazy refill with no timers, burst capacity and sustained rate are separate parameters|Allows bursts up to capacity|Chosen (as a mechanism under evaluation, see Prior art)|

**Where enforcement lives**:

|Option|Pros|Cons|Verdict|
|---|---|---|---|
|Local in-memory per instance, independent|Microsecond checks, no new dependency, keeps working if everything else is down|With N instances behind a load balancer the effective limit can approach N times the configured one|Rejected as the sole mechanism. Still used for the burst rule and as the fallback when the controller is unavailable|
|Central store (e.g., Redis with an atomic script)|Exact global limits|Network hop on every request, new hard dependency, hot-key risk, still needs a fail-open policy|Rejected for v1|
|Local token buckets + control-plane-assigned refill shares (this design)|Deterministic headers and hard caps, burst capacity, no network call on the request path, accuracy close to global for hot keys|Needs a controller, sync lag of a few intervals, failure modes to design. This is the approach Uber moved away from|Chosen (experiment, see Prior art)|
|Local enforcement + control-plane drop ratio (Uber GRL's final design)|Proven at Uber's scale, one simple directive per key, no per-instance fairness problem|Random drops: no meaningful `Retry-After` or `Remaining`, lets a fixed fraction of brute-force attempts through, no burst capacity|Fallback if the evaluation criteria fail|
|Local buckets + periodic counter sync or token leases from a central store|Better accuracy than independent buckets|Counter sync gives stale data and slow reaction to spikes (Uber ruled it out for this reason). Leases need a central store on or near the path|Rejected|
|Consistent-hash routing by key to one owner instance|Exact without a central store|Needs a routing layer, rebalancing when instances scale|Deferred|

How this differs from periodic counter sync: instances never merge token counts. They report demand for hot keys, and the controller returns refill-rate shares. A stale directive only moves an instance's refill rate. It never stops local enforcement.

**Build vs. buy**:

|Option|Notes|
|---|---|
|Gateway built-ins (e.g., Envoy local/global rate limiting, NGINX `limit_req`, Kong rate-limiting plugin)|Likely covers single-key limiting out of the box. May not support all-or-nothing consumption across several keys or our exact header semantics. Not used in v1: the design ships self-contained Go binaries; revisit if an existing gateway is adopted.|
|Managed CDN/WAF rate rules|Best place to absorb volumetric and distributed attacks. Coarse (mostly per-IP). Complements this design, doesn't replace it.|
|Token bucket library in our language|Saves the refill math. We still need keying, eviction, multi-bucket consumption, config reload, and headers.|

**Why build anyway:** the project goal is explicitly "practical and educational," multi-key atomic consumption plus custom headers are not guaranteed to be available off the shelf, and testing control-plane-directed token buckets is itself a goal (see Prior art). v1 is a pure limiter core package plus minimal gateway and controller binaries in Go, with no dependency on an existing gateway's rate-limit primitives.

## Testability, Monitoring and Alerting:

### Testability

The limiter core should be pure logic: the clock is injected, there is no I/O, and config loading is separate. The controller's share computation is also a pure function (reports in, shares out). That makes every test below deterministic.

**Unit tests**

- Refill math: lazy refill, capped at capacity, never negative, and a backwards clock jump yields zero elapsed time rather than negative.
- All-or-nothing: if any bucket is empty, none are consumed.
- `Retry-After` is the ceiling of the longest wait among empty buckets.
- Key extraction: `X-Forwarded-For` honored only from known proxies, IPv6 collapsed to /64, no `user` identity key on unauthenticated requests.
- Selected bucket and headers: chosen by fill ratio, not absolute tokens; allowed vs. rejected selection and deterministic tie-breaks.
- Shadow rules: would-be-allowed consumes and would-be-rejected does not; no rejection or headers; bucket state carries over when switched to `enforce`.
- IP allowlist exempts `ip` rules only; user and API-key rules still apply.
- Auth pipeline: pre-auth IP check is read-only; post-auth check is atomic; unvalidated credentials create no buckets and auth failures consume no tokens.
- Key tokens: reports and directives contain HMAC-derived tokens, never raw identity values.
- Config: invalid rules are rejected and the last good config stays active, including `scope: global` on a rule whose refill window is too short; missing or invalid startup config leaves the gateway running with no rules and the controller in `off`.
- Share computation: shares sum to 1, the floor is respected, zero demand gives `1/N`, total demand under the limit never reduces an instance below its own demand (approximately), over-limit demand is throttled proportionally.
- Directives: TTL expiry reverts to the default share, and applying a new share mid-bucket does not change the current token count.

**Property tests**

- For any request sequence over a period T, allowed requests ≤ capacity + refill rate × T.
- Tokens always stay within [0, capacity].
- A rejected request never changes bucket state.
- For any reports, the computed shares for a key sum to 1 and none falls below the floor.

**Concurrency tests**

- Many threads hammering one key and one multi-key set: the allowed total stays within the bound, no deadlocks (lock ordering), clean under a race detector.
- Directive updates applied while checks are running.

**Integration tests**

- End-to-end 429 body and headers, allowed-response headers, fail-open passthrough with no rate-limit headers, allowlist behavior, and shadow rules contributing no headers.
- Instances plus a controller over gRPC: reports use key tokens, directives propagate, N updates after scale events, and an instance applies directives within the TTL.

**Load tests (M5)**:

|Scenario|What we learn|
|---|---|
|Microbenchmark of a single check|Added overhead, proposed target p99 < 1ms|
|Sustained load at expected peak RPS|Throughput, CPU, tail latency|
|1M+ unique keys|Memory per bucket, eviction behavior|
|Cardinality attack (many fake IPs/keys)|Memory stays bounded, report size stays capped|
|Single hot key|Lock contention|
|Config reload under load|No latency spike, no dropped state|
|N instances behind a load balancer|Measured overshoot versus the configured limit|
|Post-idle global burst|Observed post-idle burst vs. expected bound of about N × capacity|

**Fault injection**

- Config file missing or invalid at startup and on reload: safe defaults at startup, last good config retained on reload.
- Controller down: instances keep the last directives until the TTL, then fall back to default shares (`limit/N`). No request-path errors and no header changes. Verify accuracy degrades only to the default-share bound and the stale-directive alert fires.
- Controller restarts: shares are rebuilt from reports within a few sync intervals.
- Reports lost or delayed.
- Controller RPC timeouts, late responses, and auth failures: treated as missed intervals with no request-path impact.
- Instance count changes (scale out / scale in): `N` and default shares update.
- Limiter throws an error (expect fail-open and a counted event).
- Memory pressure at the bucket cap.
- Instance restart (buckets reset to full).
- Clock jump.

### Experiment validation

Each risk from [Prior art and known risks](#prior-art-and-known-risks) gets a test with a pass/fail threshold. X and Y are the placeholders from the evaluation criteria.

|Test|Setup|Measurement|Pass|
|---|---|---|---|
|Skewed load balancer|Legitimate clients at about 80% of the limit, with the load balancer skewed (e.g., 70/10/10/10 across 4 instances)|False rejection rate|≤ Y%|
|N-instance overshoot|One client at 3x the sustained limit, spread evenly across N instances|Admitted rate after 3 sync intervals|Within X% of the limit|
|Many clients, one limit|Many keys, each between 50% and 150% of its limit|Per-key admitted rate vs. limit, and false rejections under limit|Within X% of the limit, false rejections ≤ Y%|
|Burst-rule overshoot|Burst rule is local, so measure overshoot across N instances|Admitted rate vs. limit|Recorded and documented. Expected at most about N times|
|Post-idle global burst|Client idle long enough for buckets to fill, then bursts across N instances|Admitted burst above capacity|Recorded and documented; expected up to about N times capacity|
|Convergence|Step change in demand on one key|Intervals until shares settle|Within a small number of intervals (set after shadow mode)|
|Controller outage|Kill the controller under load|Latency, availability, accuracy|No latency or availability impact, accuracy within default-share bound|

### Monitoring

Metric labels use rule and outcome only. Never label by user, IP, or key, to avoid cardinality blowups.

|Metric|Purpose|
|---|---|
|`ratelimit_decisions_total{rule,outcome}`|Allowed vs. rejected per rule|
|`ratelimit_would_reject_total{rule}`|Shadow-mode decisions (rollout)|
|`ratelimit_check_duration_seconds` (histogram)|Added latency|
|`ratelimit_active_buckets`, `ratelimit_evictions_total`|Memory and cardinality health|
|`ratelimit_failopen_total{reason}`|Times protection was bypassed|
|`ratelimit_config_version`, `ratelimit_config_reload_failures_total`|Config health and instance skew|
|`ratelimit_global_sync_age_seconds`|Time since the last successful report/directive exchange|
|`ratelimit_directives_stale`|Whether an enabled global rule has gone more than 10 sync intervals without a successful exchange|
|`ratelimit_hot_keys`, `ratelimit_directives_active`|Size of the coordinated key set and the directive table|
|`ratelimit_controller_instances_reporting`|Controller-side: how many instances are reporting|
|`ratelimit_global_overshoot_ratio{rule}` (histogram)|Experiment metric: admitted rate vs. limit for hot keys, observed per interval|

**Logging:** sampled structured log lines on rejection, with rule ID, key _type_, endpoint, and a truncated key token. Never log raw IPs, user IDs, or API keys. Logs are JSON lines on stdout shipped by the deployment's log collector to an S3 bucket with a 30-day lifecycle retention (configurable). Key tokens are pseudonymous; per-offender analysis belongs in logs, not metrics.

**Dashboards:** one operational dashboard (decisions, latency, fail-open, buckets, config, global layer health). Usage analytics stays a non-goal.

### Alerting

Thresholds are _proposed_ and should be tuned after shadow mode.

|Alert|Condition|Severity|Meaning|
|---|---|---|---|
|Limiter failing open|`failopen_total` > 0 sustained 5 min|Page if > 15 min|Protection is off|
|Check latency high|p99 > 1ms for 10 min|Warn|Contention or leak|
|Rejection spike|Rejected share on a rule > 20% for 5 min|Warn|Attack, buggy client, or a rule that's too tight|
|Decisions drop to zero|No decisions while gateway traffic continues|Warn|Limiter bypassed or metrics broken|
|Buckets near cap / evictions rising|> 80% of cap or sustained evictions|Warn|Cardinality attack or cap too low|
|Config stale or skewed|Reload failing or version differs across instances > 10 min|Warn|Instances enforcing different rules|
|Directives stale|`global_sync_age_seconds` > 10 sync intervals for 5 min|Warn|Instances are on default shares, global accuracy is degraded|
|Instances not reporting|`controller_instances_reporting` below the live instance count for 5 min|Warn|Some instances are missing from share computation|
|Overshoot above criteria|`global_overshoot_ratio` p95 > 1 + X for 10 min|Warn|Experiment criterion violated in production, consider the off-ramp|

## Phased rollout:

Every rule has a mode in config: `off`, `shadow` (simulate buckets and log would-rejects, never reject, no headers), or `enforce`. The controller has its own mode: `off` (no share computation), `observe` (compute and log shares, send no directives), or `apply`. Changing a mode needs a config refresh (seconds), not a deploy. This is also the kill switch, available per rule and globally.

|Phase|Scope|Duration (proposed)|Exit criteria|Rollback trigger|
|---|---|---|---|---|
|0. Ship dark|Code deployed, all rules `off`, controller `off`|n/a|Deploy is clean, metrics visible|n/a|
|1. Shadow|All rules `shadow` on a canary instance, then all instances. Controller in `observe`|1-2 weeks|Would-reject traffic reviewed by hand, false positives understood (NAT'd offices, health checks, partners, internal services), limits tuned, overhead within target, computed shares reviewed against actual per-instance traffic|Any measurable latency regression|
|2. Enforce `/login` by IP|Canary instance, then 100%. Global rules run on default shares (`limit/N`), controller not applied|1 week|No complaints, rejection rate matches shadow data|Spike of 429s on known-good clients|
|3. Enforce authenticated endpoints|API endpoints: per-user and per-API-key rules, plus a generous IP rule. Controller still not applied|1-2 weeks|Same as above|Same as above|
|4. Enable directives (experiment gate)|Controller to `apply` for the sustained rule, canary instances first, then all|1-2 weeks|Evaluation criteria in [Prior art and known risks](#prior-art-and-known-risks) met in load tests and in observe-mode data|Overshoot or false rejections beyond the criteria|
|5. Default rule everywhere|Remaining endpoints|Ongoing|Stable for 2 weeks|Same as above|

`/login` goes first because it's the motivating abuse case, it's unauthenticated, and legitimate volume per IP is low, so limits can be tight with little risk.

**Before each enforce step:** notify known API consumers and partners, document the headers and 429 behavior, and agree on how internal callers are handled.

**Rollback:** set the affected rule to `shadow` or `off`, or the controller to `off` or `observe`, via config. Instances revert to default shares. State is in-memory, so nothing needs cleaning up. If the criteria fail persistently after tuning, take the off-ramp described in Prior art.

## Remaining Tuning and Operations:

All blocking design questions are resolved; decisions are reflected in the sections above and in `docs/adr/`.

- Placeholder rule values and tuning knobs (rule limits, hot threshold, sync interval, `K_report`, `K_directive`, share floor, directive TTL, controller hot-state expiry, EWMA smoothing, bucket cap, `instance_count_hint`) remain configurable and are tuned from shadow-mode data.
- Evaluation thresholds X and Y are set from shadow-mode data before the experiment gate.
- Who owns/operates the controller and paging assignments is an ops/deployment task; the S3 bucket lifecycle policy implements the 30-day log retention.
- Credential stuffing across many IPs remains out of scope per Non-goal 7; it is delegated to the CDN/WAF.
