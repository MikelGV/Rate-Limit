## Rate limiter
----

RateLimit is a rate limiter built in golang (or maybe c++) 

**Main Goal**
1. Desing the rate limiter.
2. Build it in a day (this should be the easiest part). 
3. Practice some coding and practice system design.

**Cool things that can come out of this**
1. Write a blog post of the process of designing it and building it. 
2. Write an indepth blog post where you dive deeper in each task.

**Workflow**
Branching, releases, and versioning follow the git flow in [`docs/git-flow.md`](docs/git-flow.md).

**Documentation**
- [Client contract](docs/client-contract.md): headers, 429 body, retry behavior, omitted headers.
- [Configuration reference](docs/configuration.md): gateway and controller schemas, validation, identity extraction, reload behavior, flags.
- [Operations](docs/operations.md): logging/privacy, S3 retention, metrics, dashboard, proposed alerts.
- [Rollout and off-ramp runbook](docs/rollout-runbook.md): phases, rollback via modes, controller outage, drop-by-ratio contingency.
- [Final review](docs/final-review.md): M6 acceptance evidence and spec verification.
- [M5 validation results](docs/m5-results.md): load, fault, and experiment measurements.
- [Design](DESIGN.md), [glossary](GLOSSARY.md), and [ADRs](docs/adr/).

## Request identity

The gateway extracts an `ip` identity key from every request (IPv6 keyed by /64, `X-Forwarded-For` honored only from `trusted_proxies`). Credentials are validated by a stub validator that trusts `Authorization: Bearer <user>` and `X-API-Key: <api-key>`; after successful validation it attaches `user` and `apikey` identity keys. A request with an API key produces all three keys (a standalone API key is also its own user principal).

Source CIDRs in `ip_allowlist` skip rules on the `ip` identity key only; `user` and `apikey` rules still apply. Every matching rule is checked atomically, and rate-limit headers describe the selected bucket (smallest fill ratio on allowed requests, longest-wait empty bucket on rejected requests).

## Bucket table, config resilience, and fail-open behavior

- The bucket table is in memory per instance and bounded by `bucket_cap` (default 100,000). At the cap, the least-recently-used bucket is evicted; a recreated bucket starts full. `gateway.Stats()` exposes `ActiveBuckets` and `Evictions`.
- Restarts and rolling deploys reset buckets to full. For local rules, N instances (including old and new instances serving side by side during a rolling deploy) can admit up to about N times the configured limit.
- The config file is polled every 2 seconds. A valid reload swaps rules and `bucket_cap` atomically as one snapshot. An invalid reload is rejected and the last good config remains active; no partial rules or `bucket_cap` changes apply.
- Missing or invalid config at startup leaves the gateway running with no rules and emits a structured `ERROR` log (`reason=config_unavailable` or `reason=invalid_config`) for alerting.
- A limiter internal error fails open: the request passes to the upstream with no rate-limit headers, `gateway.Stats().FailOpenTotal` increments, and an `ERROR` log with `reason=limiter_error` is emitted.

## Rule modes and shadow rollout

- Each rule has a `mode`: `off` (no buckets and no checks), `shadow` (simulate the token bucket without rejecting or adding headers), or `enforce` (default). Modes can be changed by config reload without a deploy.
- Shadow rules use the same bucket math as enforcement: a would-be-allowed request consumes a token, a would-be-rejected request consumes none, and the request always passes. Shadow rules never contribute rate-limit headers; only enforced rules affect response headers and rejections.
- Switching a rule from `shadow` to `enforce` carries over its simulation buckets, so enforcement starts without a reset burst.
- Shadow would-rejections are counted in `ratelimit_would_reject_total{rule}` and emit sampled structured logs with `rule_id`, `identity_type`, `endpoint`, a truncated `key_token`, and `mode=shadow`.


## Global rules and controller

- Rules may set `scope: global`. A global rule is accepted only when its refill window (`capacity / refill_rate`) is at least 10x the configured `sync_interval` (default `1s`). Invalid global rules reject the config, just like other invalid rules.
- Each gateway config has an `instance_id`, an `instance_count_hint` (default 1), and a `controller` block (`address`, `token`, `timeout`). The timeout is a sub-interval RPC deadline (default `500ms`, or half the sync interval when that is smaller).
- A separate controller binary (`cmd/controller`) reads its own YAML config (`controller.example.yaml`): `mode` (`off`, `observe`, or `apply`), `listen`, shared bearer `token`, and `sync_interval`. A missing or invalid controller config leaves it in `off` with an error log and rejects exchange calls, rather than serving unsafe state. The controller re-reads its config every 2 seconds and applies mode changes without a restart: `off` skips share computation, `observe` computes and logs shares without sending directives, and `apply` computes and sends directives. `listen`, `token`, `sync_interval`, and the share-computation tunables are fixed at startup; an invalid reload keeps the last good config.
- The control-plane contract is `proto/control/v1/control.proto` (generated code in `internal/controlpb`): one unary `Exchange` RPC per sync interval carrying the instance ID and a hot-key `Report` (empty for a heartbeat), returning the live instance count `N` and any directives. Calls use `authorization: Bearer <token>` gRPC metadata.
- The controller counts instances seen within 3 sync intervals as live and returns `N` in every response. Before the first successful exchange an instance uses `instance_count_hint`; afterward it caches `N`, and scale events update it within about 3 sync intervals.
- Global-rule buckets keep the full capacity `C` and refill at `(share) * R`, using the default share `1/N` when no live directive exists. Directives received in a response replace the instance's directive table and expire after their TTL. Applying a rate change refills at the old rate up to that moment, then switches; current tokens are unchanged.
- Hot-key reporting is off the request path. Each instance counts allowed and rejected requests for global-rule buckets in memory, and the background reporter sends the hot keys at each sync interval. A key is hot while its fill ratio is below `hot_key_threshold` (default `0.5`) or it rejected a request since the last report, and it stops being hot after `hot_key_cooldown_intervals` (default `3`) reports above the threshold. Reports are capped at the top `k_report` keys by local demand (default `1,000`); keys beyond the cap stay on the default share on that instance.
- The controller smooths per-instance demand with an EWMA (`ewma_intervals`, default `3`), computes `share_i` proportional to demand with a floor of `share_floor` times the default share (default `0.1`, so 10% of `1/N`), and renormalizes to 1. Zero aggregate demand yields `1/N`. It returns directives for the `k_directive` hottest keys by aggregate demand (default `1,000`), including keys the receiving instance has not seen, with a TTL of `directive_ttl_intervals` (default `3`).
- RPC timeouts, late responses, and authentication failures are missed intervals: they are logged and leave the cached `N`, directives, and request path untouched. Gateway requests never wait on the controller. The background reporter runs every sync interval while `Gateway.Run` is active.
- If the controller is unreachable, instances keep applying their last directives until each TTL expires, then fall back to the default share `1/N` for every global rule (default-share fallback). There is no fail-open for global rules on outage: request availability and the header contract are unaffected, while header values track the current share and global accuracy degrades to the default-share bound. A controller restart rebuilds soft state from reports within a few sync intervals.

## Observability and privacy-safe logging

- Metrics are exposed in Prometheus text format by `gateway.Metrics()` and `gateway.MetricsHandler()` (the gateway binary serves `/metrics` on `--metrics-listen`, default `:9090`). Metric labels are limited to `rule`, `outcome`, and fail-open `reason`; identity values are never labels.
- Metrics include `ratelimit_decisions_total{rule,outcome}`, `ratelimit_would_reject_total{rule}`, the `ratelimit_check_duration_seconds` histogram, `ratelimit_active_buckets`, `ratelimit_evictions_total`, `ratelimit_failopen_total{reason}`, `ratelimit_config_version`, `ratelimit_config_reload_failures_total`, `ratelimit_hot_keys`, `ratelimit_directives_active`, `ratelimit_global_sync_age_seconds`, `ratelimit_directives_stale` (1 when the gateway has a controller client and a non-`off` global rule, and sync age exceeds 10 sync intervals), and the `ratelimit_global_overshoot_ratio{rule}` histogram (per-interval admitted rate vs. effective limit for hot global-rule keys).
- The controller binary serves its own `/metrics` on `--metrics-listen` (default `:9092`) with `ratelimit_controller_instances_reporting`, the number of gateway instances seen within the controller liveness window.
- Rejections emit sampled structured JSON logs with `rule_id`, `identity_type`, `endpoint`, and a truncated `key_token`. The sample rate is `rejection_log_sample_rate` in config (default `1`, all rejections). Raw IPs, user IDs, and API keys never appear in logs or metrics.
- Key tokens are hex HMAC-SHA256 tokens of the identity key using the shared cluster secret (`cluster_secret` in config or `--cluster-secret` / `RATELIMIT_CLUSTER_SECRET`), so they are deterministic per secret and opaque. Logs only include the first 16 hex characters.

## M5 load, fault, and experiment validation

- `cmd/m5` is the repeatable M5 harness. It drives the assembled gateway and controller in-process, using deterministic virtual clocks for the load and experiment scenarios (plus wall-clock timing for the single-check and sustained-load scenarios), and records each measured value with PASS/FAIL against configurable thresholds.
- Run the full suite (including 1,000,100 unique keys) and write the report:

  ```sh
  go run ./cmd/m5 -markdown docs/m5-results.md -json /tmp/m5-results.json
  ```

  Run one scenario with `-scenario <name>`. Threshold defaults are placeholders: X (`-x`, default 10%), Y (`-y`, default 5%), p99 (`-p99`, default 1ms), convergence (`-convergence-intervals`, `-convergence-tolerance`), post-idle burst bound (`-post-idle-max`, default 4x capacity), and local burst-rule bound (`-burst-max`, default 4x limit). Workload sizes are also flags; use `-h` for the full list.
- Scenarios cover: single-check p99 microbenchmark, sustained peak RPS, 1M+ unique keys with memory/eviction evidence, cardinality attack with capped report and directive sizes, single hot-key contention, config reload under load, skewed load balancer false rejections, N-instance overshoot, many clients on one limit, local burst-rule overshoot, post-idle global burst, convergence after a demand step change, and controller outage.
- The single-check benchmark is also available as `go test ./internal/m5 -bench BenchmarkSingleCheck -benchmem`.
- Observed results, including overshoot, false rejections, latency, memory behavior, and the accepted post-idle burst bound of about N x capacity, are recorded in [`docs/m5-results.md`](docs/m5-results.md).
