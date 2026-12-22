# Rollout and off-ramp runbook

This runbook covers phased rollout, rollback via rule and controller modes, controller outage handling, and the documented drop-by-ratio off-ramp. Vocabulary follows [`GLOSSARY.md`](../GLOSSARY.md). Configuration fields are defined in [`docs/configuration.md`](configuration.md), and the client-facing behavior is in [`docs/client-contract.md`](client-contract.md).

## Modes as rollout and rollback controls

Every **rule** has a **rule mode** in gateway config:

| Rule mode | Effect |
|---|---|
| `off` | No buckets, no checks, no decisions. The kill switch for one rule. |
| `shadow` | Simulates bucket consumption; would-be-allowed consumes, would-be-rejected does not; never rejects, adds no headers, logs/counts would-rejections; simulation bucket tokens carry into `enforce`. |
| `enforce` | Enforces the rule, adds selected-bucket headers on allowed responses, and returns 429 on rejection. |

The controller has its own **controller mode** in controller config:

| Controller mode | Effect |
|---|---|
| `off` | Skips share computation and demand recording; no directives. Instances stay on **default shares** `1/N`. |
| `observe` | Computes and logs shares, sends no directives. Instances stay on default shares. |
| `apply` | Computes and sends **directives** for the hottest identity keys; instances apply **refill shares**. |

Both config files are polled every 2 seconds (gateway rules/modes and controller mode reload without a deploy). Gateway controller client `address`/`token` and controller `listen`/`token`/tunables are fixed at process start; see [`docs/configuration.md`](configuration.md#reload-behavior). Modes are the primary kill switches; no state cleanup is needed because buckets, directives, and controller state are in memory.

## Phased rollout

| Phase | Scope | Proposed duration | Exit criteria | Rollback trigger |
|---|---|---|---|---|
| 0. Ship dark | Deploy code with all rules `off`, controller `off` | n/a | Clean deploy; metrics and logs visible; config reloads working | n/a |
| 1. Shadow | All rules `shadow` on a canary instance, then all instances; controller `observe` | 1–2 weeks | Would-reject traffic reviewed by hand; false positives understood (NAT'd offices, health checks, partners, internal services); limits tuned; check overhead within target; computed shares reviewed against actual per-instance traffic | Any measurable latency regression |
| 2. Enforce `/login` by IP | Canary instance, then 100%; global rules stay on default shares, controller not `apply` | 1 week | No complaints; rejection rate matches shadow data | Spike of 429 responses on known-good clients |
| 3. Enforce authenticated endpoints | API endpoints: `user` and `apikey` rules plus a generous `ip` rule; controller still not `apply` | 1–2 weeks | Same as phase 2 | Same as phase 2 |
| 4. Enable directives (experiment gate) | Controller `apply` for the sustained **global rule**, canary instances first, then all; set X and Y from shadow data | 1–2 weeks | Evaluation criteria met in M5 load tests and in `observe`-mode data | Overshoot or false rejections beyond X/Y criteria |
| 5. Default rule everywhere | Remaining endpoints | Ongoing | Stable for 2 weeks | Same as above |

`/login` goes first because it is the motivating abuse case, is unauthenticated, and has low legitimate volume per IP, so limits can be tight with little risk.

Before each enforce step:

- Notify known API consumers and partners.
- Publish the [client contract](client-contract.md) (headers, 429 body, retry behavior, omitted headers).
- Agree how internal callers and partners are handled. Remember the **IP allowlist** skips only `ip` rules; `user` and `apikey` rules still apply. Provision internal callers with appropriate identities or adjust limits for them.
- Confirm shadow-mode metrics (`ratelimit_would_reject_total`, rejection sample logs) and computed share logs (`computed refill share`) have been reviewed.

### Applying a rollout change safely

1. Edit the affected rule `mode` in gateway config, or `mode` in controller config.
2. Wait at least one 2-second poll interval.
3. Verify `ratelimit_config_version` changed on each intended instance (for gateway rule/mode changes), `ratelimit_config_reload_failures_total` did not increase, and logs show no `reason=invalid_config` error. For controller changes, verify `controller mode changed` logs.
4. For shadow rules, monitor `ratelimit_would_reject_total{rule}` and sampled `mode=shadow` logs before switching to `enforce`.
5. For controller `apply`, watch `ratelimit_controller_instances_reporting`, `ratelimit_directives_active`, `ratelimit_global_overshoot_ratio{rule}`, and `ratelimit_directives_stale`.

An invalid config change is rejected wholesale and the last good config stays active; fix the YAML and repeat. Check `ratelimit_config_reload_failures_total` and the gateway `ERROR` logs with `reason=invalid_config`.

## Rollback via modes

Use config changes; no redeploy is needed. The config poll picks up the change within 2 seconds.

### Rule rollback

- **Stop rejecting but keep measuring:** set the rule to `mode: shadow`. Requests pass, the rule adds no headers, and simulation buckets and would-rejection metrics/logs continue. Simulation bucket tokens carry back into `enforce` later without a reset burst.
- **Stop the rule entirely:** set the rule to `mode: off`. The rule creates no buckets and makes no decisions; its buckets are pruned on reload.
- **Remove the rule:** delete it from `rules`; the reload validates the whole file and prunes its buckets.
- If only one rule is causing problems, roll back that rule without changing the controller. If the rule was the only enforced match, responses pass with no rate-limit headers.

### Controller rollback

- **Stop sending directives but keep reviewing shares:** set controller `mode: observe`. The controller logs computed shares but sends no directives. On the next successful exchange the instance receives an empty directive list, which replaces its directive table, so global rules move to default shares `1/N` immediately on that exchange. If exchanges fail during the change, instances keep existing directives until TTL expiry, then fall back to default shares.
- **Stop share computation entirely:** set controller `mode: off`. It skips computation and returns `N` with no directives. Instances likewise clear directives on the next successful exchange and revert to default shares.
- **Keep the controller alive when rolling back:** `off` and `observe` still authenticate exchanges and return `N`, so instances keep liveness and default shares instead of seeing stale sync metrics. Prefer these to killing the controller for an orderly rollback.

### Full kill switch

- Set all rules to `off` (or `shadow`) in gateway config and the controller to `off` in controller config.
- Confirm the gateway passes traffic without rate-limit headers and the controller stops sending directives.
- Startup or reload failure never blocks traffic: missing/invalid gateway config leaves no rules; missing/invalid controller config leaves `off` and rejects unauthenticated exchange calls.

### Controller outage

A controller outage is not a request-path incident:

- Instances keep enforcing locally with their last directives until each directive's TTL (`directive_ttl_intervals`, default 3 sync intervals), then fall back to default shares `1/N` for every global rule (**default-share fallback**, per [ADR 0003](adr/0003-fail-open-and-default-share-fallback.md)).
- Request availability and rate-limit headers are unaffected; no request waits on the controller and no global rule fails open. Global accuracy degrades to the default-share bound. `ratelimit_global_sync_age_seconds` rises; `ratelimit_directives_stale` becomes `1` after 10 sync intervals and the stale-directive alert fires.
- There is no fail-open fallback for global rules on controller outage. If a skewed load balancer makes default-share rejections worse than disabling enforcement, set the affected global rule to `shadow`, or restore the controller. Do not set failures to fail-closed.
- After controller restart, soft state is rebuilt from reports within a few sync intervals; no persistent storage is required. Fixed controller tunables/token/listen require a restart; only `mode` reloads.

## Evaluation criteria and tuning

The experiment succeeds if, for the global-scope sustained rule, after tuning:

1. **Overshoot:** the admitted rate for a hot key stays within **X%** of its limit after 3 sync intervals, across `N` instances.
2. **False rejections:** under a skewed load balancer, legitimate traffic below the limit sees at most **Y%** rejections.
3. **Latency and cost:** added check latency stays under the proposed 1ms target, and report/directive sizes stay within `k_report`/`k_directive`.
4. **Controller outage:** an outage costs no availability and accuracy degrades only to the default-share bound.

X and Y are placeholders to be set from shadow-mode data before the phase 4 experiment gate. M5 defaults in [`docs/m5-results.md`](m5-results.md) are placeholders, not production thresholds.

Tunable knobs, all configurable in YAML:

- Gateway: `hot_key_threshold` (proposed 0.5), `hot_key_cooldown_intervals` (3), `k_report` (1,000), `sync_interval` (1s), `instance_count_hint` (1), `bucket_cap` (100,000), rule capacities/refill rates (proposed burst 10 tokens @ 10/s local; sustained 100 tokens @ 100/min global).
- Controller: `k_directive` (1,000), `share_floor` (0.1 of the default share), `directive_ttl_intervals` (3), `ewma_intervals` (3), `sync_interval` (1s).

## Drop-by-ratio off-ramp (documented, not implemented in v1)

Per [ADR 0001](adr/0001-control-plane-assigned-refill-shares.md), v1 ships **one** enforcement mechanism: token buckets with control-plane-assigned refill shares. There is no drop-by-ratio rule field, mode, or code path in v1.

If the evaluation criteria are not met after tuning `hot_key_threshold`, `sync_interval`, and `share_floor` (and related knobs) with shadow and experiment data, revisit the decision with a new ADR/decision record before implementing. The documented off-ramp is:

- Switch the sustained global rule to drop-by-ratio instead of control-plane-directed refill shares.
- Keep local token buckets for the burst rule and for computing rate-limit headers.
- Identity key extraction, all-or-nothing consumption, and the 429 behavior stay unchanged.
- Do not silently add a second enforcement mechanism to v1.

The M5 results in [`docs/m5-results.md`](m5-results.md) currently pass all placeholder thresholds; the off-ramp remains a contingency for production shadow data and future tuning, not a v1 feature.
