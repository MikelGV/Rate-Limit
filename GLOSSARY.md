# RateLimit

The domain language of the API gateway rate limiter: request identities, rules, buckets, and the control plane that steers global rules.

## Identities

**Identity type**:
One of `user`, `ip`, or `apikey`; the category of an identity extracted from a request.
_Avoid_: key type, subject kind

**Identity key**:
An **identity type** paired with a value, such as `user:123`. A request is checked against every applicable **rule** for each of its identity keys.
_Avoid_: key (unqualified), subject

**API key**:
The raw credential presented by a client; once validated it yields an `apikey` **identity key**.
_Avoid_: key, API token

**Key token**:
An opaque, non-reversible token derived from an **identity key**, used to correlate that key across **gateway instances** without revealing its value.

## Rules and buckets

**Rule**:
A named configured limit with a capacity, refill rate, scope, exactly one application identity type, and an optional endpoint selector; enforced for every matching **identity key** of that type.
_Avoid_: policy, limit config

**Local rule**:
A **rule** whose full refill rate is enforced independently on every **gateway instance**.

**Global rule**:
A **rule** whose refill rate is divided among **gateway instances** as **refill shares** assigned by the **controller**.

**Bucket**:
The token-bucket state for one **rule** and one **identity key** on a **gateway instance**.
_Avoid_: counter, bucket state

**Fill ratio**:
A bucket's remaining tokens divided by its capacity.

**Refill window**:
The time an empty **bucket** takes to refill to capacity at its refill rate.

**Selected bucket**:
The bucket whose values populate the rate-limit headers: on an allowed request, the bucket with the smallest **fill ratio**; on a rejected request, the empty bucket with the longest wait, then smallest **fill ratio**.

**IP allowlist**:
A configured set of source CIDRs whose requests skip rules on the `ip` **identity key**; rules on other identity keys still apply.
_Avoid_: whitelist, bypass list

**Rule mode**:
One of `off`, `shadow`, or `enforce`; controls whether a rule is disabled, evaluated without rejecting, or enforced.

## Global layer

**Gateway instance** (**instance**):
A gateway process that enforces **rules** locally using in-memory **buckets**.
_Avoid_: node, host, pod

**Controller**:
The control-plane service that aggregates **hot key** usage **reports** and computes **refill shares** and **directives** for **global rules**.
_Avoid_: global limiter, aggregator, server

**Refill share** (**share**):
The fraction of a **global rule**'s refill rate assigned to one **gateway instance** for one **identity key**; shares across instances sum to 1.

**Default share**:
The **refill share** `1/N` given to every instance for a key with no live **directive**, where N is the live instance count.

**Sync interval**:
The fixed period between a gateway instance's usage report and its directive exchange with the controller.

**Hot key**:
An **identity key** on an instance that is reported to the **controller** for a **global rule** because its bucket fell below the hot threshold or it rejected a request since the last report.

**Report**:
An instance's per-interval batch of allowed and rejected counts for its **hot keys**.

**Directive**:
A message from the **controller** giving a **gateway instance** the **refill share** for a key and **global rule**, valid until its TTL.

**Controller mode**:
One of `off`, `observe`, or `apply`; controls whether the controller skips share computation, computes and logs shares without serving them, or applies them.

**Fail-open**:
Allowing a request without rate-limit headers when the limiter itself fails.

**Default-share fallback**:
Continuing to enforce a **global rule** at the **default share** when the controller is unreachable and **directives** have expired.
