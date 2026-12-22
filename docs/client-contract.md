# Client contract

This is the HTTP contract for clients of the gateway's rate limiter. It covers rate-limit headers, the 429 response, retry behavior, and when headers are omitted. Vocabulary follows [`GLOSSARY.md`](../GLOSSARY.md).

## Header names

The gateway uses the IETF draft header names only in v1:

- `RateLimit-Limit`
- `RateLimit-Remaining`
- `RateLimit-Reset`
- `Retry-After` (on 429 responses only)

There are no `X-RateLimit-*` aliases and no `RateLimit-Policy` header in v1.

## Allowed requests

When an enforced **rule** applies and every applicable **bucket** has a token, the gateway consumes one token from each applicable bucket and forwards the request to the upstream. The upstream response keeps its status and body and carries these headers, derived from the **selected bucket**:

| Header | Value |
|---|---|
| `RateLimit-Limit` | Capacity of the selected bucket. For a **global rule**, this is the full per-instance capacity `C`, not the divided share. |
| `RateLimit-Remaining` | Tokens left in the selected bucket after this request, rounded down to a whole number. |
| `RateLimit-Reset` | Whole seconds, rounded up (minimum 1 when positive), until the selected bucket is full again at its current refill rate. If the bucket is already full, this is `0`. |

`Retry-After` is not sent on allowed responses.

`RateLimit-Reset` is **time to full**, not the time until the next token and not a fixed-window reset.

## Rejected requests

If any applicable bucket is empty, every applicable **rule** is checked as one atomic all-or-nothing operation: the request is rejected with `429 Too Many Requests`, no tokens are consumed from any bucket, and the response includes:

| Header | Value |
|---|---|
| `Retry-After` | Whole seconds, rounded up (minimum 1 when positive), equal to the ceiling of the longest wait until one token among all empty buckets. Every bucket needs a token, so waiting this long covers all of them. |
| `RateLimit-Limit` | Capacity of the selected empty bucket. |
| `RateLimit-Remaining` | `0`. |
| `RateLimit-Reset` | Whole seconds, rounded up, until the selected empty bucket is full again at its current refill rate. |

The response has `Content-Type: application/json` and this exact body, where `N` is the integer `Retry-After` value:

```json
{"error":"rate_limited","retry_after":N}
```

The body never names the identity key, rule ID, or any other internal identifier. Headers intentionally reveal the applicable limit so well-behaved clients can back off.

## Selected bucket

Headers describe one bucket — the selected bucket — so multiple matching rules produce one consistent set of header values:

- On an allowed request, the selected bucket is the enforced bucket with the smallest **fill ratio** (`tokens / capacity`). Ties are broken deterministically by rule ID.
- On a rejected request, the selected bucket is the empty bucket with the longest wait until one token. Ties are broken by smallest fill ratio, then by rule ID.

For a global rule, headers describe the instance-local bucket the request hit: `RateLimit-Limit` is the full capacity `C`, and `RateLimit-Reset` is time-to-full at the bucket's current shared refill rate. Refill shares can change as **directives** arrive or expire, and during a controller outage buckets fall back to the **default share** after directive TTL expiry; header values still follow the bucket's current tokens and refill rate.

## Retry behavior

- A rejected request consumes no tokens. Retrying immediately does not extend the lockout, but it will be rejected again until a bucket has a token.
- Honor `Retry-After` before retrying. Waiting `Retry-After` seconds ensures every empty bucket had time to refill at least one token, assuming no other traffic consumes them.
- Add jitter and exponential backoff on repeated 429 responses, and do not retry in a tight loop.
- On allowed responses, use `RateLimit-Remaining` and `RateLimit-Reset` to pace requests. A remaining value near zero means the next request may be rejected.
- If multiple limits apply (for example `user`, `ip`, and `apikey` identity keys, or a local burst rule and a global sustained rule), all must have a token. `Retry-After` already accounts for the longest wait among the empty buckets.
- `Retry-After` and `RateLimit-Reset` are whole seconds rounded up. Clients must not assume sub-second precision.

## Authentication responses

The bundled stub validator trusts `Authorization: Bearer <user>` and `X-API-Key: <api-key>`. After successful validation it attaches the corresponding `user` and `apikey` identity keys; an `X-API-Key` without a Bearer token is treated as both its own user principal and API-key identity. An unauthenticated request has only an `ip` identity key.

A malformed or invalid `Authorization: Bearer` credential gets `401 Unauthorized` with `Content-Type: application/json` and body:

```json
{"error":"unauthorized"}
```

Credential validation failure consumes no tokens and creates no `user` or `apikey` buckets. A pre-auth read-only `ip` check runs before credential validation and can reject with 429 before validation runs.

## When rate-limit headers are omitted

The gateway passes the request through with **no** `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset`, or `Retry-After` headers in these cases:

- **No enforced rule applies.** This includes no matching rule for the normalized path, all matching rules in `off` mode, a rule whose identity type is absent from the request (for example a `user` rule with no validated credentials), an IP-allowlisted request whose only matching rules are on the `ip` identity key, and the no-rules startup state after missing or invalid config.
- **Only shadow rules match.** A rule in `shadow` mode simulates buckets and records would-rejections but never rejects, never adds headers, and never contributes to header selection.
- **Fail-open.** A limiter internal error passes the request to the upstream with no rate-limit headers. The event increments `ratelimit_failopen_total{reason="limiter_error"}`, increments `gateway.Stats().FailOpenTotal`, and emits an `ERROR` log with `reason=limiter_error`. There is no fail-closed rule class in v1.

A controller outage, auth failure on the controller, or RPC timeout does **not** omit headers for global rules: global rules keep enforcing locally with their last directives until TTL expiry, then fall back to the default share `1/N`. Controller outages never add latency to the request path and never fail open.
