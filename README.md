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

## Request identity

The gateway extracts an `ip` identity key from every request (IPv6 keyed by /64, `X-Forwarded-For` honored only from `trusted_proxies`). Credentials are validated by a stub validator that trusts `Authorization: Bearer <user>` and `X-API-Key: <key>`; after successful validation it attaches `user` and `apikey` identity keys. A request with an API key produces all three keys.

Source CIDRs in `ip_allowlist` skip rules on the `ip` identity key only; `user` and `apikey` rules still apply. Every matching rule is checked atomically, and rate-limit headers describe the selected bucket (smallest fill ratio on allowed requests, longest-wait empty bucket on rejected requests).
