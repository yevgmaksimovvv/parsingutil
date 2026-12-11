---
name: crawl-correctness
description: Design and review URL discovery, normalization, crawl scope, robots policy, HTTP behavior, browser fetching and bounded asynchronous scheduling.
---

# Crawl correctness

- Define URL identity, allowed schemes/origins, redirect behavior, depth/page limits and query handling before changing discovery. Check scope at discovery and navigation boundaries, including redirects; reject unsupported schemes and unsafe destinations in untrusted contexts. Test relative links, fragments, ports, percent encoding, duplicate URLs and redirect loops.
- Verify Crawl4AI APIs for the supported dependency version. Avoid reimplementing its capabilities without a demonstrated contract gap.
- Respect robots.txt by default and distinguish unavailable responses from unreachable servers according to RFC 9309. Honor site restrictions, conservative per-origin concurrency and rate limits; respect Retry-After. Bound retries, timeouts, redirects, queue size and total work.
- Separate network freshness from persisted content identity; use an explicit fresh-fetch policy for update operations. Check HTTP status and final URL, not only a library success flag.
- For concurrent scheduling, make deduplication and budget reservation atomic, ensure cancellation closes browser resources, and account for failures and skips without inflating success.
- Test against a local HTTP fixture with redirects, duplicate links, timeouts, error statuses and robots rules. Use measured throughput and resource bounds rather than arbitrary speed claims.

References: [RFC 9309](https://www.rfc-editor.org/rfc/rfc9309.html), [Crawl4AI deep crawling](https://docs.crawl4ai.com/core/deep-crawling/), [Crawl4AI quick start](https://docs.crawl4ai.com/core/quickstart/).
