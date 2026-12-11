---
name: systematic-debugging
description: Investigate crawler defects, unexpected output, performance regressions and CI failures before selecting a fix.
license: MIT
---

# Systematic debugging

Adapted from [Superpowers systematic-debugging](https://github.com/obra/superpowers/tree/22f0b463e7a5e579904dd6211a520321035526f7/skills/systematic-debugging); license in [THIRD_PARTY_LICENSE](../THIRD_PARTY_LICENSE).

1. Record the failing command, exact revision, Python/Crawl4AI/browser versions, expected result and observed error. Reproduce using the smallest local fixture; avoid exposing page data or credentials in logs.
2. Trace the data through URL normalization, queue, fetch, extraction and persistence. Identify where the first violated invariant occurs; compare with a working case and recent changes.
3. State one falsifiable hypothesis and test it with minimal changes. Do not accumulate speculative retries or catch-all exceptions.
4. Add a regression test that fails for the identified reason, fix the root cause and run relevant checks. If evidence contradicts the hypothesis, revisit the cause instead of widening the patch.
5. If repeated attempts expose a contract or architecture problem, return it to the architect with evidence.

Report the reproduction, root cause, fix and remaining uncertainty. Use test-driven-development and verification-before-completion when implementing.
