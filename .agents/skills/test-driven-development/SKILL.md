---
name: test-driven-development
description: Use for Python behavior changes, bug fixes and refactors that need regression coverage.
license: MIT
---

# Test-driven development

Adapted from [Superpowers test-driven-development](https://github.com/obra/superpowers/tree/22f0b463e7a5e579904dd6211a520321035526f7/skills/test-driven-development); license in [THIRD_PARTY_LICENSE](../THIRD_PARTY_LICENSE).

- Express the issue contract as observable assertions. For an existing behavior refactor, establish characterization tests first; for a bug or new behavior, run a test that fails for the expected reason.
- Prefer pytest fixtures, temporary directories and a local HTTP server; use async tests where appropriate. Inject network, clock and filesystem boundaries only as needed. Do not test mocks instead of actual behavior.
- Implement the smallest correction, run the focused test, then refactor with coverage intact. Never delete existing code or tests to enforce this workflow.
- Exercise invalid URLs, redirects, failures, duplicate links, page limits, unchanged/deleted outputs and cancellation as relevant. For extraction, assert semantic content and provenance rather than formatting trivia.
- Run the full configured suite before completion. If connector-only access prevents a red/green run, use candidate commits and CI when available; explicitly report unverified steps.

Reference: [pytest good practices](https://docs.pytest.org/en/stable/explanation/goodpractices.html).
