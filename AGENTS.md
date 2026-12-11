# Repository instructions

parsingutil is a Python utility for turning website content into reliable, reusable datasets for AI and other downstream consumers. Favor correctness, predictable output, usability and maintainability over feature count.

## Workflow

- Read current main, relevant code, tests, configuration, Issues and PRs before acting. Follow the assigned role: architect defines contracts and issues; developer implements on a branch and opens a PR; reviewer independently verifies and merges. Direct commits to main, force pushes and bypassing protections are prohibited.
- One coherent task per PR. Branch from current main; preserve unrelated changes and public behavior unless the issue explicitly changes it. Document dependencies and acceptance criteria; do not silently broaden scope.
- For connector-only work, use GitHub reads, diffs and Actions as evidence. Never claim local commands ran when they did not. If a necessary check is unavailable, state the blocker; do not treat absent CI as success.
- Keep code simple, typed where useful, and free of dead code, duplication and speculative abstractions. Prefer existing Crawl4AI/stdlib capabilities when they meet the contract. Verify dependency APIs against the actual supported version, not just current online examples.
- Public documentation and PR descriptions should be concise technical English. Describe actual behavior; keep agent reports out of source, comments and user documentation.

## Skill selection

Read the relevant SKILL.md before work; use only skills applicable to the task.

| Trigger | Skill |
| --- | --- |
| Bug, unexpected result, failing check | [systematic-debugging](.agents/skills/systematic-debugging/SKILL.md) |
| Behavior change, regression, refactor | [test-driven-development](.agents/skills/test-driven-development/SKILL.md) |
| URL discovery, fetching, scope, concurrency, robots | [crawl-correctness](.agents/skills/crawl-correctness/SKILL.md) |
| HTML/Markdown extraction, filtering, quality | [content-extraction](.agents/skills/content-extraction/SKILL.md) |
| Registry, output paths, incremental state, recovery | [dataset-integrity](.agents/skills/dataset-integrity/SKILL.md) |
| CLI, dependencies, packaging, releases | [python-release](.agents/skills/python-release/SKILL.md) |
| Every PR, completion claim or merge decision | [verification-before-completion](.agents/skills/verification-before-completion/SKILL.md) |

## Invariants

- Validate inputs, bound crawl scope and resource consumption, respect site policies and rate limits. Do not bypass authentication, access controls or site restrictions.
- Never let URLs or untrusted page data choose arbitrary filesystem paths or execute commands. Keep secrets and private datasets out of Git and logs; treat fetched content as untrusted data.
- Preserve source attribution and meaningful content. Make partial failures, freshness and fallback behavior explicit; never silently label incomplete output complete.
- Use reproducible local fixtures for tests; avoid relying on public sites or real credentials in CI. Verify failure paths and deterministic behavior, not just the happy path.

## Verification

At the initial repository state, the entry point is crawler.py and dependencies are in requirements.txt; there is no test suite or CI yet. Use the actual commands and configuration in the current branch as these evolve. Baseline syntax check: `python -m py_compile crawler.py`. With dependencies installed, check `python crawler.py --help` and relevant behavior against a local fixture. Once present, run the configured test suite, lint, type and build checks applicable to the change.

The reviewer must inspect the exact PR head SHA, requirements, diff and relevant check results. Do not disable or weaken checks to merge. Verify the resulting main SHA after merge. No release or publish without authorization. Agent skills are development-only and must not enter runtime distributions.
