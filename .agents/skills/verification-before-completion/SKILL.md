---
name: verification-before-completion
description: Verify the exact candidate revision before claiming completion, opening or merging a pull request, or publishing a release.
license: MIT
---

# Verification before completion

Adapted from [Superpowers verification-before-completion](https://github.com/obra/superpowers/tree/22f0b463e7a5e579904dd6211a520321035526f7/skills/verification-before-completion); license in [THIRD_PARTY_LICENSE](../THIRD_PARTY_LICENSE).

1. Map each acceptance criterion to an observable test, diff inspection or documented manual check.
2. Run the current repository's relevant checks; record command, revision, exit status and failures. Read actual output. If CI is used, inspect jobs for the exact candidate SHA, including skipped and cancelled checks.
3. Confirm scope, compatibility, security invariants, documentation and output quality. Do not infer success from a clean diff or another agent's summary.
4. Distinguish passed, failed, unavailable and not applicable checks. Never call missing or pending CI green.
5. Before merge, verify the PR head is unchanged and required checks are successful. After merge, confirm merge result and main revision. Do not publish without authorization.

For documentation-only changes, check actual file content, links, skill metadata and changed paths; do not claim runtime validation.
