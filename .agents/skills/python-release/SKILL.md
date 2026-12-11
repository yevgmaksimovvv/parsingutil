---
name: python-release
description: Review Python CLI interfaces, dependency compatibility, packaging, installation, distribution licensing and release readiness.
---

# Python release readiness

- Preserve documented CLI and output contracts; use clear validation, help and exit codes. Test invocation from a clean directory and paths with spaces or non-ASCII names.
- Check Python support and Crawl4AI/browser compatibility against real installs. Declare direct dependencies explicitly; distinguish runtime and development requirements. Do not add a dependency without a justified need.
- When packaging is in scope, use standard pyproject.toml metadata, a console entry point and explicit package discovery. Keep agent files, fixtures, caches, logs, datasets and credentials out of distributions.
- Review licenses and attribution for copied code and dependencies. A public repository without a license is not an implicit permission to redistribute; the owner chooses the project's license.
- Verify clean-environment installation, help, a local-fixture crawl, build artifacts and metadata using actual supported platform/version coverage. Do not label untested platforms supported.
- Keep README commands aligned with actual behavior, including browser setup and offline/error cases. Publish only after explicit authorization; do not change versions merely for agent documentation.

References: [Python packaging guide](https://packaging.python.org/en/latest/guides/writing-pyproject-toml/), [Packaging Python projects](https://packaging.python.org/en/latest/tutorials/packaging-projects/).
