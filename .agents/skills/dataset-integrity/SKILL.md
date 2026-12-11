---
name: dataset-integrity
description: Design and review output paths, metadata schemas, content hashes, manifests, incremental updates, consistency and crash recovery.
---

# Dataset integrity

- Specify source URL identity, file identity, schema version, hash input, encoding and output-root ownership. Preserve compatibility or provide a tested migration when changing persisted formats.
- Validate path components and containment, including dot segments, absolute paths, platform-specific names, symlinks and collisions. Treat registry paths and page titles as untrusted. Never delete arbitrary user files.
- Keep content hashes independent of volatile timestamps. Verify actual stored files before declaring unchanged; distinguish cached content from fresh retrieval. A missing or corrupt artifact must not count as successfully persisted.
- Write files and state consistently using atomic replacement where supported. Define ordering, interrupted-write recovery and concurrency policy. Avoid whole-registry rewrites when measurements justify a different design.
- Track succeeded, failed, skipped and pending pages separately. Do not infer deletion from a partial crawl or transient failure; make destructive cleanup explicit and scoped.
- Test with temporary directories: repeated runs, missing files, corrupt state, conflicting names, write failures and interruption. Verify restored data and accurate counts, not merely absence of exceptions.
