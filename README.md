# parsingutil

Collect website pages into local Markdown or HTML datasets with source metadata.
The crawler follows discovered internal links in breadth-first order, using
Crawl4AI and Chromium for rendering.

## Installation

The initial package targets Python 3.11 and 3.12 with Crawl4AI 0.9.4.
Create a virtual environment and install from the repository root:

```sh
python -m venv .venv
# Activate the virtual environment before running the remaining commands.
python -m pip install .
python -m playwright install chromium
```

On Linux, use `python -m playwright install --with-deps chromium` to install
the browser and system dependencies. CI targets Ubuntu 24.04; other operating
systems are not verified. The legacy `python crawler.py` command works after
package installation, as does `pip install -r requirements.txt`.

## Usage

```sh
parsingutil --base-url https://example.com --max-pages 10
parsingutil -u https://example.com -s example -m 100 -o ./results -f html
```

| Option | Default | Description |
| --- | --- | --- |
| `-u, --base-url` | Required | Starting URL |
| `-s, --site-code` | Domain | Dataset directory, file and log prefix |
| `-m, --max-pages` | 50 | Maximum visited pages |
| `-f, --content-format` | filtered-md | filtered-md, raw-md or html |
| `--page-timeout` | 60 | Page timeout in seconds |
| `--ignore-robots` | False | Disable robots.txt checking |
| `-o, --output-dir` | ./output | Dataset root |

## Output

```text
output/
  example/
    example_index_<url-hash>.md
    example_about_<url-hash>.md
    registry.json
  logs/
    example.log
```

Files are flat within the dataset folder, not a URL directory tree.
File names include a site code, the last path component and a truncated
MD5 of the URL. Markdown starts with a YAML metadata envelope; HTML uses the same envelope
inside a comment. Non-printable YAML characters (including U+FFFE and U+FFFF)
are escaped reversibly; invalid Unicode surrogate code points cause an explicit
metadata serialization failure instead of altering the title or source URL.
Schema version 2 retains the `URL` and `Заголовок` keys
and adds `requested_format`, `actual_format`, `fallback_reason` and
`content_sha256` (SHA-256 of the exact UTF-8 body, excluding metadata).
The registry still maps normalized URLs to `hash` (SHA-256 of the whole
artifact), `last_crawled` and `path`. Existing artifacts remain readable;
a successful re-crawl writes v2 in the same path for the same extension.
Matching artifact hashes are treated as unchanged. The crawler prints statistics and
writes DEBUG logs to the log file.

## Known limitations

This initial package preserves legacy crawl and storage behavior.
Use trusted sites and safe site codes; path containment, atomic writes,
missing artifact verification, HTTP status and redirect scope, fresh fetches,
and accurate run status are tracked in #5–#6.
Filtered Markdown falls back to raw only if filtered output is missing,
blank or a known generator failure; metadata and logs record the reason.
Crawl4AI 0.9.4 encodes generation failures as text rather than a separate
per-format error flag. Markdown starting (after whitespace) with a diagnostic
prefix is conservatively considered failed, even if it is legitimate page
text. This can cause a false fallback or failed extraction. HTML is unaffected.
Raw Markdown never substitutes filtered output. Empty/failed extraction
is not saved; short nonblank content is valid. The pruning heuristic is
unchanged; see the [quality baseline](benchmarks/README.md).
The registry is not transactional, and cached content may be reused.
A completed run does not guarantee complete dataset coverage.

## Development

The package separates CLI, crawl coordination, URL policy, acquisition,
extraction and persistence. The tests use a local HTTP server; no public site
or API key is required.

```sh
python -m pip install -r requirements/dev-3.12.txt  # use dev-3.11.txt for Python 3.11
python -m pip install --no-deps --no-build-isolation -e .
python -m pip check
python -m pytest -m "not browser"
python -m pytest -m browser
python -m build --no-isolation
```

The version-specific development locks pin the complete resolved runtime,
test and build environment for Ubuntu 24.04. Install the matching lock in a
fresh virtual environment. Update the locks together with dependency changes.
The browser test requires Chromium installed as described above.
No release or publication is part of this package setup.
