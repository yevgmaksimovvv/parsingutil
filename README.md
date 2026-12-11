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
MD5 of the URL. Markdown starts with the existing URL/title metadata
envelope; HTML uses a comment. The registry maps normalized URLs to
`hash` (SHA-256 of the entire stored file), `last_crawled` and `path`.
Matching hashes are treated as unchanged. The crawler prints statistics and
writes DEBUG logs to the log file.

## Known limitations

This initial package preserves legacy crawl and storage behavior.
Use trusted sites and safe site codes; path containment, atomic writes,
missing artifact verification, HTTP status and redirect scope, fresh fetches,
and accurate failure/format reporting are tracked in #5–#7.
Filtered Markdown can fall back to raw Markdown (and vice versa).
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
