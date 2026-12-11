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
A page is unchanged only when its registry digest and actual file bytes match
the new output and the registry update succeeds. Missing or modified registered
artifacts are repaired; an unregistered file at a generated path is never
overwritten. The crawler prints statistics and writes DEBUG logs to the log file.

### Storage safety and recovery

Use a dedicated, trusted output directory. Site codes retain safe legacy
normalization (e.g. `My Site` → `my_site`); path separators, dot segments,
reserved device names, the reserved `logs` directory and oversized names are
rejected. Symlinks, junctions, hard-linked files and case/Unicode filename
collisions are rejected at managed paths. Registry records must point to the
generated Markdown or HTML filename for that URL inside the dataset; corrupt,
duplicate or out-of-scope records stop the crawl. Existing valid records retain
their paths, hash format and timestamps. Relative legacy paths are interpreted
from the original working directory; do not move a dataset without adjusting
its registry paths.

A persistent empty `.dataset.lock` file is used for exclusive, nonblocking
OS-level transaction locks. Each write reloads the registry under the lock,
so separate crawls cannot commit overlapping transactions or lose another
committed entry. The lock is automatically released when the process exits.
A competing transaction fails rather than waits. Direct edits to the dataset
while crawling are unsupported.

For a changed page, a durable `.pending.json` records the previous and
intended registry records and the previous artifact digest. The artifact and
registry are each written through a flushed temporary file in their own
directory and atomically replaced. On the next run, recovery completes the
registry commit if the new artifact digest matches, or discards the journal
if the old state is intact. Unexpected state is rejected without deleting
files. Recovery is roll-forward after artifact replacement, not a version
history or rollback of the previous artifact. A persistence failure stops the
crawl and returns exit status 1.
Keep the journal for recovery; do not delete or edit it to bypass a conflict.

The registry tracks one active artifact per URL. Changing format keeps the
previous file; switching back to an unregistered filename that still exists
fails safely. Use a separate site code for separate formats or explicitly move
the old file yourself. No automatic artifact deletion or migration is performed.
On POSIX, each managed directory entry is made durable by syncing its parent
before proceeding down the path. Preparation also syncs existing ancestors,
and transaction entry rechecks their durability, including directories left
by an interrupted or failed preparation. Directory synchronization errors
abort preparation or the transaction; they are not reported as success.
Artifact and registry replacements and journal removal sync the containing
directory. This requires a filesystem that supports directory fsync and
permission to open the ancestors for synchronization. Crash durability
depends on the filesystem and storage honoring fsync; Windows/macOS and
physical power-loss behavior are not tested. Protection assumes no adversarial
concurrent filesystem edits by external programs.

## Known limitations

Legacy network and extraction behavior remains. HTTP status and redirect scope,
fresh fetches, and accurate network failure/format reporting are tracked in #6–#7.
Filtered Markdown can fall back to raw Markdown (and vice versa).
Cached content may still be reused; storage integrity is not network freshness.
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
