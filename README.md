# parsingutil

Collect website pages into local Markdown or HTML datasets with source metadata.
The crawler follows discovered internal links in breadth-first order, using
a sandboxed Chromium renderer, a guarded HTTP transport and Crawl4AI for
HTML extraction. JavaScript rendering is the default acquisition path.

## Installation

The initial package targets Python 3.11 and 3.12 with Crawl4AI 0.9.4.
Create a virtual environment and install from the repository root:

```sh
python -m venv .venv
# Activate the virtual environment before running the remaining commands.
python -m pip install .
```

CI targets Ubuntu 24.04; other operating systems are not verified. The legacy
`python crawler.py` command works after package installation, as does
`pip install -r requirements.txt`.

## Renderer isolation

Live acquisition requires a non-root Linux process and an
explicitly provisioned executable specified by the absolute path in
`PARSINGUTIL_CHROMIUM_LAUNCHER`. The trusted launcher must exec the pinned
full Chromium binary with its inherited CDP pipe (file descriptors 3 and 4), in a
separate network namespace containing only loopback and no external routes.
Install the pinned browser with `python -m playwright install chromium`.
The application does not provision privileged namespaces or change security
policies. Startup checks the actual browser PID, executable, UID, capabilities,
namespace and Chromium sandbox report. Startup fails closed with a nonzero
status if the boundary cannot be established. There is no static fallback or
host-network browser. Other operating systems are unsupported for acquisition.
The deployment launcher is administrator-provisioned or rootless; it must not
require the installed product to change host security policies or invoke sudo.

## Usage

```sh
parsingutil --base-url https://example.com --max-pages 10
parsingutil -u https://example.com -s example -m 100 -o ./results -f html
```

| Option | Default | Description |
| --- | --- | --- |
| `-u, --base-url` | Required | Starting URL |
| `-s, --site-code` | Domain | Dataset directory, file and log prefix |
| `-m, --max-pages` | 50 | Maximum considered pages (1–10000) |
| `-f, --content-format` | filtered-md | filtered-md, raw-md or html |
| `--page-timeout` | 60 | Page timeout in seconds (1–300) |
| `--ignore-robots` | False | Disable robots.txt checking only when authorized | 
| `--allow-local` | False | Allow trusted private/loopback destinations |
| `-o, --output-dir` | ./output | Dataset root |

## Crawl policy

Only HTTP(S) URLs without userinfo are accepted. Page links and every HTTP
redirect must stay on the seed's normalized origin (scheme, host and effective
port), including redirects of the seed itself. Fragments are removed; query
order, path case and repeated slashes are retained. Empty query delimiters
are rejected because the HTTP client cannot preserve them. The transport checks
the actual socket address, rejects non-public destinations by default, does not
use environment proxies or cookies, and validates TLS. Explicit `--allow-local`
permits trusted private/loopback fixtures; link-local and multicast remain blocked.

The crawler identifies as `parsingutil`, checks robots.txt per origin, follows
at most five same-origin robots redirects (stricter than RFC 9309's redirect
recommendation), and fails closed on network errors, 5xx, 401, 403 and 429. Other 4xx
responses mean robots is unavailable. Requests are sequential with at least
one second between starts per origin. 429 and 5xx permit one retry, respecting
Retry-After up to 30 seconds; longer or invalid delays end the attempt. Robots
and page acquisition/render each have a bounded timeout. Each redirect chain
has at most five hops. The renderer intercepts same-origin GET/HEAD document,
frame and resource requests before transmission; cross-origin requests and
unsupported methods are blocked. Bodies are bounded to 10 MiB (512 KiB for
robots); per-page budgets are 128 upstream attempts and 64 MiB, and the run
is bounded to 20,000 attempts, 512 MiB and one hour. The renderer bounds paused
requests and target tasks (32), intercepted events (256 per page) and total
protocol events (4096 per page). The unsolicited default favicon request is
blocked as browser UI background work and counted separately; explicit
page requests for the same resource still follow normal policy. Chromium
has no direct upstream network access. The parent broker validates TLS; only
identity encoding and HTML document responses are supported.
HTTP caching is bypassed; intermediaries can still ignore cache directives.

Exit status 2 means invalid CLI arguments; 1 means a failed page/policy or
no persisted pages; 0 means at least one successful persistence and no errors.
The page limit counts considered URLs, including robots skips, not HTTP
requests. Attempted counts page fetches started; persisted includes unchanged
pages; robots skips, duplicate discoveries, pending links and queue-limit skips
are reported separately, alongside complete and degraded renders, policy
blocks and run failures. A configured page/queue limit is not a failure.
Fresh browser contexts have no persistent credentials; cookies, service
workers, WebSocket, WebRTC, worker targets, downloads and unsupported channels
are blocked or unavailable. The broker forwards a bounded set of content-negotiation and same-origin
request headers, never browser credentials or arbitrary headers. Range
requests and partial responses are unsupported.
A completed DOM is sampled after load and a bounded quiet interval. Arbitrarily
late asynchronous content is not guaranteed. Degraded renders are explicitly
counted and are not persisted while the legacy metadata envelope cannot label
partial output; failed renders preserve existing artifacts.
Storage uses the canonical requested URL, not the redirect destination. The
validated final URL supplies source attribution and relative-link resolution.
Distinct requested URLs reaching the same final page remain distinct. A
successful re-crawl uses the uniquely equivalent legacy key and its filename
when possible. A conflicting or lossy legacy identity stops the transaction;
no automatic merge, rename or removal occurs. Newly verified records include
an optional canonical_requested_url field, distinguishing known identities from
unproven historical keys. Default dataset naming follows the original seed;
if the canonical-derived folder also exists under a different name, specify
--site-code explicitly. Failed retrieval does not replace existing artifacts.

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
overwritten. The crawler prints statistics and writes a log file.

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

Actual extraction format and quality remain tracked in #7. Sites requiring
third-party resources, authentication, cookies, unsupported browser channels,
or rendering beyond the configured timeout may fail or be degraded.
Filtered Markdown can fall back to raw Markdown (and vice versa).
A completed run does not guarantee complete dataset coverage.

## Development

The package separates CLI, crawl coordination, URL policy, acquisition,
extraction and persistence. The tests use a local HTTP server; no public site
or API key is required.

```sh
python -m pip install -r requirements/dev-3.12.txt  # use dev-3.11.txt for Python 3.11
python -m pip install --no-deps --no-build-isolation -e .
python -m pip check
python -m pytest -m "not browser and not integration"
python -m playwright install chromium
# Set PARSINGUTIL_CHROMIUM_LAUNCHER to an explicitly provisioned launcher.
python -m pytest -m integration
python -m pytest -m browser
python -m build --no-isolation
```

The version-specific development locks pin the complete resolved runtime,
test and build environment for Ubuntu 24.04. Install the matching lock in a
fresh virtual environment. Update the locks together with dependency changes.
The local integration tests exercise the real isolated Chromium renderer,
guarded HTTP requests and Crawl4AI extraction. They opt into trusted local mode.
GitHub Actions uses test-only namespace and exact-path AppArmor provisioning;
production installation does not provision host security policies. The separate
Chromium dependency test reproduces the route-handler redirect gap.
See https://playwright.dev/python/docs/api/class-page#page-route.
No release or publication is part of this package setup.
