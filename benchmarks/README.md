# Extraction quality benchmark v1

Run in the existing locked development environment, with the matching Python lock:

    python -m pip install -c requirements/dev-3.12.txt -r requirements/benchmark.txt
    python -m benchmarks.extraction_quality
    python -m benchmarks.extraction_quality --timings

The six original, synthetic HTML snapshots and independent labels are in
fixtures/v1. They include technical documentation, navigation-heavy content,
a short page, an article, multilingual text and a rendered DOM. The rendered
snapshot is tested against its JavaScript source with local Chromium, without
external network access. All three extractors receive identical HTML. This
isolates extraction from the browser cleaning and acquisition pipeline.

Raw and filtered Markdown use the project's actual Crawl4AI Markdown generator
and unchanged fixed threshold of 0.5 / minimum 10 words. The external comparator
is readability-lxml's Document.summary HTML output. Benchmark dependencies are
optional, pinned and not installed by the runtime package. No public benchmark
data or copied HTML is included. WebMainBench (Apache-2.0) and WCXB (CC-BY-4.0)
are external references, not this dataset; verify underlying page rights before
redistributing any public snapshots.

- https://github.com/opendatalab/WebMainBench
- https://webcontentextraction.org/
- https://github.com/Murrough-Foley/web-content-extraction-benchmark
- https://pypi.org/project/readability-lxml/0.8.4.1/

Prose metrics use NFC, Unicode case-folded word multisets (headings and link
labels included; code and tables excluded). Precision is intersection over
output tokens, recall over labeled main tokens, F1 is their harmonic mean.
Boilerplate is separately labeled; retention counts intersecting tokens.
Headings, code body (whitespace and line indentation retained, terminal
newlines ignored), language, table cells and link text/absolute destination
are scored against exact expected features. No expected features means zero
expected, not perfect preservation. Markdown is parsed with markdown-it-py
and its table rule. Outputs report UTF-8 byte length and SHA-256; optional
wall-clock timings are not deterministic and include generation only, not
browser/network time or scoring. Both Markdown variants are generated in one
call, so a separate raw/filtered runtime would be misleading.

The benchmark measures pure raw and filtered output independently, before
the runtime fallback. Empty fit scores zero recall, rather than borrowing
raw scores. The HTML comparator is measured in its native format; output byte
counts across formats are descriptive, not quality scores. Macro averages
weight fixtures equally. Token overlap cannot assess ordering or meaning,
and six synthetic examples are not representative of the web. No quality
threshold or pruning retuning is inferred from this baseline.

## Measured v1 baseline

Measured on Ubuntu 24.04 with the locked Python 3.11 and 3.12 environments in
[CI run 48857777308](https://github.com/yevgmaksimovvv/parsingutil/actions/runs/48857777308),
commit `a069507a296bb9e2e8552faa97938ae275ac90ab`. Reports are recorded separately for each Python environment.

Python 3.11:

| Extractor | Precision | Recall | F1 | Boilerplate | Headings | Code text | Code language | Tables | Links | Bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| filtered-md | 0.833 | 0.717 | 0.769 | 0/40 | 0/7 | 1/1 | 0/1 | 0/1 | 0/2 | 1414 |
| raw-md | 0.850 | 1.000 | 0.916 | 36/40 | 7/7 | 1/1 | 0/1 | 0/1 | 2/2 | 2879 |
| readability-html | 0.722 | 0.833 | 0.772 | 28/40 | 6/7 | 1/1 | 1/1 | 1/1 | 2/2 | 3206 |

Python 3.12:

| Extractor | Precision | Recall | F1 | Boilerplate | Headings | Code text | Code language | Tables | Links | Bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| filtered-md | 0.833 | 0.717 | 0.769 | 0/40 | 0/7 | 1/1 | 0/1 | 0/1 | 0/2 | 1414 |
| raw-md | 0.850 | 1.000 | 0.916 | 36/40 | 7/7 | 1/1 | 0/1 | 0/1 | 2/2 | 2879 |
| readability-html | 0.722 | 0.833 | 0.772 | 28/40 | 6/7 | 1/1 | 1/1 | 1/1 | 2/2 | 3206 |

The fixed pruning threshold removed all labeled boilerplate, but lost every
expected heading and both main-content links; the short fixture produced
blank fit output. Raw Markdown retained all labeled prose but kept substantial
boilerplate. Neither Markdown variant preserved the expected table or code
language; both retained the exact code body (including indentation).
Readability preserved the technical table and language but missed the entire
navigation-heavy fixture. These are measured weaknesses, not acceptance
thresholds. No threshold change is included.

The committed JSON baseline contains all per-fixture metrics, output hashes
and dependency versions. Re-run and compare exactly:

    python -m benchmarks.extraction_quality --check benchmarks/baseline-v1-3.12.json

CI checks the report in both locked environments. Update the baseline only
with an explained fixture, dependency or extraction change. Optional timings
are printed by CI separately and excluded from the deterministic comparison.
