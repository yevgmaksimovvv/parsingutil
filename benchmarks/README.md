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
