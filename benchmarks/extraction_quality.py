"""Compare extraction on identical, authored HTML snapshots (no network)."""

import argparse
from collections import Counter
from decimal import Decimal, ROUND_HALF_EVEN
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import re
from time import perf_counter
import unicodedata
from urllib.parse import urljoin

from bs4 import BeautifulSoup
from markdown_it import MarkdownIt

from parsingutil.adapter import create_configs

FIXTURES = Path(__file__).parent / "fixtures" / "v1"


def tokens(text):
    return Counter(re.findall(r"\w+", unicodedata.normalize("NFC", text).casefold()))


def score_text(actual, expected):
    overlap = sum((actual & expected).values())
    precision = overlap / sum(actual.values()) if actual else 0.0
    recall = overlap / sum(expected.values()) if expected else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"precision": round(precision, 6), "recall": round(recall, 6),
            "f1": round(f1, 6)}


def normalize(text):
    return " ".join(text.split())


def visible_prose(soup):
    for tag in soup.find_all(["head", "script", "style", "noscript", "pre", "table"]):
        tag.decompose()
    return soup.get_text(" ", strip=True)


def features(html, base_url):
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup.find_all(["head", "script", "style", "noscript"]):
        tag.decompose()
    headings = [(tag.name, normalize(tag.get_text(" ", strip=True)))
                for tag in soup.find_all(re.compile(r"^h[1-6]$"))]
    blocks = []
    for pre in soup.find_all("pre"):
        code = pre.find("code") or pre
        classes = code.get("class", []) + pre.get("class", [])
        language = next((name[9:] for name in classes if name.startswith("language-")), "")
        blocks.append((code.get_text().replace("\r\n", "\n").rstrip("\n"), language))
    tables = [[[normalize(cell.get_text(" ", strip=True)) for cell in row.find_all(["th", "td"])]
               for row in table.find_all("tr")] for table in soup.find_all("table")]
    links = [(normalize(tag.get_text(" ", strip=True)), urljoin(base_url, tag["href"]))
             for tag in soup.find_all("a", href=True)]
    return soup, headings, blocks, tables, links


def measure(html, serialized, fixture, base_url):
    soup, headings, blocks, tables, links = features(html, base_url)
    prose = tokens(visible_prose(soup))
    expected = tokens(" ".join(fixture["main"]))
    boilerplate = tokens(" ".join(fixture["boilerplate"]))
    expected_headings = [tuple(x) for x in fixture.get("headings", [])]
    expected_links = [tuple(x) for x in fixture.get("links", [])]
    expected_code = [(x["text"].rstrip("\n"), x["language"]) for x in fixture.get("code", [])]
    expected_tables = fixture.get("tables", [])

    def preservation(wanted, actual):
        return {"kept": sum(item in actual for item in wanted), "expected": len(wanted)}

    return {
        **score_text(prose, expected),
        "boilerplate_tokens": {"kept": sum((prose & boilerplate).values()), "expected": sum(boilerplate.values())},
        "headings": preservation(expected_headings, headings),
        "code_text": preservation([text for text, _ in expected_code], [text for text, _ in blocks]),
        "code_language": preservation(expected_code, blocks),
        "tables": preservation(expected_tables, tables),
        "links": preservation(expected_links, links),
        "bytes": len(serialized.encode("utf-8")),
        "output_sha256": hashlib.sha256(serialized.encode("utf-8")).hexdigest(),
    }


def run(timings=False):
    from readability import Document

    manifest = json.loads((FIXTURES / "labels.json").read_text(encoding="utf-8"))
    base_url = manifest["base_url"]
    parser = MarkdownIt("commonmark").enable("table")
    report = {"fixture_version": manifest["version"],
              "versions": {name: version(name) for name in
                           ("crawl4ai", "beautifulsoup4", "markdown-it-py", "readability-lxml", "lxml", "lxml-html-clean")},
              "fixtures": {}}
    for fixture in manifest["fixtures"]:
        source = (FIXTURES / fixture["html"]).read_text(encoding="utf-8")
        # Use the actual crawler's pruning threshold and Markdown generator.
        generator = create_configs(30000)[1].markdown_generator
        start = perf_counter()
        markdown = generator.generate_markdown(source, base_url=base_url, citations=False)
        generation_ms = (perf_counter() - start) * 1000
        start = perf_counter()
        external = Document(source, url=base_url).summary()
        readability_ms = (perf_counter() - start) * 1000
        outputs = {
            "raw-md": (parser.render(markdown.raw_markdown or ""), markdown.raw_markdown or ""),
            "filtered-md": (parser.render(markdown.fit_markdown or ""), markdown.fit_markdown or ""),
            "readability-html": (external, external),
        }
        row = {name: measure(as_html, serialized, fixture, base_url)
               for name, (as_html, serialized) in outputs.items()}
        if timings:
            row["timings_ms"] = {"crawl4ai_both": round(generation_ms, 3),
                                 "readability": round(readability_ms, 3)}
        report["fixtures"][fixture["id"]] = row
    report["macro_average"] = {}
    for method in ("raw-md", "filtered-md", "readability-html"):
        rows = [fixture[method] for fixture in report["fixtures"].values()]
        report["macro_average"][method] = {
            **{metric: float((sum(Decimal(str(row[metric])) for row in rows) / len(rows))
                       .quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN))
               for metric in ("precision", "recall", "f1")},
            **{metric: {key: sum(row[metric][key] for row in rows) for key in ("kept", "expected")}
               for metric in ("boilerplate_tokens", "headings", "code_text", "code_language", "tables", "links")},
            "bytes": sum(row["bytes"] for row in rows),
        }
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timings", action="store_true", help="Include non-reproducible wall-clock timings")
    parser.add_argument("--check", type=Path, help="Compare deterministic report to a committed baseline")
    args = parser.parse_args()
    if args.check and args.timings:
        parser.error("--check cannot include wall-clock timings")
    report = run(args.timings)
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    if args.check and report != json.loads(args.check.read_text(encoding="utf-8")):
        raise SystemExit("Extraction baseline changed; inspect quality and update intentionally.")


if __name__ == "__main__":
    main()
