"""Feasibility gate for isolated, sandboxed Chromium on the supported runner.

This is not a product rendering implementation. A failed gate must not be
worked around by disabling the sandbox or changing the host security policy.
"""

import asyncio
import base64
import os
import shlex
import shutil
import subprocess
from collections import Counter
from pathlib import Path

import pytest

from parsingutil.adapter import HTTPFetcher, MAX_BODY_BYTES
from parsingutil.urls import normalize_url_for_deep_crawl, origin
from test_crawl_policy import site, OK, ROBOTS


@pytest.mark.browser
def test_unprivileged_network_namespace_available():
    assert os.geteuid() != 0, "The renderer must not run as root"
    assert shutil.which("unshare"), "util-linux unshare is unavailable"
    result = subprocess.run(
        ["unshare", "--user", "--map-current-user", "--net", "--", "true"],
        capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 0, (
        "Unprivileged isolated network namespace unavailable; "
        "do not weaken host policy: " + result.stderr.strip()
    )


@pytest.mark.browser
def test_sandboxed_browser_mediates_redirects_and_has_no_direct_egress(tmp_path):
    from playwright.async_api import async_playwright

    with site({"/forbidden": OK}) as (outside, outside_hits):
        html = b"""<html><body><p id='result'>initial</p>
        <script>document.getElementById('result').textContent='Rendered by JavaScript';</script>
        </body></html>"""
        with site({
            "/robots.txt": ROBOTS,
            "/start": (302, {"Location": "/render"}, b""),
            "/render": (200, {"Content-Type": "text/html"}, html),
            "/escape": (302, {"Location": outside + "forbidden"}, b""),
            "/unmediated": OK,
        }) as (seed, hits):
            async def probe():
                async with async_playwright() as pw:
                    launcher = tmp_path / "isolated-chromium"
                    binary = pw.chromium.executable_path
                    launcher.write_text(
                        "#!/bin/sh\nexec unshare --user --map-current-user --net -- "
                        + shlex.quote(binary) + ' "$@"\n', encoding="utf-8"
                    )
                    launcher.chmod(0o700)
                    browser = await pw.chromium.launch(
                        executable_path=str(launcher), headless=True,
                        chromium_sandbox=True, timeout=15000,
                    )
                    try:
                        context = await browser.new_context(service_workers="block",
                                                            accept_downloads=False)
                        page = await context.new_page()
                        # A real network request without mediation must fail.
                        with pytest.raises(Exception):
                            await page.goto(seed + "unmediated", timeout=3000)
                        assert hits["/unmediated"] == 0
                        session = await context.new_cdp_session(page)
                        tasks = set()
                        errors = []
                        observed = Counter()
                        async with HTTPFetcher(seed, 10000, False, True) as fetcher:
                            async def mediate(event):
                                request_id = event["requestId"]
                                try:
                                    url = normalize_url_for_deep_crawl(event["request"]["url"])
                                    observed[url] += 1
                                    if origin(url) != origin(seed) or event["request"]["method"] != "GET":
                                        await session.send("Fetch.failRequest", {
                                            "requestId": request_id, "errorReason": "BlockedByClient",
                                        })
                                        return
                                    await fetcher.check_robots(url)
                                    response = await fetcher._request(url, MAX_BODY_BYTES)
                                    headers = [
                                        {"name": name, "value": value}
                                        for name, value in response.headers.items()
                                        if name in {"location", "content-type"}
                                    ]
                                    await session.send("Fetch.fulfillRequest", {
                                        "requestId": request_id,
                                        "responseCode": response.status,
                                        "responseHeaders": headers,
                                        "body": base64.b64encode(response.body).decode("ascii"),
                                    })
                                except Exception as error:
                                    errors.append(type(error).__name__)
                                    try:
                                        await session.send("Fetch.failRequest", {
                                            "requestId": request_id, "errorReason": "Failed",
                                        })
                                    except Exception:
                                        pass

                            def schedule(event):
                                task = asyncio.create_task(mediate(event))
                                tasks.add(task)
                                task.add_done_callback(tasks.discard)

                            session.on("Fetch.requestPaused", schedule)
                            await session.send("Fetch.enable", {
                                "patterns": [{"urlPattern": "*", "requestStage": "Request"}]
                            })
                            try:
                                await page.goto(seed + "start", timeout=15000)
                                assert page.url == seed + "render"
                                assert await page.locator("#result").inner_text() == "Rendered by JavaScript"
                                assert observed[seed + "start"] == observed[seed + "render"] == 1
                                with pytest.raises(Exception):
                                    await page.goto(seed + "escape", timeout=15000)
                                assert hits["/start"] == hits["/render"] == hits["/escape"] == 1
                                assert outside_hits["/forbidden"] == 0
                                assert not errors, errors
                            finally:
                                await context.close()
                                for task in list(tasks):
                                    task.cancel()
                                await asyncio.gather(*tasks, return_exceptions=True)
                    finally:
                        await browser.close()

            asyncio.run(probe())
