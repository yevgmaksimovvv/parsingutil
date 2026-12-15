"""Minimal, test-only proof of an isolated Chromium process and CDP broker.

No production renderer, workflow changes, global sysctl changes or sandbox
bypasses are part of this experiment.
"""

import asyncio
import base64
import json
import os
import re
import shlex
import shutil
import subprocess
from collections import Counter
from pathlib import Path

import pytest

from parsingutil.adapter import HTTPFetcher, MAX_BODY_BYTES
from contextlib import asynccontextmanager
from parsingutil.cdp import open_cdp_pipe
from parsingutil.renderer import ChromiumRenderer, RenderFailure
from parsingutil.urls import normalize_url_for_deep_crawl, origin
from test_crawl_policy import site, OK, ROBOTS


@asynccontextmanager
async def _playwright_probe(playwright, launcher):
    browser = await playwright.chromium.launch(
        executable_path=launcher, headless=True, chromium_sandbox=True, timeout=20000,
    )
    try:
        yield browser
    finally:
        await browser.close()


def _command(args, *, timeout=10):
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout)


def _step_summary(markdown):
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as stream:
            stream.write(markdown.rstrip() + "\n\n")


@pytest.mark.browser
def test_root_provisioned_namespace_sandboxed_chromium_and_cdp_broker(tmp_path, monkeypatch):
    from playwright.async_api import async_playwright

    assert os.geteuid() != 0, "The test and broker must run as the ordinary runner user"
    sudo = shutil.which("sudo")
    unshare = shutil.which("unshare")
    setpriv = shutil.which("setpriv")
    ip = shutil.which("ip")
    assert sudo and unshare and setpriv and ip, "sudo, unshare, setpriv and iproute2 are required"

    # First establish that the approved privileged network-namespace operation
    # works on this exact standard hosted runner. The probe changes no host state.
    namespace_probe = r"""
printf "netns=%s\n" "$(readlink /proc/self/ns/net)"
printf "links="
ip -j link show
printf "\nroutes4="
ip -j route show
printf "\nroutes6="
ip -6 -j route show
"""
    provision = _command([
        sudo, "-n", unshare, "--net", "--", "/bin/sh", "-c",
        namespace_probe.replace("ip ", shlex.quote(ip) + " "),
    ])
    assert provision.returncode == 0, (
        "sudo unshare --net failed; no fallback is permitted: " + provision.stderr.strip()
    )
    parent_netns = os.readlink("/proc/self/ns/net")
    probe_netns = re.search(r"^netns=(.+)$", provision.stdout, re.M).group(1)
    probe_links = json.loads(re.search(r"^links=(\[.*\])$", provision.stdout, re.M).group(1))
    probe_routes4 = json.loads(re.search(r"^routes4=(\[.*\])$", provision.stdout, re.M).group(1))
    probe_routes6 = json.loads(re.search(r"^routes6=(\[.*\])$", provision.stdout, re.M).group(1))
    assert probe_netns != parent_netns, "sudo unshare did not create a distinct network namespace"
    assert [link["ifname"] for link in probe_links] == ["lo"], probe_links
    assert probe_routes4 == [], probe_routes4
    assert all(
        route.get("dev") == "lo" and route.get("dst") != "default"
        and "gateway" not in route for route in probe_routes6
    ), probe_routes6
    _step_summary(
        "### Renderer isolation preflight\n"
        "- sudo unshare --net: **passed**\n"
        f"- Parent network namespace: {parent_netns}\n"
        f"- Probe network namespace: {probe_netns}\n"
        "- Netlink interfaces: lo only; no IPv4 default route or external IPv6 route."
    )

    # The fixture servers and HTTPFetcher stay in the parent namespace.
    with site({"/forbidden": OK}) as (outside, outside_hits):
        html = b"""<html><body><p id='result'>initial</p>
        <script>
        document.getElementById('result').textContent = 'Rendered by JavaScript';
        const link = document.createElement('a');
        link.id = 'rendered-link';
        link.href = '/next';
        link.textContent = 'Link created by JavaScript';
        document.body.appendChild(link);
        </script></body></html>"""
        with site({
            "/robots.txt": ROBOTS,
            "/start": (302, {"Location": "/render"}, b""),
            "/render": (200, {"Content-Type": "text/html; charset=utf-8"}, html),
            "/escape": (302, {"Location": outside + "forbidden"}, b""),
            "/unmediated": OK,
        }) as (seed, hits):
            profile_name = None
            profile_path = None
            profile_installed = False
            profile_loaded = False
            monkeypatch.setattr("parsingutil.adapter.MIN_REQUEST_INTERVAL", 0.01)

            try:
                async def probe():
                    nonlocal profile_name, profile_path, profile_installed, profile_loaded
                    async with async_playwright() as pw:
                        binary = os.path.realpath(pw.chromium.executable_path)
                        assert Path(binary).is_file(), "Pinned Playwright Chromium binary is missing"

                        restriction_path = Path(
                            "/proc/sys/kernel/apparmor_restrict_unprivileged_userns"
                        )
                        assert restriction_path.is_file(), (
                            "Ubuntu AppArmor userns restriction state is unavailable"
                        )
                        restriction = restriction_path.read_text(encoding="ascii").strip()
                        assert restriction in {"0", "1"}, "Unexpected AppArmor userns restriction value"

                        if restriction == "1":
                            parser = shutil.which("apparmor_parser")
                            assert parser, "AppArmor restricts user namespaces but apparmor_parser is unavailable"
                            profile_name = f"parsingutil-chromium-{os.getpid()}"
                            profile_path = Path("/etc/apparmor.d") / profile_name
                            profile_source = tmp_path / profile_name
                            profile_source.write_text(
                                "abi <abi/4.0>,\n"
                                "include <tunables/global>\n\n"
                                f"profile {profile_name} {binary} flags=(unconfined) {{\n"
                                "    userns,\n"
                                "}\n",
                                encoding="utf-8",
                            )
                            install = _command([
                                sudo, "-n", "install", "-o", "root", "-g", "root",
                                "-m", "0444", str(profile_source), str(profile_path),
                            ])
                            assert install.returncode == 0, install.stderr
                            profile_installed = True
                            loaded = _command([sudo, "-n", parser, "-r", "-W", str(profile_path)])
                            assert loaded.returncode == 0, (
                                "Exact-path AppArmor profile failed to load: " + loaded.stderr
                            )
                            profile_loaded = True
                            stat = _command([sudo, "-n", "stat", "-c", "%u:%g:%a", str(profile_path)])
                            assert stat.returncode == 0 and stat.stdout.strip() == "0:0:444", (
                                "AppArmor profile must be root-owned and non-writable: "
                                + stat.stdout + stat.stderr
                            )
                            active = _command([
                                sudo, "-n", "cat", "/sys/kernel/security/apparmor/profiles",
                            ])
                            assert active.returncode == 0 and profile_name in active.stdout, (
                                "The exact-path AppArmor profile is not active: " + active.stderr
                            )

                        report = tmp_path / "renderer-namespace.txt"
                        report.touch()
                        report.chmod(0o666)
                        uid, gid = os.getuid(), os.getgid()
                        namespace_script = r"""
report=$1
uid=$2
gid=$3
binary=$4
setpriv=$5
ip=$6
shift 6
{
    printf "netns=%s\n" "$(readlink /proc/self/ns/net)"
    printf "browser_pid=%s\nbrowser_uid=%s\nbrowser_euid=%s\n" "$$" "$uid" "$uid"
} > "$report"
"$ip" -j link show > "$report.links"
"$ip" -j route show > "$report.routes4"
"$ip" -6 -j route show > "$report.routes6"
chmod 0666 "$report" "$report.links" "$report.routes4" "$report.routes6"
# sudo closes descriptors >= 3 by default. Move Playwright's private pipe
# onto stdin/stdout before sudo, then restore it after entering the namespace.
exec 3<&0 4>&1
exec 0</dev/null
exec 1>&2
exec "$setpriv" --reuid="$uid" --regid="$gid" --init-groups -- "$binary" "$@"
"""
                        launcher = tmp_path / "isolated-chromium"
                        launcher.write_text(
                            "#!/bin/sh\nset -eu\n"
                            "exec 0<&3 1>&4\n"
                            f"exec {shlex.quote(sudo)} -n {shlex.quote(unshare)} --net -- "
                            f"/bin/sh -c {shlex.quote(namespace_script)} parsingutil "
                            f"{shlex.quote(str(report))} {uid} {gid} "
                            f"{shlex.quote(binary)} {shlex.quote(setpriv)} {shlex.quote(ip)} \"$@\"\n",
                            encoding="utf-8",
                        )
                        launcher.chmod(0o700)

                        async with _playwright_probe(pw, str(launcher)) as browser:
                            context = await browser.new_context(
                                service_workers="block", accept_downloads=False
                            )
                            try:
                                page = await context.new_page()
                                page.set_default_navigation_timeout(10000)

                                evidence = report.read_text(encoding="utf-8")
                                browser_netns = re.search(r"^netns=(.+)$", evidence, re.M).group(1)
                                browser_links = json.loads(Path(str(report) + ".links").read_text())
                                browser_routes4 = json.loads(Path(str(report) + ".routes4").read_text())
                                browser_routes6 = json.loads(Path(str(report) + ".routes6").read_text())
                                assert [link["ifname"] for link in browser_links] == ["lo"], browser_links
                                assert browser_routes4 == [], browser_routes4
                                assert all(
                                    route.get("dev") == "lo" and route.get("dst") != "default"
                                    and "gateway" not in route for route in browser_routes6
                                ), browser_routes6
                                browser_pid = int(re.search(r"^browser_pid=(\d+)$", evidence, re.M).group(1))
                                assert browser_netns != parent_netns
                                assert os.readlink(f"/proc/{browser_pid}/ns/net") == browser_netns
                                status = Path(f"/proc/{browser_pid}/status").read_text(encoding="utf-8")
                                uid_line = next(line for line in status.splitlines() if line.startswith("Uid:"))
                                process_uids = [int(value) for value in uid_line.split()[1:]]
                                assert process_uids == [uid, uid, uid, uid], uid_line
                                assert uid != 0
                                command_line = [
                                    value.decode("utf-8", errors="replace")
                                    for value in Path(f"/proc/{browser_pid}/cmdline").read_bytes().split(b"\0")
                                    if value
                                ]
                                assert os.path.realpath(f"/proc/{browser_pid}/exe") == binary
                                assert "--no-sandbox" not in command_line
                                assert "--remote-debugging-pipe" in command_line

                                # chrome://sandbox reports active Chromium sandbox layers,
                                # rather than relying only on the launch option.
                                await page.goto("chrome://sandbox")
                                sandbox_text = await page.locator("body").inner_text()
                                assert any(
                                    "Layer 1 Sandbox" in line and line.rstrip().endswith("Namespace")
                                    for line in sandbox_text.splitlines()
                                ), sandbox_text
                                for feature in (
                                    "PID namespaces",
                                    "Network namespaces", "Seccomp-BPF sandbox",
                                ):
                                    assert re.search(
                                        re.escape(feature) + r"\s+Yes", sandbox_text, re.I
                                    ), f"{feature} is not active:\n{sandbox_text}"

                                # Without CDP interception, both the allowed local origin
                                # and a distinct forbidden origin must be unreachable.
                                for direct_url in (seed + "unmediated", outside + "forbidden"):
                                    with pytest.raises(Exception):
                                        await page.goto(direct_url, timeout=2500)
                                assert hits["/unmediated"] == 0
                                assert outside_hits["/forbidden"] == 0
                                # Isolate direct-egress failures from the broker navigation:
                                # Chromium may asynchronously commit chrome-error after goto raises.
                                await page.close()
                                page = await context.new_page()
                                page.set_default_navigation_timeout(10000)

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
                                            if (
                                                origin(url) != origin(seed)
                                                or event["request"]["method"] != "GET"
                                            ):
                                                await session.send("Fetch.failRequest", {
                                                    "requestId": request_id,
                                                    "errorReason": "BlockedByClient",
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
                                                    "requestId": request_id,
                                                    "errorReason": "Failed",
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
                                        assert await page.locator("#rendered-link").evaluate("(element) => element.href") == seed + "next"
                                        assert observed[seed + "start"] == 1
                                        assert observed[seed + "render"] == 1

                                        # The first hop is brokered; the cross-origin redirect
                                        # is paused and denied before the forbidden server sees it.
                                        with pytest.raises(Exception):
                                            await page.goto(seed + "escape", timeout=10000)
                                        denied = normalize_url_for_deep_crawl(outside + "forbidden")
                                        assert observed[denied] == 1
                                        assert outside_hits["/forbidden"] == 0
                                        assert hits["/start"] == hits["/render"] == hits["/escape"] == 1
                                        assert hits["/robots.txt"] == 1
                                        assert hits["/unmediated"] == 0
                                        assert not errors, errors
                                    finally:
                                        await context.close()
                                        for task in list(tasks):
                                            task.cancel()
                                        await asyncio.gather(*tasks, return_exceptions=True)

                                _step_summary(
                                    "### Sandboxed Chromium / CDP broker proof\n"
                                    f"- Browser PID / UID: {browser_pid} / {uid} (non-root)\n"
                                    f"- Browser network namespace: {browser_netns} (separate from broker)\n"
                                    "- Browser namespace interfaces: lo only; no IPv4 default route or external IPv6 route.\n"
                                    f"- Chromium executable: {binary}\n"
                                    f"- Exact-path AppArmor profile: {profile_name or 'not required (kernel restriction=0)'}\n"
                                    "- no-sandbox: absent; remote-debugging-pipe: present.\n"
                                    "- chrome://sandbox: Layer 1 sandbox is Namespace; PID, Network and Seccomp-BPF sandbox report Yes.\n"
                                    "- Direct browser requests to allowed and forbidden local servers: zero server hits.\n"
                                    "- CDP + HTTPFetcher: same-origin redirect and JavaScript-rendered content/link succeeded.\n"
                                    "- Cross-origin redirect: denied at request stage; forbidden server hits: zero.\n"
                                    "- Feasibility only; HTTPS, frames, workers, DNS rebinding, cancellation and full product integration remain unproven."
                                )
                            finally:
                                await context.close()


                        # The public Playwright CDPSession cannot address arbitrary
                        # flattened session IDs. Exercise the private raw pipe on
                        # the same pinned binary and isolation boundary instead.
                        async with open_cdp_pipe(binary, launcher=str(launcher)) as pipe:
                            # Prove the actual production transport cannot send
                            # direct requests even before Fetch interception.
                            direct_context = (await pipe.send("Target.createBrowserContext", {
                                "disposeOnDetach": True,
                            }))["browserContextId"]
                            try:
                                for direct_url in (seed + "unmediated", outside + "forbidden"):
                                    direct_target = (await pipe.send("Target.createTarget", {
                                        "url": "about:blank", "browserContextId": direct_context,
                                    }))["targetId"]
                                    direct_sid = (await pipe.send("Target.attachToTarget", {
                                        "targetId": direct_target, "flatten": True,
                                    }))["sessionId"]
                                    outcome = await pipe.send("Page.navigate", {
                                        "url": direct_url,
                                    }, session=direct_sid)
                                    assert outcome.get("errorText")
                            finally:
                                await pipe.send("Target.disposeBrowserContext", {
                                    "browserContextId": direct_context,
                                })
                            assert hits["/unmediated"] == outside_hits["/forbidden"] == 0
                            events = asyncio.Queue(maxsize=32)

                            def on_event(message):
                                if message.get("method") == "Target.attachedToTarget":
                                    events.put_nowait(message)

                            pipe.event_handler = on_event
                            await pipe.send("Target.setAutoAttach", {
                                "autoAttach": True, "waitForDebuggerOnStart": True,
                                "flatten": True,
                                "filter": [{"type": "page"}, {"exclude": True}],
                            })
                            context_id = (await pipe.send("Target.createBrowserContext", {
                                "disposeOnDetach": True,
                            }))["browserContextId"]
                            try:
                                target_id = (await pipe.send("Target.createTarget", {
                                    "url": "about:blank", "browserContextId": context_id,
                                }))["targetId"]
                                async with asyncio.timeout(10):
                                    while True:
                                        attached = (await events.get())["params"]
                                        if attached["targetInfo"]["targetId"] == target_id:
                                            break
                                assert attached["waitingForDebugger"]
                                sid = attached["sessionId"]
                                await pipe.send("Fetch.enable", {
                                    "patterns": [{"urlPattern": "*", "requestStage": "Request"}],
                                }, session=sid)
                                await pipe.send("Runtime.runIfWaitingForDebugger", session=sid)
                                assert await pipe.evaluate(sid, "6 * 7") == 42
                            finally:
                                await pipe.send("Target.disposeBrowserContext", {
                                    "browserContextId": context_id,
                                })
                            pipe.event_handler = None
                            await pipe.send("Target.setAutoAttach", {
                                "autoAttach": False, "waitForDebuggerOnStart": False,
                                "flatten": True,
                            })
                            favicon_before = hits['/favicon.ico']
                            async with HTTPFetcher(seed, 10000, False, True) as fetcher:
                                renderer = ChromiumRenderer(pipe, fetcher)
                                await renderer.start()
                                rendered = await renderer.render(seed + "start")
                                assert rendered.url == seed + "render"
                                assert rendered.canonical_requested_url == seed + "start"
                                assert "Rendered by JavaScript" in rendered.html
                                assert "Link created by JavaScript" in rendered.html
                                assert not rendered.observations
                                assert rendered.background_skipped >= 1
                                assert hits["/favicon.ico"] == favicon_before
                                with pytest.raises(RenderFailure):
                                    await renderer.render(seed + "escape")
                                assert outside_hits["/forbidden"] == 0
                                assert hits["/start"] == hits["/render"] == 2

                asyncio.run(probe())
            finally:
                cleanup_errors = []
                if profile_loaded:
                    parser = shutil.which("apparmor_parser")
                    unload = _command([sudo, "-n", parser, "-R", str(profile_path)])
                    if unload.returncode != 0:
                        cleanup_errors.append(unload.stderr.strip())
                if profile_installed:
                    remove = _command([sudo, "-n", "rm", "-f", str(profile_path)])
                    if remove.returncode != 0:
                        cleanup_errors.append(remove.stderr.strip())
                assert not cleanup_errors, "Temporary AppArmor profile cleanup failed: " + "; ".join(cleanup_errors)
