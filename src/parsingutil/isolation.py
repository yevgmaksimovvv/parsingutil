"""Fail-closed Chromium startup for an explicitly provisioned Linux launcher."""

import asyncio
import os
import re
import sys
from contextlib import asynccontextmanager
from pathlib import Path

from playwright.async_api import Browser, Playwright

from .adapter import CrawlError

LAUNCHER_ENV = "PARSINGUTIL_CHROMIUM_LAUNCHER"
STARTUP_TIMEOUT_MS = 20000


class IsolationError(CrawlError):
    """The renderer isolation boundary could not be established."""


def configured_launcher(value: str | None = None) -> str:
    if sys.platform != "linux" or os.geteuid() == 0:
        raise IsolationError("Chromium isolation requires a non-root Linux process")
    path = Path(value if value is not None else os.environ.get(LAUNCHER_ENV, ""))
    if not path.is_absolute() or not path.is_file() or not os.access(path, os.X_OK):
        raise IsolationError(
            "Configure PARSINGUTIL_CHROMIUM_LAUNCHER as an absolute executable "
            "path to a pre-provisioned no-egress Chromium launcher"
        )
    return str(path)


def verify_process(pid: int, executable: str) -> None:
    """Check kernel state of the actual browser, not a launcher's self-report."""
    proc = Path("/proc") / str(pid)
    try:
        if os.readlink(proc / "ns/net") == os.readlink("/proc/self/ns/net"):
            raise IsolationError("Chromium shares the broker network namespace")
        if not os.path.samefile(proc / "exe", executable):
            raise IsolationError("Unexpected Chromium executable")
        fields = dict(line.split(":", 1) for line in
                      (proc / "status").read_text().splitlines() if ":" in line)
        uid = os.geteuid()
        if uid == 0 or [int(x) for x in fields["Uid"].split()] != [uid] * 4:
            raise IsolationError("Chromium is not running as the non-root broker user")
        if int(fields["CapEff"].strip(), 16) or int(fields["CapPrm"].strip(), 16):
            raise IsolationError("Chromium has unexpected effective or permitted capabilities")
        args = (proc / "cmdline").read_bytes().split(b"\0")
        prohibited = (b"--no-sandbox", b"--disable-setuid-sandbox",
                      b"--disable-namespace-sandbox", b"--disable-seccomp-filter-sandbox",
                      b"--single-process", b"--remote-debugging-port")
        if b"--remote-debugging-pipe" not in args or any(
            arg.split(b"=", 1)[0] in prohibited for arg in args
        ):
            raise IsolationError("Chromium has unsafe sandbox or debugging arguments")
        interfaces = {
            line.split(":", 1)[0].strip()
            for line in (proc / "net/dev").read_text().splitlines()[2:]
            if ":" in line
        }
        if interfaces != {"lo"}:
            raise IsolationError("Chromium network namespace has external interfaces")
        # No IPv4 routes other than loopback. IPv6 can expose kernel-generated
        # unreachable default entries on lo; those cannot reach an upstream host.
        for line in (proc / "net/route").read_text().splitlines()[1:]:
            if line.split() and line.split()[0] != "lo":
                raise IsolationError("Chromium network namespace has an external IPv4 route")
        for line in (proc / "net/ipv6_route").read_text().splitlines():
            if line.split() and line.split()[-1] != "lo":
                raise IsolationError("Chromium network namespace has an external IPv6 route")
    except (OSError, KeyError, ValueError):
        raise IsolationError("Cannot verify Chromium process isolation through /proc") from None


def verify_sandbox_report(report: str) -> None:
    if not any("Layer 1 Sandbox" in line and line.rstrip().endswith("Namespace")
               for line in report.splitlines()):
        raise IsolationError("Chromium namespace sandbox is inactive")
    for feature in ("PID namespaces", "Network namespaces", "Seccomp-BPF sandbox"):
        if not re.search(re.escape(feature) + r"\s+Yes\b", report, re.I):
            raise IsolationError("Chromium required sandbox layers are inactive")


async def verify_browser(browser: Browser, executable: str) -> None:
    session = await browser.new_browser_cdp_session()
    try:
        processes = (await session.send("SystemInfo.getProcessInfo"))["processInfo"]
        pids = [p["id"] for p in processes if p["type"] == "browser"]
        if len(pids) != 1 or not isinstance(pids[0], int) or pids[0] <= 0:
            raise IsolationError("Cannot identify the Chromium browser process")
        verify_process(pids[0], executable)
    finally:
        await session.detach()

    # No untrusted document has been opened. Inspect Chromium's own runtime
    # sandbox report, in a disposable context, before returning the browser.
    context = await browser.new_context(service_workers="block", accept_downloads=False)
    try:
        page = await context.new_page()
        await page.goto("chrome://sandbox", timeout=STARTUP_TIMEOUT_MS)
        report = await page.locator("body").inner_text(timeout=STARTUP_TIMEOUT_MS)
        verify_sandbox_report(report)
    finally:
        await context.close()


@asynccontextmanager
async def isolated_browser(playwright: Playwright, *, launcher: str | None = None):
    """Launch and attest a browser before handing it to the request mediator.

    The launcher is trusted deployment configuration, never page-derived.
    It must exec the pinned full Chromium executable inside its dedicated
    namespace with the inherited Playwright pipe intact. No privilege setup
    or fallback launch is performed here. The caller owns the Playwright
    context and must install request mediation before navigating to a site.
    """
    path = configured_launcher(launcher)
    executable = playwright.chromium.executable_path
    if not Path(executable).is_file():
        raise IsolationError("Install the pinned Chromium with python -m playwright install chromium")
    browser = None
    try:
        try:
            async with asyncio.timeout(STARTUP_TIMEOUT_MS / 1000):
                browser = await playwright.chromium.launch(
                    executable_path=path, headless=True, chromium_sandbox=True,
                    timeout=STARTUP_TIMEOUT_MS,
                )
                await verify_browser(browser, executable)
        except IsolationError:
            raise
        except Exception:
            raise IsolationError("Chromium isolation startup failed; check the provisioned launcher and sandbox") from None
        yield browser
    finally:
        if browser is not None:
            await browser.close()
