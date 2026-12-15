"""Bounded, flattened CDP transport over Chromium's inherited private pipe."""

import asyncio
import json
import os
import signal
import sys
import tempfile
from contextlib import asynccontextmanager, suppress
from pathlib import Path

from .adapter import CrawlError
from .isolation import (
    IsolationError, STARTUP_TIMEOUT_MS, configured_launcher,
    verify_process, verify_sandbox_report,
)

MAX_MESSAGE = 32 * 1024 * 1024
MAX_PENDING = 64
COMMAND_TIMEOUT = 20

# Chromium's documented pipe descriptors are 3 (read) and 4 (write).
# Use an exec-only child rather than preexec_fn in the threaded broker.
_PIPE_EXEC = """
import os, sys
os.dup2(0, 3)
os.dup2(1, 4)
fd = os.open(os.devnull, os.O_RDWR)
os.dup2(fd, 0)
os.dup2(fd, 1)
if fd > 4:
    os.close(fd)
os.execv(sys.argv[1], sys.argv[1:])
"""


class CDPError(CrawlError):
    """Fixed diagnostic for a failed or unavailable CDP channel."""


class CDPPipe:
    def __init__(self, process):
        self.process = process
        self.browser_pid = None
        self.browser_group = None
        self.pending = {}
        self.sequence = 0
        self.event_handler = None
        self.failed = asyncio.Event()
        self.writer_lock = asyncio.Lock()
        self.reader = asyncio.create_task(self._read())

    async def _read(self):
        try:
            while True:
                data = await self.process.stdout.readuntil(b"\0")
                message = json.loads(data[:-1])
                if "id" in message:
                    future = self.pending.get(message["id"])
                    if future is not None and not future.done():
                        if "error" in message:
                            future.set_exception(CDPError("Chromium command rejected"))
                        else:
                            future.set_result(message.get("result", {}))
                elif self.event_handler is not None:
                    self.event_handler(message)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        finally:
            self.failed.set()
            for future in self.pending.values():
                if not future.done():
                    future.set_exception(CDPError("Chromium pipe closed"))

    async def send(self, method, params=None, *, session=None):
        if self.failed.is_set():
            raise CDPError("Chromium pipe closed")
        if len(self.pending) >= MAX_PENDING:
            raise CDPError("Chromium command budget exceeded")
        self.sequence += 1
        identifier = self.sequence
        future = asyncio.get_running_loop().create_future()
        self.pending[identifier] = future
        message = {"id": identifier, "method": method, "params": params or {}}
        if session is not None:
            message["sessionId"] = session
        try:
            encoded = json.dumps(message, separators=(",", ":")).encode() + b"\0"
            if len(encoded) > MAX_MESSAGE:
                raise CDPError("Chromium message budget exceeded")
            async with asyncio.timeout(COMMAND_TIMEOUT):
                async with self.writer_lock:
                    self.process.stdin.write(encoded)
                    await self.process.stdin.drain()
                return await future
        except (OSError, TimeoutError):
            raise CDPError("Chromium command transport failed") from None
        finally:
            self.pending.pop(identifier, None)
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                # Consume a transport exception if a write failed first.
                future.exception()

    async def evaluate(self, session, expression):
        response = await self.send("Runtime.evaluate", {
            "expression": expression, "returnByValue": True,
        }, session=session)
        if "exceptionDetails" in response:
            raise CDPError("Chromium evaluation failed")
        return response.get("result", {}).get("value")

    def _kill_groups(self):
        for group in {self.process.pid, self.browser_group} - {None, os.getpgrp()}:
            # A test-only privileged launcher may have a root monitor in its
            # own group; the attested browser's unprivileged group is separate.
            with suppress(ProcessLookupError, PermissionError):
                os.killpg(group, signal.SIGKILL)

    async def close(self):
        self.event_handler = None
        try:
            if not self.failed.is_set():
                with suppress(CDPError, TimeoutError):
                    async with asyncio.timeout(2):
                        await self.send("Browser.close")
            self.process.stdin.close()
            try:
                async with asyncio.timeout(5):
                    await self.process.wait()
            except TimeoutError:
                self._kill_groups()
                async with asyncio.timeout(5):
                    await self.process.wait()
        finally:
            # Even if the browser leader exited or cleanup was cancelled, no
            # descendant may outlive this dedicated process group.
            self._kill_groups()
            try:
                async with asyncio.timeout(5):
                    await self.process.wait()
            finally:
                self.reader.cancel()
                await asyncio.gather(self.reader, return_exceptions=True)


async def _verify(pipe: CDPPipe, executable: str):
    processes = (await pipe.send("SystemInfo.getProcessInfo"))["processInfo"]
    pids = [p["id"] for p in processes if p["type"] == "browser"]
    if len(pids) != 1 or not isinstance(pids[0], int) or pids[0] <= 0:
        raise IsolationError("Cannot identify the Chromium browser process")
    verify_process(pids[0], executable)
    pipe.browser_pid = pids[0]
    group = os.getpgid(pipe.browser_pid)
    if group == os.getpgrp() or os.getsid(pipe.browser_pid) == os.getsid(0):
        raise IsolationError("Chromium does not have a dedicated process session")
    pipe.browser_group = group
    context = (await pipe.send("Target.createBrowserContext", {
        "disposeOnDetach": True,
    }))["browserContextId"]
    try:
        target = (await pipe.send("Target.createTarget", {
            "url": "about:blank", "browserContextId": context,
        }))["targetId"]
        session = (await pipe.send("Target.attachToTarget", {
            "targetId": target, "flatten": True,
        }))["sessionId"]
        result = await pipe.send("Page.navigate", {"url": "chrome://sandbox"}, session=session)
        if result.get("errorText"):
            raise IsolationError("Cannot inspect Chromium sandbox")
        while True:
            report = await pipe.evaluate(session, "document.body?.innerText || ''")
            if isinstance(report, str) and "Seccomp-BPF sandbox" in report:
                verify_sandbox_report(report)
                break
            await asyncio.sleep(0.05)
    finally:
        await pipe.send("Target.disposeBrowserContext", {"browserContextId": context})


@asynccontextmanager
async def open_cdp_pipe(executable: str, *, launcher: str | None = None):
    """Run only the trusted launcher; no TCP listener or privilege setup."""
    path = configured_launcher(launcher)
    if not Path(executable).is_file():
        raise IsolationError("Install the pinned Chromium with python -m playwright install chromium")
    with tempfile.TemporaryDirectory(prefix="parsingutil-chromium-") as profile:
        env = {"PATH": "/usr/bin:/bin", "HOME": profile, "TMPDIR": profile,
               "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8"}
        process = None
        pipe = None
        try:
            try:
                async with asyncio.timeout(STARTUP_TIMEOUT_MS / 1000):
                    process = await asyncio.create_subprocess_exec(
                        sys.executable, "-I", "-c", _PIPE_EXEC, path,
                        "--headless=new", "--remote-debugging-pipe",
                        "--user-data-dir=" + profile + "/profile",
                        "--no-startup-window", "--no-first-run",
                        "--no-default-browser-check", "--disable-background-networking",
                        "--disable-component-update", "--disable-sync", "--disable-extensions",
                        "--disable-default-apps", "--disable-breakpad",
                        "--disable-crash-reporter", "--no-proxy-server", "--disable-quic",
                        "--host-resolver-rules=MAP * ~NOTFOUND",
                        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.DEVNULL, env=env,
                        start_new_session=True, limit=MAX_MESSAGE,
                    )
                    pipe = CDPPipe(process)
                    await _verify(pipe, executable)
            except IsolationError:
                raise
            except Exception:
                raise IsolationError(
                    "Chromium pipe startup failed; check the provisioned launcher and sandbox"
                ) from None
            yield pipe
        finally:
            if pipe is not None:
                await pipe.close()
            elif process is not None:
                with suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
                await process.wait()
