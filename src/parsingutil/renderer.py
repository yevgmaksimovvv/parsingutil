"""Sequential JavaScript rendering through the isolated HTTP request authority."""

import asyncio
import base64
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import dataclass

from playwright.async_api import async_playwright

from .adapter import (
    BudgetExceeded, CrawlError, FetchedPage, HTTPFetcher, HTTPResponse,
    MAX_BODY_BYTES, MAX_REDIRECTS, REDIRECTS, RequestBudget,
)
from .cdp import CDPError, CDPPipe, open_cdp_pipe
from .urls import CRAWLER_USER_AGENT, normalize_url_for_deep_crawl

MAX_PAUSED = 32
MAX_EVENTS = 256
MAX_PROTOCOL_EVENTS = 4096
QUIET_SECONDS = 0.25
ROOT_TARGET_TYPES = ("page", "iframe", "worker", "shared_worker", "service_worker",
                     "background_page", "webview", "worklet", "auction_worklet")
ROOT_FILTER = [{"type": kind} for kind in ROOT_TARGET_TYPES] + [{"exclude": True}]
BINDING = "__parsingutilBlockedChannel"
POLICY_SCRIPT = """
(() => {
    const blocked = () => {
        try { globalThis.__parsingutilBlockedChannel('blocked'); } catch (_) {}
        throw new DOMException('Disabled by crawl policy', 'SecurityError');
    };
    for (const name of ['WebSocket', 'RTCPeerConnection', 'webkitRTCPeerConnection',
                         'Worker', 'SharedWorker', 'WebTransport']) {
        if (name in globalThis) {
            Object.defineProperty(globalThis, name, {value: blocked, writable: false,
                                                      configurable: false});
        }
    }
    try {
        if (navigator.serviceWorker)
            Object.defineProperty(navigator.serviceWorker, 'register',
                                  {value: blocked, writable: false, configurable: false});
    } catch (_) {}
    try {
        Object.defineProperty(navigator, 'sendBeacon',
                              {value: blocked, writable: false, configurable: false});
    } catch (_) {}
})();
"""


@dataclass
class RenderedPage(FetchedPage):
    requested_url: str
    canonical_requested_url: str
    blocked_resources: int
    observations: dict[str, int]
    background_skipped: int = 0


class RenderFailure(CrawlError):
    def __init__(self, reason, *, blocked_resources=0, observations=None, fatal=False, background_skipped=0):
        super().__init__(reason)
        self.blocked_resources = blocked_resources
        self.observations = dict(observations or {})
        self.fatal = fatal
        self.background_skipped = background_skipped


class _PageState:
    def __init__(self, url, requested, budget=None):
        self.url = url
        self.requested = requested
        self.budget = budget if budget is not None else RequestBudget()
        self.context = None
        self.target = None
        self.session = None
        self.frame = None
        self.sessions = set()
        self.target_ids = set()
        self.ready = asyncio.Event()
        self.abort = asyncio.Event()
        self.error = None
        self.fatal = False
        self.closing = False
        self.tasks = set()
        self.redirects = {}
        self.inflight = set()
        self.denied_network = set()
        self.events = 0
        self.protocol_events = 0
        self.background_skipped = 0
        self.main_started = False
        self.document = None
        self.observations = Counter()
        self.blocked = 0
        self.last_activity = asyncio.get_running_loop().time()

    def touch(self):
        self.last_activity = asyncio.get_running_loop().time()

    def note(self, reason, *, blocked=False):
        self.observations[reason] += 1
        self.blocked += int(blocked)
        self.touch()

    def fail(self, reason, *, fatal=False):
        if self.error is None:
            self.error = reason
        self.fatal |= fatal
        self.abort.set()

    def failure(self, reason=None):
        return RenderFailure(
            reason or self.error or "Rendering failed",
            blocked_resources=self.blocked, observations=self.observations,
            fatal=self.fatal, background_skipped=self.background_skipped,
        )

    def spawn(self, coroutine):
        if self.closing or self.abort.is_set():
            coroutine.close()
            return
        if len(self.tasks) >= MAX_PAUSED:
            coroutine.close()
            self.fail("Paused request or target budget exceeded")
            return
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)

        def done(finished):
            self.tasks.discard(finished)
            self.touch()
            if not finished.cancelled() and finished.exception() is not None:
                self.fail("Chromium mediation failed", fatal=True)

        task.add_done_callback(done)


def _response_headers(response: HTTPResponse, method: str):
    items = response.header_items or tuple(response.headers.items())
    excluded = {
        "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
        "transfer-encoding", "te", "trailer", "upgrade", "alt-svc",
        "set-cookie", "set-cookie2", "www-authenticate", "content-encoding",
        "cache-control", "expires", "age",
    }
    excluded.update(
        token.strip().lower() for name, value in items if name.lower() == "connection"
        for token in value.split(",")
    )
    if method != "HEAD":
        excluded.add("content-length")
    headers = [{"name": name, "value": value} for name, value in items
               if name.lower() not in excluded]
    headers.append({"name": "cache-control", "value": "no-store"})
    return headers


class ChromiumRenderer:
    def __init__(self, pipe: CDPPipe, fetcher: HTTPFetcher):
        self.pipe = pipe
        self.fetcher = fetcher
        self.state = None
        self.broken = False
        self.startup_targets = set()

    async def start(self):
        # No untrusted page has been loaded in this fresh browser. Preflight
        # and browser-internal targets are not part of any crawl context.
        # Remember only the root target types we will actually auto-attach;
        # never resume pre-existing targets or enable their request authority.
        existing = await self.pipe.send("Target.getTargets", {"filter": ROOT_FILTER})
        self.startup_targets.update(
            info["targetId"] for info in existing["targetInfos"]
            if info["type"] in ROOT_TARGET_TYPES
        )
        self.pipe.event_handler = self._event
        # Top-level pages and network-capable related targets are paused at
        # creation. Each attached page/frame also recursively pauses children.
        await self.pipe.send("Target.setAutoAttach", {
            "autoAttach": True, "waitForDebuggerOnStart": True, "flatten": True,
            "filter": ROOT_FILTER,
        })
        await self.pipe.send("Target.setDiscoverTargets", {
            "discover": True, "filter": [{}],
        })

    def _event(self, message):
        method = message.get("method")
        params = message.get("params", {})
        sid = message.get("sessionId")
        state = self.state
        if method in ("Target.targetCreated", "Target.attachedToTarget"):
            info = params["targetInfo"]
            if method == "Target.targetCreated":
                if (state is not None and state.context is not None
                        and not state.closing
                        and info.get("browserContextId") == state.context
                        and info["type"] not in (*ROOT_TARGET_TYPES, "tab", "browser")):
                    state.note("Unsupported browser target discovered", blocked=True)
                    state.fail("Unsupported browser target", fatal=True)
                return
            if info["targetId"] in self.startup_targets:
                return
            if state is None:
                # No crawl context exists, so this target cannot receive
                # broker authority. Never resume it or attribute its events
                # to a subsequent crawl.
                self.startup_targets.add(info["targetId"])
                return
            if (info.get("browserContextId") != state.context
                    and sid not in state.sessions):
                # Root attachment may also report browser-owned targets in
                # another context. They are outside this page's acquisition.
                # Leave paused and never enable Fetch or resume them.
                return
        if state is None:
            return
        if state.closing or state.abort.is_set():
            return
        state.protocol_events += 1
        if state.protocol_events > MAX_PROTOCOL_EVENTS:
            state.fail("Browser protocol event budget exceeded")
            return
        if method == "Target.attachedToTarget":
            state.spawn(self._attach(state, params, sid))
        elif method == "Fetch.requestPaused":
            state.events += 1
            if state.events > MAX_EVENTS:
                state.fail("Browser request event budget exceeded")
            else:
                state.spawn(self._mediate(state, sid, params))
        elif method == "Fetch.authRequired":
            state.note("Authentication blocked", blocked=True)
            state.spawn(self.pipe.send("Fetch.continueWithAuth", {
                "requestId": params["requestId"],
                "authChallengeResponse": {"response": "CancelAuth"},
            }, session=sid))
        elif method in ("Inspector.targetCrashed", "Target.targetCrashed"):
            if sid in state.sessions or params.get("targetId") in state.target_ids:
                state.fail("Chromium target crashed", fatal=True)
        elif method == "Target.detachedFromTarget":
            detached = params.get("sessionId")
            state.sessions.discard(detached)
            if detached == state.session:
                state.fail("Chromium document target detached", fatal=True)
        elif method == "Runtime.bindingCalled" and params.get("name") == BINDING:
            state.note("Unsupported browser channel blocked", blocked=True)
        elif method == "Network.webSocketCreated":
            state.note("WebSocket blocked", blocked=True)
        elif method == "Browser.downloadWillBegin":
            state.note("Download blocked", blocked=True)
            if params.get("frameId") == state.frame:
                state.fail("Document download blocked")
        elif method == "Page.frameRequestedNavigation":
            url = params.get("url", "")
            if not url.startswith(("http://", "https://", "about:blank", "about:srcdoc")):
                state.note("Unsupported navigation blocked", blocked=True)
                if params.get("frameId") == state.frame:
                    state.fail("Unsupported document navigation")
        elif method == "Network.requestWillBeSent":
            if params.get("request", {}).get("url", "").startswith(("http://", "https://")):
                state.inflight.add((sid, params.get("requestId")))
                state.touch()
        elif method in ("Network.loadingFinished", "Network.loadingFailed"):
            key = (sid, params.get("requestId"))
            if key in state.inflight:
                state.inflight.discard(key)
                state.touch()
                if (method == "Network.loadingFailed" and key not in state.denied_network
                        and not params.get("canceled")):
                    state.note("Resource transport failed")

    async def _attach(self, state, params, parent):
        info = params["targetInfo"]
        sid = params["sessionId"]
        kind = info["type"]
        target = info["targetId"]
        if target in state.target_ids:
            # A related target can be reported by the root and its parent.
            # Only the first session mediates it; never resume the duplicate.
            return
        state.target_ids.add(target)
        if not params["waitingForDebugger"]:
            state.fail("Chromium target was not paused before execution", fatal=True)
            return
        if kind == "page":
            if state.session is not None or info.get("browserContextId") != state.context:
                state.note("Additional page target blocked", blocked=True)
                await self.pipe.send("Target.closeTarget", {"targetId": info["targetId"]})
                return
            state.session = sid
            state.target = info["targetId"]
        elif kind != "iframe" or (
            parent not in state.sessions and info.get("browserContextId") != state.context
        ):
            # Unsupported targets are never resumed. Context disposal closes them.
            category = kind if kind in (*ROOT_TARGET_TYPES, "other") else "unknown"
            state.note("Unsupported browser target blocked: " + category, blocked=True)
            return
        state.sessions.add(sid)
        async def send(method, params=None):
            return await self.pipe.send(method, params, session=sid)
        await send("Target.setAutoAttach", {
            "autoAttach": True, "waitForDebuggerOnStart": True, "flatten": True,
            "filter": [{"type": "page", "exclude": True},
                       {"type": "tab", "exclude": True},
                       {"type": "browser", "exclude": True}, {}],
        })
        await send("Fetch.enable", {
            "patterns": [{"urlPattern": "*", "requestStage": "Request"}],
            "handleAuthRequests": True,
        })
        await send("Network.enable")
        await send("Network.setCacheDisabled", {"cacheDisabled": True})
        await send("Network.setBypassServiceWorker", {"bypass": True})
        await send("Network.setUserAgentOverride", {"userAgent": CRAWLER_USER_AGENT})
        await send("Network.setBlockedURLs", {"urls": ["ws://*", "wss://*", "file://*", "ftp://*"]})
        await send("Page.enable")
        await send("Runtime.enable")
        await send("Runtime.addBinding", {"name": BINDING})
        await send("Page.addScriptToEvaluateOnNewDocument", {"source": POLICY_SCRIPT})
        await send("Runtime.runIfWaitingForDebugger")
        if sid == state.session:
            state.ready.set()

    async def _mediate(self, state, sid, event):
        if sid not in state.sessions:
            state.fail("Request from an unverified target", fatal=True)
            return
        request = event["request"]
        rid = event["requestId"]
        url, method = request["url"], request["method"]
        main = (sid == state.session and event["resourceType"] == "Document"
                and event["frameId"] == state.frame)
        try:
            # Chromium requests the default favicon for browser UI even when
            # the document never references it. It is not DOM content. Deny
            # only this exact unsolicited Other request before transmission;
            # explicit Fetch/XHR/Image requests for the same URL are mediated.
            if (event["resourceType"] == "Other" and method == "GET"
                    and url == self.fetcher.base_origin + "/favicon.ico"):
                state.background_skipped += 1
                network_id = event.get("networkId")
                if network_id:
                    state.denied_network.add((sid, network_id))
                await self.pipe.send("Fetch.failRequest", {
                    "requestId": rid, "errorReason": "BlockedByClient",
                }, session=sid)
                return
            if event["resourceType"] in {"Prefetch", "Ping", "WebSocket"}:
                raise CrawlError("Speculative or alternate resource blocked")
            if "responseStatusCode" in event or "responseErrorReason" in event:
                raise CrawlError("Unexpected response-stage interception")
            if request.get("hasPostData") or request.get("postData"):
                raise CrawlError("Request body blocked")
            previous = event.get("redirectedRequestId")
            if previous:
                chain = state.redirects.pop((sid, previous), None)
                if chain is None or chain[0] != url:
                    raise CrawlError("Browser redirect URL mismatch")
                _, seen = chain
            else:
                seen = frozenset()
                if main:
                    if not state.main_started and url != state.url:
                        raise CrawlError("Browser starting URL mismatch")
                    state.main_started = True
                    state.document = None
            if url in seen or len(seen) > MAX_REDIRECTS:
                raise CrawlError("Redirect loop or limit")
            response = await self.fetcher.broker_request(
                url, method, state.budget, request_headers=request.get("headers"),
            )
            if response.headers.get('content-disposition', '').split(';', 1)[0].strip().lower() == 'attachment':
                raise CrawlError('Download blocked')
            if response.status in REDIRECTS:
                if len(seen) >= MAX_REDIRECTS:
                    raise CrawlError("Redirect limit")
                target = await self.fetcher.broker_redirect(url, response)
                state.redirects[(sid, rid)] = (target, seen | {url})
            elif main:
                if not 200 <= response.status < 300:
                    raise CrawlError(f"HTTP {response.status}")
                media = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                if media not in ("text/html", "application/xhtml+xml") or not response.body:
                    raise CrawlError("Non-HTML or empty document response")
                state.document = (url, response.status, response.headers)
            elif not 200 <= response.status < 300:
                state.note("HTTP resource failure")
            await self.pipe.send("Fetch.fulfillRequest", {
                "requestId": rid, "responseCode": response.status,
                "responseHeaders": _response_headers(response, method),
                "body": base64.b64encode(response.body).decode("ascii"),
            }, session=sid)
        except CDPError:
            state.fail("Chromium request mediation failed", fatal=True)
        except TimeoutError:
            state.fail("Page timeout", fatal=True)
        except BudgetExceeded as error:
            state.note("Network budget exhausted")
            state.fail(str(error))
        except CrawlError as error:
            reason = str(error)
            blocked = ("blocked" in reason.lower() or "disallow" in reason.lower()
                       or "outside" in reason.lower() or "mismatch" in reason.lower())
            state.note(reason, blocked=blocked)
            if reason == 'Network error':
                state.fail(reason, fatal=True)
            if main:
                state.fail(reason)
            network_id = event.get("networkId")
            if network_id:
                state.denied_network.add((sid, network_id))
            await self.pipe.send("Fetch.failRequest", {
                "requestId": rid, "errorReason": "BlockedByClient",
            }, session=sid)
        finally:
            state.touch()

    async def _navigate(self, state):
        state.context = (await self.pipe.send("Target.createBrowserContext", {
            "disposeOnDetach": True,
        }))["browserContextId"]
        await self.pipe.send("Browser.setDownloadBehavior", {
            "behavior": "deny", "browserContextId": state.context, "eventsEnabled": True,
        })
        target = (await self.pipe.send("Target.createTarget", {
            "url": "about:blank", "browserContextId": state.context,
        }))["targetId"]
        await state.ready.wait()
        if target != state.target:
            raise state.failure("Chromium document target mismatch")
        tree = await self.pipe.send("Page.getFrameTree", session=state.session)
        state.frame = tree["frameTree"]["frame"]["id"]
        result = await self.pipe.send("Page.navigate", {"url": state.url}, session=state.session)
        if result.get("errorText") or result.get("isDownload"):
            raise state.failure("Document navigation failed")
        while True:
            if state.abort.is_set() or self.pipe.failed.is_set():
                raise state.failure("Chromium rendering failed")
            await asyncio.sleep(0.05)
            if state.tasks or state.inflight:
                continue
            if asyncio.get_running_loop().time() - state.last_activity < QUIET_SECONDS:
                continue
            try:
                snapshot = await self.pipe.evaluate(state.session, """
                    ({url: location.href, ready: document.readyState,
                      html: document.documentElement?.outerHTML || ''})
                """)
            except CDPError:
                if self.pipe.failed.is_set():
                    raise
                continue  # Execution context may be changing during JS navigation.
            if not snapshot or snapshot.get("ready") != "complete":
                continue
            if state.tasks or state.inflight or state.abort.is_set():
                continue
            if state.document is None:
                raise state.failure("No verified document response")
            final, status, headers = state.document
            try:
                actual = normalize_url_for_deep_crawl(snapshot["url"])
            except (ValueError, UnicodeError):
                raise state.failure("Unsupported final document URL") from None
            if actual != final:
                raise state.failure("Browser final URL mismatch")
            html = snapshot["html"]
            if not html or len(html.encode("utf-8")) > MAX_BODY_BYTES:
                raise state.failure("Empty or oversized rendered document")
            return RenderedPage(
                final, status, headers, html, state.requested, state.url,
                state.blocked, dict(state.observations), state.background_skipped,
            )

    async def render(self, url: str, *, requested_url: str | None = None,
                     budget: RequestBudget | None = None):
        if self.state is not None or self.broken or self.pipe.failed.is_set():
            raise RenderFailure("Chromium renderer unavailable", fatal=True)
        state = self.state = _PageState(url, requested_url or url, budget)
        work = asyncio.create_task(self._navigate(state))
        abort = asyncio.create_task(state.abort.wait())
        disconnected = asyncio.create_task(self.pipe.failed.wait())
        try:
            try:
                async with asyncio.timeout(self.fetcher.timeout):
                    done, _ = await asyncio.wait(
                        (work, abort, disconnected), return_when=asyncio.FIRST_COMPLETED,
                    )
                    if disconnected in done:
                        state.fail("Chromium pipe closed", fatal=True)
                    if state.abort.is_set():
                        raise state.failure()
                    return await work
            except TimeoutError:
                state.fail("Page timeout", fatal=True)
                raise state.failure() from None
            except CDPError:
                state.fail("Chromium command failed", fatal=True)
                raise state.failure() from None
        finally:
            state.closing = True
            for task in (work, abort, disconnected, *state.tasks):
                task.cancel()
            await asyncio.gather(work, abort, disconnected, *state.tasks, return_exceptions=True)
            try:
                if state.context is not None and not self.pipe.failed.is_set():
                    await self.pipe.send("Target.disposeBrowserContext", {
                        "browserContextId": state.context,
                    })
            except CDPError:
                self.broken = True
                raise RenderFailure("Chromium context cleanup failed", fatal=True) from None
            finally:
                self.state = None
                self.broken |= state.fatal or self.pipe.failed.is_set()


@asynccontextmanager
async def open_renderer(fetcher: HTTPFetcher):
    # Playwright supplies the pinned executable; all browser control is through
    # one private flattened CDP pipe, not Playwright's competing target session.
    async with async_playwright() as playwright:
        executable = playwright.chromium.executable_path
    async with open_cdp_pipe(executable) as pipe:
        renderer = ChromiumRenderer(pipe, fetcher)
        await renderer.start()
        try:
            yield renderer
        finally:
            pipe.event_handler = None
