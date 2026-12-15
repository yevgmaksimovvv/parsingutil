"""Real local HTTP regressions for the browser request authority."""

import asyncio

import pytest

from parsingutil.adapter import BudgetExceeded, CrawlError, HTTPFetcher, RequestBudget
from test_crawl_policy import OK, ROBOTS, site

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def fast_pacing(monkeypatch):
    monkeypatch.setattr("parsingutil.adapter.MIN_REQUEST_INTERVAL", 0.01)


def test_broker_get_head_and_pretransmission_denial():
    with site({"/secret": OK}) as (outside, forbidden):
        with site({"/robots.txt": ROBOTS, "/": OK}) as (seed, hits):
            async def run():
                async with HTTPFetcher(seed, 10000, False, True) as broker:
                    budget = RequestBudget()
                    for url, method in ((outside + "secret", "GET"),
                                        (seed, "POST"), (seed + "#fragment", "GET")):
                        with pytest.raises(CrawlError):
                            await broker.broker_request(url, method, budget)
                    assert budget.requests == 0
                    get = await broker.broker_request(seed, "GET", budget)
                    head = await broker.broker_request(seed, "HEAD", budget)
                    assert get.status == head.status == 200
                    assert get.body == OK[2]
                    assert head.body == b""
                    assert budget.requests == 3  # robots + GET + HEAD
                    assert budget.received == len(ROBOTS[2]) + len(OK[2])
            asyncio.run(run())
            assert hits["/"] == 2
            assert hits["/robots.txt"] == 1
            assert forbidden["/secret"] == 0


def test_broker_reserves_each_retry():
    with site({"/": (500, {"Retry-After": "0"}, b"error")}) as (seed, hits):
        async def run():
            async with HTTPFetcher(seed, 10000, True, True) as broker:
                budget = RequestBudget(max_requests=1)
                with pytest.raises(BudgetExceeded):
                    await broker.broker_request(seed, "GET", budget)
        asyncio.run(run())
        assert hits["/"] == 1


def test_broker_response_byte_budget():
    with site({"/": OK}) as (seed, hits):
        async def run():
            async with HTTPFetcher(seed, 10000, True, True) as broker:
                with pytest.raises(BudgetExceeded):
                    await broker.broker_request(seed, "GET", RequestBudget(max_bytes=8))
        asyncio.run(run())
        assert hits["/"] == 1


def test_broker_rejects_redirect_before_next_request():
    with site({"/secret": OK}) as (outside, forbidden):
        with site({"/": (302, {"Location": outside + "secret"}, b"")}) as (seed, hits):
            async def run():
                async with HTTPFetcher(seed, 10000, True, True) as broker:
                    response = await broker.broker_request(seed, "GET", RequestBudget())
                    with pytest.raises(CrawlError, match="outside seed origin"):
                        await broker.broker_redirect(seed, response)
            asyncio.run(run())
            assert hits["/"] == 1
            assert forbidden["/secret"] == 0


def test_broker_preserves_non_success_resource_response():
    with site({"/": (404, {"Content-Type": "text/plain"}, b"not found")}) as (seed, hits):
        async def run():
            async with HTTPFetcher(seed, 10000, True, True) as broker:
                response = await broker.broker_request(seed, "GET", RequestBudget())
                assert response.status == 404
                assert response.body == b"not found"
        asyncio.run(run())
        assert hits["/"] == 1


def test_broker_forwards_content_negotiation_but_not_credentials():
    received = {}

    def respond(headers):
        received.update({key.lower(): value for key, value in headers.items()})
        return (200, {"Content-Type": "application/json"}, b'{"ok":true}')

    with site({"/": respond}) as (seed, hits):
        async def run():
            async with HTTPFetcher(seed, 10000, True, True) as broker:
                response = await broker.broker_request(seed, "GET", RequestBudget(),
                    request_headers={"Accept": "application/json", "Authorization": "secret",
                                     "Cookie": "secret", "Host": "invalid.example",
                                     "User-Agent": "arbitrary", "Accept-Encoding": "gzip"})
                assert response.body == b'{"ok":true}'
        asyncio.run(run())
        assert hits["/"] == 1
        assert received["accept"] == "application/json"
        assert received["user-agent"] == "parsingutil"
        assert received["accept-encoding"] == "identity"
        assert "authorization" not in received and "cookie" not in received
        assert received["host"] != "invalid.example"
