"""The submit_* methods submit without polling, and check_status() checks once
without the result."""

import asyncio
import base64
import gzip
import tracemalloc
import dataclasses
from types import SimpleNamespace
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from datalab_sdk import _status as status_reader
from datalab_sdk import (
    AgentOptions,
    AsyncDatalabClient,
    ConvertOptions,
    DatalabAPIError,
    DatalabClient,
    DatalabProcessingError,
    DatalabResponseError,
    DatalabError,
    DatalabNotFoundError,
    DatalabPollingTimeoutError,
    DatalabRateLimitError,
    DatalabServerError,
    DatalabTimeoutError,
    DatalabTransferTimeoutError,
    DatalabValidationError,
    ExtractOptions,
    FormFillingOptions,
    RequestStatus,
    SegmentOptions,
    SubmittedRequest,
)

_URL = "https://example.invalid/local.pdf"
_DONE = {"status": "complete", "success": True}
_PDF = base64.b64encode(b"%PDF-1.4 local").decode()


@pytest.fixture(autouse=True)
def _no_retry_delay(monkeypatch):
    monkeypatch.setattr(
        AsyncDatalabClient._poll_get_with_retry.retry, "wait", lambda _: 0
    )


@asynccontextmanager
async def _server(polls=None, submit_body=None):
    """A local API. POST /api/v1/{route} submits; each GET of
    /api/v1/{route}/{id} returns the next body of polls, then the last one."""
    polls = list(polls or [_DONE])
    seen = {"posts": [], "gets": [], "queries": [], "signed": 0}

    async def submit(request):
        seen["posts"].append((request.path, await request.read()))
        route = request.match_info["route"]
        body = submit_body or {
            "success": True,
            "request_id": "req-1",
            "request_check_url": str(server.make_url(f"/api/v1/{route}/req-1")),
            "checkpoint_reused": True,
        }
        return web.json_response(body)

    async def poll(request):
        seen["gets"].append(request.path)
        seen["queries"].append(dict(request.query))
        body = polls[min(len(seen["gets"]), len(polls)) - 1]
        if body == "signed":
            body = {**_DONE, "result_url": str(server.make_url("/signed"))}
        return web.json_response(body)

    async def signed(request):
        seen["signed"] += 1
        return web.json_response({**_DONE, "markdown": "# signed"})

    app = web.Application()
    app.router.add_post("/api/v1/{route}", submit)
    app.router.add_get("/api/v1/{route}/{request_id}", poll)
    app.router.add_get("/signed", signed)
    async with TestServer(app) as server:
        yield str(server.make_url("")), seen


# (submit method, blocking method, kwargs for both, route, completed body)
CASES = [
    (
        "submit_convert",
        "convert",
        {"file_url": _URL, "options": ConvertOptions(output_format="json")},
        "convert",
        {**_DONE, "output_format": "json", "json": {"a": 1}},
    ),
    (
        "submit_extract",
        "extract",
        {"file_url": _URL, "options": ExtractOptions(page_schema='{"a": {}}')},
        "extract",
        {**_DONE, "extraction_schema_json": '{"a": 1}'},
    ),
    (
        "submit_segment",
        "segment",
        {"file_url": _URL, "options": SegmentOptions(segmentation_schema="{}")},
        "segment",
        {**_DONE, "segmentation_results": {"segments": []}},
    ),
    (
        "submit_agent",
        "run_agent",
        {"file_url": _URL, "options": AgentOptions(processor="jats")},
        "agent",
        {**_DONE, "output_shape": "markdown", "markdown": "# x"},
    ),
    (
        "submit_track_changes",
        "track_changes",
        {"file_url": _URL},
        "track-changes",
        {**_DONE, "output_format": "markdown,html,chunks", "markdown": "# x"},
    ),
    (
        "submit_create_document",
        "create_document",
        {"markdown": "# x"},
        "create-document",
        {**_DONE, "output_format": "docx", "output_base64": _PDF},
    ),
    (
        "submit_fill",
        "fill",
        {
            "file_url": _URL,
            "options": FormFillingOptions(field_data={"name": {"value": "x"}}),
        },
        "fill",
        {**_DONE, "output_format": "pdf", "output_base64": _PDF},
    ),
    (
        "submit_form_fields",
        "form_fields",
        {"file_url": _URL},
        "form-fields",
        {**_DONE, "pages": [], "json": {"fields": []}},
    ),
    (
        "submit_redact",
        "redact",
        {"file_url": _URL},
        "redact",
        {**_DONE, "redacted_document": _PDF, "verdict": "PASS"},
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("submit,blocking,kwargs,route,body", CASES)
async def test_submit_sends_the_blocking_request_and_does_not_poll(
    submit, blocking, kwargs, route, body
):
    async with _server([body]) as (url, seen):
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            submitted = await getattr(c, submit)(**kwargs)
            assert seen["gets"] == []
            await getattr(c, blocking)(**kwargs, poll_interval=0)

    assert submitted == SubmittedRequest(
        request_id="req-1",
        check_url=f"{url}/api/v1/{route}/req-1",
        checkpoint_reused=True,
    )
    (submit_path, submit_body), (blocking_path, blocking_body) = seen["posts"]
    assert submit_path == blocking_path == f"/api/v1/{route}"
    # Multipart boundaries differ between requests; compare without them.
    if submit_body.startswith(b"--"):
        submit_body = submit_body.replace(submit_body.split(b"\r\n")[0], b"")
        blocking_body = blocking_body.replace(blocking_body.split(b"\r\n")[0], b"")
    assert submit_body == blocking_body


@pytest.mark.asyncio
@pytest.mark.parametrize("submit,blocking,kwargs,route,body", CASES)
async def test_check_status_then_get_result_returns_the_blocking_result(
    submit, blocking, kwargs, route, body
):
    async with _server([body]) as (url, seen):
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            submitted = await getattr(c, submit)(**kwargs)
            status = await c.check_status(submitted.check_url)
            result = await c.get_result(submitted.check_url, poll_interval=0)
            expected = await getattr(c, blocking)(**kwargs, poll_interval=0)

    assert status.done
    assert status.success is True
    assert status.request_id == "req-1"
    assert seen["queries"][0] == {"include_result": "false"}
    # Only the submit response says whether a checkpoint was reused, so the
    # blocking result has it and get_result() does not.
    if hasattr(expected, "checkpoint_reused"):
        expected = dataclasses.replace(expected, checkpoint_reused=None)
    assert result == expected


@pytest.mark.asyncio
async def test_check_status_while_processing_makes_one_request():
    processing = {"status": "processing", "success": True, "progress_percent": 40}
    async with _server([processing, _DONE]) as (url, seen):
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            status = await c.check_status("req-1", endpoint="convert")

    assert seen["gets"] == ["/api/v1/convert/req-1"]
    assert seen["queries"] == [{"include_result": "false"}]
    assert status == RequestStatus(
        request_id="req-1",
        check_url=f"{url}/api/v1/convert/req-1",
        status="processing",
        progress_percent=40,
    )
    assert not status.done
    assert status.success is None


@pytest.mark.asyncio
async def test_check_status_does_not_download_a_signed_result():
    async with _server(["signed"]) as (url, seen):
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            status = await c.check_status(f"{url}/api/v1/marker/req-1")

    assert status.done and status.success is True
    assert seen["signed"] == 0


def _streamed(*parts, endless=None):
    """A status route that writes parts, then endless bytes if given."""

    async def handler(request):
        response = web.StreamResponse()
        await response.prepare(request)
        for part in parts:
            await response.write(part)
        while endless is not None:
            await response.write(endless)
            await asyncio.sleep(0.001)
        await response.write_eof()
        return response

    app = web.Application()
    app.router.add_get("/api/v1/{route}/{request_id}", handler)
    return TestServer(app)


@pytest.mark.asyncio
async def test_check_status_stops_reading_a_large_result_in_the_api_field_order():
    """An API without status-only responses sends progress_percent and
    status, then the result, then success and error. A large result is not
    read past the limit, and success is unknown."""
    server = _streamed(
        b'{"progress_percent": 100, "status": "complete", "markdown": "',
        endless=b"x" * 65536,
    )
    async with server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(
            api_key="local-test-only", base_url=url, timeout=5
        ) as c:
            status = await asyncio.wait_for(
                c.check_status("req-1", endpoint="convert"), timeout=2
            )

    assert status.done
    assert (status.success, status.error) == (None, None)


@pytest.mark.asyncio
async def test_check_status_reads_success_after_a_small_result():
    server = _streamed(
        b'{"progress_percent": 30, "status": "complete", "markdown": "# x", ',
        b'"success": false, "error": "no pages", "page_count": 0}',
    )
    async with server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            status = await c.check_status("req-1", endpoint="convert")

    assert status.done
    assert (status.success, status.error) == (False, "no pages")


@pytest.mark.asyncio
async def test_check_status_caps_a_large_result_sent_in_one_write():
    server = _streamed(
        b'{"progress_percent": 100, "status": "complete", "markdown": "'
        + b"x" * (8 * 1024 * 1024)
        + b'", "success": true, "error": null}'
    )
    async with server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            status = await c.check_status("req-1", endpoint="convert")

    assert status.done
    assert status.success is None


@pytest.mark.asyncio
async def test_check_status_asks_for_and_requires_an_uncompressed_body():
    headers = []

    async def gzipped(request):
        headers.append(request.headers.get("Accept-Encoding"))
        body = gzip.compress(b'{"status": "complete", "success": true}')
        return web.Response(body=body, headers={"Content-Encoding": "gzip"})

    app = web.Application()
    app.router.add_get("/api/v1/{route}/{request_id}", gzipped)
    async with TestServer(app) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(DatalabResponseError, match="gzip-encoded") as info:
                await c.check_status("req-1", endpoint="convert")

    assert headers == ["identity"]
    assert info.value.request_id == "req-1"


@pytest.mark.asyncio
async def test_check_status_does_not_decompress_a_gzip_body():
    """A small gzip body that expands to 64 MiB is refused without being
    decompressed."""
    expanded = 64 * 1024 * 1024
    body = gzip.compress(
        b'{"status": "complete", "markdown": "' + b"x" * expanded + b'"}'
    )

    async def gzipped(request):
        return web.Response(body=body, headers={"Content-Encoding": "gzip"})

    app = web.Application()
    app.router.add_get("/api/v1/{route}/{request_id}", gzipped)
    async with TestServer(app) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            tracemalloc.start()
            try:
                with pytest.raises(DatalabResponseError, match="gzip-encoded"):
                    await c.check_status("req-1", endpoint="convert")
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()

    assert len(body) < 1024 * 1024
    assert peak < 8 * 1024 * 1024


@pytest.mark.asyncio
async def test_check_status_reads_only_the_start_of_a_large_error_body():
    async def endless_error(request):
        response = web.StreamResponse(status=502)
        await response.prepare(request)
        while True:
            await response.write(b"x" * 65536)
            await asyncio.sleep(0.001)

    app = web.Application()
    app.router.add_get("/api/v1/{route}/{request_id}", endless_error)
    async with TestServer(app) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(
            api_key="local-test-only", base_url=url, timeout=5
        ) as c:
            with pytest.raises(DatalabServerError) as info:
                await asyncio.wait_for(
                    c.check_status("req-1", endpoint="convert"), timeout=2
                )

    assert info.value.status_code == 502


def _finished_body(size):
    """A finished poll body of exactly size bytes with no success field."""
    head = b'{"status": "complete", "markdown": "'
    tail = b'"}'
    return head + b"x" * (size - len(head) - len(tail)) + tail


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "extra,success", [(0, True), (1, None)], ids=["exact-budget", "one-over"]
)
async def test_check_status_reads_a_body_of_exactly_the_budget(extra, success):
    server = _streamed(_finished_body(status_reader.READ_LIMIT + extra))
    async with server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            status = await c.check_status("req-1", endpoint="convert")

    assert status.done
    assert status.success is success


@pytest.mark.asyncio
async def test_check_status_invalid_json_raises_with_the_request_handle():
    server = _streamed(b"<html>Bad gateway</html>")
    async with server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(
                DatalabResponseError, match="Invalid status response"
            ) as info:
                await c.check_status("req-1", endpoint="convert")

    assert "\n" not in str(info.value)

    assert info.value.request_id == "req-1"
    assert info.value.check_url == f"{url}/api/v1/convert/req-1"
    assert not info.value.retryable


@pytest.mark.asyncio
async def test_check_status_raises_with_the_request_handle_when_it_failed():
    failed = {"status": "failed", "success": False, "error": "bad document"}
    async with _server([failed]) as (url, _):
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(DatalabProcessingError, match="bad document") as info:
                await c.check_status("req-1", endpoint="extract")

    assert info.value.request_id == "req-1"
    assert info.value.check_url == f"{url}/api/v1/extract/req-1"
    # A status code tells it apart from a dropped connection.
    assert info.value.status_code == 200
    assert not info.value.retryable


@pytest.mark.asyncio
async def test_check_status_does_not_retry_the_status_request():
    gets = []

    async def unavailable(request):
        gets.append(request.path)
        return web.json_response({"detail": "down"}, status=503)

    app = web.Application()
    app.router.add_get("/api/v1/{route}/{request_id}", unavailable)
    async with TestServer(app) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(DatalabServerError) as info:
                await c.check_status("req-1", endpoint="convert")

    assert gets == ["/api/v1/convert/req-1"]
    assert info.value.request_id == "req-1"
    assert info.value.check_url == f"{url}/api/v1/convert/req-1"
    assert info.value.retryable


@pytest.mark.asyncio
async def test_check_status_reports_a_finished_unsuccessful_request():
    body = {"status": "complete", "success": False, "error": "no pages"}
    async with _server([body]) as (url, _):
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            status = await c.check_status("req-1", endpoint="convert")

    assert status.done
    assert (status.success, status.error) == (False, "no pages")


@pytest.mark.asyncio
async def test_rejected_submission_raises_without_a_request_id():
    rejected = {"success": False, "error": "bad options"}
    async with _server(submit_body=rejected) as (url, _):
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(DatalabAPIError, match="bad options") as info:
                await c.submit_convert(file_url=_URL)

    assert info.value.request_id is None
    # It has no status code, but it is not a connection error.
    assert not info.value.retryable


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method,kwargs,match",
    [
        ("submit_extract", {"file_url": _URL}, "page_schema or schema_id"),
        (
            "submit_extract",
            {"options": ExtractOptions(page_schema="{}")},
            "file_path/file_url or options.checkpoint_id",
        ),
        ("submit_segment", {"file_url": _URL}, "segmentation_schema"),
        ("submit_agent", {"file_url": _URL}, "processor"),
        ("submit_fill", {"file_url": _URL}, "field_data"),
        ("submit_convert", {}, "file_path or file_url"),
    ],
)
async def test_submit_validates_like_the_blocking_method(method, kwargs, match):
    async with AsyncDatalabClient(api_key="k") as c:
        with patch.object(c, "_submit_with_retry", new_callable=AsyncMock) as post:
            with pytest.raises(DatalabValidationError, match=match):
                await getattr(c, method)(**kwargs)
    post.assert_not_awaited()


@pytest.mark.asyncio
async def test_check_status_rejects_an_unknown_endpoint():
    async with AsyncDatalabClient(api_key="k") as c:
        with pytest.raises(DatalabValidationError, match="check_status()"):
            await c.check_status("req-1", endpoint="pipelines")


def test_submitted_request_is_plain_data():
    submitted = SubmittedRequest(request_id="r", check_url="https://x/api/v1/x/r")
    assert SubmittedRequest(**dataclasses.asdict(submitted)) == submitted


def test_sync_client_submits_and_checks(monkeypatch):
    client = DatalabClient(api_key="k", base_url="https://api.invalid")
    inner = client._async_client
    monkeypatch.setattr(
        inner,
        "_submit_with_retry",
        AsyncMock(
            return_value={
                "success": True,
                "request_id": "req-1",
                "request_check_url": "https://api.invalid/api/v1/marker/req-1",
            }
        ),
    )
    monkeypatch.setattr(
        inner,
        "_get_status_fields",
        AsyncMock(
            side_effect=[
                SimpleNamespace(
                    status="processing",
                    success=True,
                    error=None,
                    progress_percent=10,
                    truncated=False,
                ),
                SimpleNamespace(
                    status="complete",
                    success=True,
                    error=None,
                    progress_percent=100,
                    truncated=False,
                ),
            ]
        ),
    )

    submitted = client.submit_convert(file_url=_URL)
    first = client.check_status(submitted.check_url)
    second = client.check_status(submitted.check_url)

    assert submitted.check_url == "https://api.invalid/api/v1/marker/req-1"
    assert (first.done, first.progress_percent) == (False, 10)
    assert (second.done, second.success) == (True, True)


@pytest.mark.asyncio
async def test_submit_takes_the_request_id_from_the_check_url_when_missing():
    async with AsyncDatalabClient(api_key="k") as c:
        with patch.object(c, "_submit_with_retry", new_callable=AsyncMock) as post:
            post.return_value = {
                "success": True,
                "request_check_url": "https://api.invalid/api/v1/marker/req-9",
            }
            submitted = await c.submit_convert(file_url=_URL)

    assert submitted.request_id == "req-9"


_EXPIRED = {"status": "expired", "success": False, "error": "The request expired."}


@pytest.mark.asyncio
async def test_an_expired_request_raises_a_processing_error():
    """The on-prem server reports an expired request this way."""
    async with _server([_EXPIRED]) as (url, _):
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(DatalabProcessingError, match="expired") as checked:
                await c.check_status("req-1", endpoint="convert")
            with pytest.raises(DatalabProcessingError, match="expired") as waited:
                await c.convert(file_url=_URL, poll_interval=0)

    assert checked.value.status_code == 200
    assert waited.value.request_id == "req-1"


@pytest.mark.asyncio
async def test_a_status_body_without_status_raises_a_response_error():
    server = _streamed(b'{"progress_percent": 10}')
    async with server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(DatalabResponseError, match="no status") as info:
                await c.check_status("req-1", endpoint="convert")

    assert info.value.status_code == 200


@pytest.mark.asyncio
async def test_a_dropped_connection_is_retryable():
    async def dropped(request):
        request.transport.close()
        return web.Response()

    app = web.Application()
    app.router.add_get("/api/v1/{route}/{request_id}", dropped)
    async with TestServer(app) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(DatalabAPIError, match="Request failed") as info:
                await c.check_status("req-1", endpoint="convert")

    assert info.value.status_code is None
    assert info.value.retryable
    assert info.value.request_id == "req-1"


@pytest.mark.parametrize(
    "error,retryable",
    [
        (DatalabTimeoutError("timed out"), True),
        (DatalabTransferTimeoutError("download timed out"), False),
        # Calling the processing method again would submit the document again.
        (DatalabPollingTimeoutError("still running"), False),
        (DatalabAPIError("dropped", connection_error=True), True),
        (DatalabAPIError("sign-in failed"), False),
        (DatalabAPIError("timeout", 408), True),
        (DatalabRateLimitError("slow down", 429), True),
        (DatalabServerError("down", 503), True),
        (DatalabNotFoundError("expired", 404), False),
        (DatalabAPIError("bad request", 400), False),
        (DatalabProcessingError("failed", 200), False),
        (DatalabProcessingError("failed"), False),
        (DatalabResponseError("unreadable", 200), False),
        (DatalabValidationError("bad argument"), False),
        (DatalabError("other"), False),
    ],
)
def test_retryable_says_whether_to_check_again(error, retryable):
    assert error.retryable is retryable


@pytest.mark.asyncio
async def test_check_status_reports_an_empty_error_as_none():
    async with _server([{**_DONE, "error": ""}]) as (url, _):
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            status = await c.check_status("req-1", endpoint="convert")

    assert (status.success, status.error) == (True, None)


def _api(post=None, get=None):
    app = web.Application()
    if post:
        app.router.add_post("/api/v1/{route}", post)
    if get:
        app.router.add_get("/api/v1/{route}/{request_id}", get)
    return TestServer(app)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,error,retryable",
    [
        # The API may have accepted the request: sending it again could
        # charge for it twice.
        (500, DatalabServerError, False),
        (504, DatalabServerError, False),
        # The API did not accept the request.
        (503, DatalabServerError, True),
        (429, DatalabRateLimitError, True),
    ],
)
async def test_a_submission_is_retryable_only_when_the_api_did_not_accept_it(
    monkeypatch, status, error, retryable
):
    monkeypatch.setattr(
        AsyncDatalabClient._submit_with_retry.retry, "wait", lambda _: 0
    )

    async def refuse(request):
        await request.read()
        return web.json_response({"detail": "no"}, status=status)

    async with _api(post=refuse) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(error) as info:
                await c.submit_convert(file_url=_URL)

    assert info.value.retryable is retryable


@pytest.mark.asyncio
async def test_a_submission_that_times_out_is_not_retryable():
    async def slow(request):
        await request.read()
        await asyncio.sleep(5)
        return web.json_response({})

    async with _api(post=slow) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(
            api_key="local-test-only", base_url=url, timeout=0.2
        ) as c:
            with pytest.raises(DatalabTimeoutError) as info:
                await c.submit_convert(file_url=_URL)

    assert not info.value.retryable


@pytest.mark.asyncio
async def test_a_redirect_to_another_scheme_is_not_retryable():
    async def redirect(request):
        raise web.HTTPFound("ftp://example.invalid/status")

    async with _api(get=redirect) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(DatalabAPIError) as info:
                await c.check_status("req-1", endpoint="convert")

    assert info.value.status_code is None
    assert not info.value.retryable
    assert "NonHttpUrlRedirectClientError: ftp://example.invalid/status" in str(
        info.value
    )


_QUOTA = {"detail": "Page rate limit exceeded. Your team has 500 pages in flight."}


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [False, True])
async def test_a_request_rejected_for_page_quota_is_a_processing_error(
    tmp_path, stream
):
    """The poll of a request that the worker rejected for the team's page
    quota answers HTTP 429. The request has failed: checking it again or
    retrying the poll does not help."""
    gets = []

    async def submit(request):
        await request.read()
        return web.json_response(
            {
                "success": True,
                "request_id": "req-1",
                "request_check_url": "/api/v1/convert/req-1",
            }
        )

    async def quota(request):
        gets.append(request.path)
        return web.json_response(_QUOTA, status=429, headers={"Retry-After": "7"})

    async with _api(post=submit, get=quota) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(
                DatalabProcessingError, match="Page rate limit"
            ) as checked:
                await c.check_status("req-1", endpoint="convert")
            with pytest.raises(DatalabProcessingError, match="Page rate limit"):
                await c.convert(
                    file_url=_URL,
                    poll_interval=0,
                    stream_response_to=tmp_path / "out.json" if stream else None,
                )

    assert checked.value.status_code == 429
    assert not checked.value.retryable
    assert getattr(checked.value, "retry_after", None) is None
    # One check, then one poll: the SDK does not retry it as a rate limit.
    assert len(gets) == 2


@pytest.mark.asyncio
async def test_a_status_check_rate_limit_is_still_retryable():
    async def limited(request):
        return web.json_response({"detail": "Rate limit exceeded"}, status=429)

    async with _api(get=limited) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(api_key="local-test-only", base_url=url) as c:
            with pytest.raises(DatalabRateLimitError) as info:
                await c.check_status("req-1", endpoint="convert")

    assert info.value.retryable
