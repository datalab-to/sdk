"""
Datalab API client - async core with sync wrapper
"""

import asyncio
import contextlib
import dataclasses
import decimal
import inspect
import json as jsonlib
import mimetypes
import os
import shutil
import tempfile
import warnings
from urllib.parse import urlsplit

import aiohttp
import ijson
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
    wait_random,
)
from pathlib import Path
from typing import Union, Optional, Dict, Any, Callable, Awaitable

from datalab_sdk import _status
from datalab_sdk.auth import resolve_api_key
from datalab_sdk.exceptions import (
    DatalabAPIError,
    DatalabError,
    DatalabPollingTimeoutError,
    DatalabProcessingError,
    DatalabResponseError,
    DatalabTimeoutError,
    DatalabTransferTimeoutError,
    DatalabFileError,
    DatalabValidationError,
    _retryable_status,
    api_error_for_status,
)
from datalab_sdk.mimetypes import MIMETYPE_MAP
from datalab_sdk.models import (
    ConversionResult,
    CreateDocumentResult,
    FileResult,
    OCRResult,
    ProcessingOptions,
    ConvertOptions,
    ExtractOptions,
    SegmentOptions,
    CustomProcessorOptions,
    TrackChangesOptions,
    OCROptions,
    RedactOptions,
    RedactResult,
    FormFillingOptions,
    FormFillingResult,
    FormFieldsOptions,
    FormFieldsResult,
    AgentOptions,
    AgentResult,
    UploadedFileMetadata,
    ExtractionSchema,
    ExtractionSchemaSuggestions,
    PipelineProcessor,
    PipelineConfig,
    PipelineVersion,
    PipelineExecution,
    PipelineExecutionOutput,
    PipelineExecutionStepResult,
    CustomProcessor,
    CustomProcessorVersion,
    Comparison,
    ComparisonDifference,
    ComparisonDifferences,
    ComparisonDocumentResult,
    ComparisonField,
    ComparisonFile,
    ComparisonList,
    ComparisonVariant,
    ComparisonVariantResult,
    RequestStatus,
    SubmittedRequest,
)
from datalab_sdk.settings import settings


ProgressCallback = Callable[[int], Optional[Awaitable[None]]]


class _ProgressReporter:
    """Deliver increasing, valid percentages within one polling operation."""

    def __init__(self, callback: Optional[ProgressCallback]):
        self.callback = callback
        self.last = -1

    async def report(self, percent: Any, *, complete: bool = False) -> None:
        if complete:
            percent = 100
        if type(percent) is not int or not 0 <= percent <= (100 if complete else 99):
            return
        if self.callback is None or percent <= self.last:
            return
        self.last = percent
        result = self.callback(percent)
        if inspect.isawaitable(result):
            await result


# HTTP status codes that a POST submission can safely retry. The API sends
# 429 for rate limits and 503 when it cannot queue the job ("please retry").
# Pipeline execution statuses that end polling. ``needs_review``: the output is
# ready, but a blocking Check failed or the Request hit its cost limit.
_OUTPUT_READY_PIPELINE_STATUSES = ("completed", "needs_review")
_TERMINAL_PIPELINE_STATUSES = (
    "completed",
    "completed_with_errors",
    "needs_review",
    "failed",
)

_SUBMIT_RETRY_STATUSES = (429, 503)
# Exponential backoff with jitter: 5, 10, 20... seconds plus up to 1 second,
# at most 120 in all (_wait_retry_after_or_backoff clamps it).
# wait_exponential_jitter's `initial` is deprecated in tenacity 9.2, and its
# replacement isn't in 8.2.3, the oldest tenacity the SDK supports.
_BACKOFF = wait_exponential(multiplier=5, max=120) + wait_random(0, 1)
_MAX_BACKOFF_SECONDS = 120.0
_MAX_RETRY_AFTER_SECONDS = 120.0
# The first FAST_POLL_SECONDS of a result poll check every FAST_POLL_INTERVAL
# seconds, then every poll_interval.
FAST_POLL_INTERVAL = 0.3
FAST_POLL_SECONDS = 8.0
# Hard stop on poll requests, in case the time budget never runs out.
_MAX_POLL_REQUESTS = 100_000


def _wait_retry_after_or_backoff(retry_state) -> float:
    """Wait for the Retry-After header value if the API sent one.

    Otherwise use exponential backoff with jitter.
    """
    exc = retry_state.outcome.exception() if retry_state.outcome else None
    retry_after = getattr(exc, "retry_after", None)
    if retry_after is not None:
        return min(max(retry_after, 0.0), _MAX_RETRY_AFTER_SECONDS)
    return min(_BACKOFF(retry_state), _MAX_BACKOFF_SECONDS)


def _is_retryable_submit_error(e: BaseException) -> bool:
    return (
        isinstance(e, DatalabAPIError)
        and getattr(e, "status_code", None) in _SUBMIT_RETRY_STATUSES
    )


# Seconds to delete the record of a failed upload before giving up.
_UPLOAD_CLEANUP_TIMEOUT = 10


async def _put_file(
    session: aiohttp.ClientSession, upload_url: str, file_path: Path, mime_type: str
) -> None:
    with file_path.open("rb") as file_data:
        async with session.put(
            upload_url, data=file_data, headers={"Content-Type": mime_type}
        ) as upload_response:
            upload_response.raise_for_status()


def _is_retryable_upload_error(e: Exception) -> bool:
    """Whether uploading the file again may succeed. Nothing has been
    submitted, so a dropped connection, HTTP 408 or 429, or a 5xx from storage
    are safe to retry. The client's timeout limits the whole upload, so a file
    that did not finish within it would time out again, like a result
    download (DatalabTransferTimeoutError). A local file that cannot be read
    and other HTTP errors are not retryable either."""
    if isinstance(e, aiohttp.ClientResponseError):
        return _retryable_status(e.status)
    if isinstance(e, aiohttp.ClientError):
        return _is_transient(e)
    return False


def _is_transient(e: aiohttp.ClientError) -> bool:
    """Whether a transport error may pass: a dropped or refused connection,
    or a body cut off. A bad URL, a bad redirect, or a TLS or certificate
    failure happens again on every attempt."""
    return isinstance(
        e, (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError)
    ) and not isinstance(e, (aiohttp.ClientSSLError, aiohttp.ServerFingerprintMismatch))


def _describe(e: aiohttp.ClientError) -> str:
    """Name the error type: some aiohttp errors, such as a redirect to
    another URL scheme, carry only a URL."""
    text = str(e)
    return f"{type(e).__name__}: {text}" if text else type(e).__name__


def _as_sent(e: DatalabError) -> DatalabError:
    """Mark an error from a call that sends something. Only a 429 or 503
    says the API did not accept it; after any other error, sending it again
    could make a second, charged request."""
    e._retryable = (
        isinstance(e, DatalabAPIError) and e.status_code in _SUBMIT_RETRY_STATUSES
    )
    return e


_PAGE_QUOTA_PREFIX = "Page rate limit exceeded"


def _page_quota_failure(e: DatalabAPIError) -> DatalabAPIError:
    """A poll answers HTTP 429 for a request that the worker rejected for the
    team's page quota. The request has failed, so checking it again does not
    help: raise it as a DatalabProcessingError."""
    if e.status_code == 429 and str(e).startswith(_PAGE_QUOTA_PREFIX):
        # No retry_after: waiting does not help a failed request.
        return DatalabProcessingError(
            f"Processing failed: {e}", e.status_code, e.response_data
        )
    return e


def _is_retryable_poll_error(e: BaseException) -> bool:
    # The same rule that DatalabError.retryable gives callers of check_status().
    return isinstance(e, DatalabError) and e.retryable


# Polls are GETs, so a transient failure can be retried without submitting
# the request again. A transfer timeout is not retried: the timeout limits
# the whole request, so a result too large to transfer within it would time
# out again on every attempt.
_poll_retry = retry(
    retry=retry_if_exception(_is_retryable_poll_error),
    stop=stop_after_attempt(10),
    wait=_wait_retry_after_or_backoff,
    reraise=True,
)


@contextlib.contextmanager
def _request_handle(request_id: Optional[str], check_url: Optional[str] = None):
    """Attach an accepted request to a DatalabError raised inside the block,
    so the caller can resume it instead of submitting again."""
    try:
        yield
    except DatalabError as e:
        if e.request_id is None:
            e.request_id = request_id
        if e.check_url is None:
            e.check_url = check_url
        raise


# Top-level fields of a poll response that a streamed call returns on
# FileResult. A signed result_url download does not contain them.
_FILE_RESULT_FIELDS = (
    "request_id",
    "page_count",
    "parse_quality_score",
    "versions",
    "runtime",
    "cost_breakdown",
)


def _error_message_from_body(error_data: Any, fallback: str) -> str:
    """Make a readable message from an API error body.

    FastAPI sends the message in "detail". A 422 validation error sends a
    list of {"loc", "msg"} objects. Some endpoints use "error".
    """
    if not isinstance(error_data, dict):
        return fallback
    detail = error_data.get("detail") or error_data.get("error")
    if isinstance(detail, str) and detail:
        return detail
    if isinstance(detail, list) and detail:
        parts = []
        for item in detail:
            if isinstance(item, dict) and "msg" in item:
                loc = ".".join(str(x) for x in item.get("loc", []) if x != "body")
                parts.append(f"{loc}: {item['msg']}" if loc else str(item["msg"]))
            else:
                parts.append(str(item))
        return "; ".join(parts)
    if detail:
        return str(detail)
    return fallback


def _parse_retry_after(value: Optional[str]) -> Optional[float]:
    if not value:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def _api_error_from_body(
    status: int, body: bytes, reason: Optional[str], retry_after: Optional[str]
) -> DatalabAPIError:
    try:
        error_data = jsonlib.loads(body) if body else None
    except (ValueError, UnicodeDecodeError):
        error_data = None
    fallback = f"HTTP {status}" + (f" {reason}" if reason else "")
    error = api_error_for_status(
        _error_message_from_body(error_data, fallback), status, error_data
    )
    error.retry_after = _parse_retry_after(retry_after)
    return error


async def _read_json(response: aiohttp.ClientResponse) -> Any:
    """The JSON body of a successful response, or None for an empty body.

    A body that is not JSON, such as a proxy's or a sign-in page's HTML,
    raises DatalabResponseError instead of a bare JSONDecodeError.
    """
    try:
        return await response.json(content_type=None)
    except ValueError as e:
        raise _not_json_error(response) from e


def _not_json_error(response: aiohttp.ClientResponse) -> DatalabResponseError:
    content_type = response.headers.get("Content-Type") or "no content type"
    return DatalabResponseError(
        f"Expected JSON from {response.url.host}, got {content_type} "
        f"(HTTP {response.status}). A proxy, firewall or sign-in page may be "
        "between you and the Datalab API.",
        response.status,
    )


def _warn_custom_processor_management(name: str) -> None:
    """The /api/v1/custom_processors management routes are deprecated, and their sunset date has passed."""
    warnings.warn(
        f"{name}() uses the deprecated /api/v1/custom_processors routes, whose sunset "
        "date (2026-10-31) has passed; they can stop responding without further notice. "
        "Run processors with run_agent(). This method will be removed in a future version.",
        DeprecationWarning,
        stacklevel=3,
    )


def _warn_eval_renamed(old: str, new: str) -> None:
    """Evals became Comparisons in 0.11.0. The 0.10.0 eval methods still work."""
    warnings.warn(
        f"{old}() is deprecated. Use {new}() instead. "
        "This method will be removed in a future version.",
        DeprecationWarning,
        stacklevel=3,
    )


def _floats(value: Any) -> Any:
    """Turn the Decimals that ijson returns for fractions into floats."""
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, dict):
        return {k: _floats(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_floats(v) for v in value]
    return value


async def _read_error_body(resp: aiohttp.ClientResponse) -> bytes:
    """Read an error body, or return b"" if it fails.

    The status is already known, so a cut-off or stalled error body must not
    change whether the error is retried.
    """
    try:
        return await resp.read()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return b""


class _StreamedPollFields:
    """Reads the top-level fields of a streamed poll response from ijson events.

    Only the small fields are kept; the output itself stays on disk.
    """

    def __init__(self):
        self.status = None
        self.success = None
        self.error = None
        self.result_url = None
        self.progress_percent = None
        self.fields: Dict[str, Any] = {}
        self._builder = None
        self._builder_key = None

    def feed(self, events) -> None:
        for prefix, event, value in events:
            if self._builder is not None:
                # Build an object or array field, such as cost_breakdown,
                # until its closing event.
                self._builder.event(event, value)
                if prefix == self._builder_key and event in ("end_map", "end_array"):
                    self.fields[self._builder_key] = _floats(self._builder.value)
                    self._builder = None
            elif prefix in _FILE_RESULT_FIELDS:
                if event in ("start_map", "start_array"):
                    self._builder = ijson.ObjectBuilder()
                    self._builder.event(event, value)
                    self._builder_key = prefix
                else:
                    self.fields[prefix] = _floats(value)
            elif prefix == "status" and event == "string":
                self.status = value
            elif prefix == "success" and event == "boolean":
                self.success = value
            elif prefix == "error" and event in ("string", "null"):
                self.error = value
            elif prefix == "result_url" and event == "string":
                self.result_url = value
            elif prefix == "progress_percent" and event == "number":
                self.progress_percent = value


def _save_to(result: Any, save_output: Union[str, Path]) -> None:
    output_path = Path(save_output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    result.save_output(output_path)


def _save_successful(result: Any, save_output: Optional[Union[str, Path]]) -> None:
    if save_output and result.success:
        _save_to(result, save_output)


def _save_successful_document(
    result: Any, save_output: Optional[Union[str, Path]]
) -> None:
    if save_output and result.success and result.output_base64:
        _save_to(result, save_output)


def _save_redacted_document(
    result: RedactResult, save_output: Optional[Union[str, Path]]
) -> None:
    # A redacted PDF is saved even when verification failed; see redact().
    if save_output and result.output_base64:
        _save_to(result, save_output)


@dataclasses.dataclass(frozen=True)
class _ResultPolicy:
    """How one endpoint's poll response becomes its result. The processing
    methods and get_result() share it through AsyncDatalabClient._finish()."""

    build: Callable[..., Any]
    save: Callable[[Any, Optional[Union[str, Path]]], None]
    result_transform: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None
    streamable: bool = True


def _user_agent(suffix: Optional[str]) -> str:
    base = f"datalab-python-sdk/{settings.VERSION}"
    if suffix is None:
        return base
    if (
        not isinstance(suffix, str)
        or not suffix.strip()
        or any(not 32 <= ord(c) < 127 for c in suffix)
    ):
        raise DatalabValidationError(
            "user_agent_suffix must be printable ASCII on one line, "
            "for example 'my-app/1.2.0'."
        )
    return f"{base} {suffix.strip()}"


class AsyncDatalabClient:
    """Asynchronous client for Datalab API"""

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str = settings.DATALAB_HOST,
        timeout: int = 300,
        *,
        user_agent_suffix: Optional[str] = None,
    ):
        """
        Initialize the async Datalab client

        Args:
            api_key: Your Datalab API key. Defaults to DATALAB_API_KEY, then to
                the key saved by `datalab login` when base_url is the host it
                was saved for.
            base_url: Base URL for the API (default: https://www.datalab.to)
            timeout: Default timeout for requests in seconds
            user_agent_suffix: Identifies an integration built on the SDK,
                such as "my-app/1.2.0". Requests send the User-Agent
                "datalab-python-sdk/<version> <suffix>".
        """
        self.base_url = base_url.rstrip("/")
        self.api_key = resolve_api_key(api_key, self.base_url)
        self.timeout = timeout
        self._user_agent = _user_agent(user_agent_suffix)
        self._session = None

    async def __aenter__(self):
        """Async context manager entry"""
        await self._ensure_session()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit"""
        await self.close()

    async def _ensure_session(self):
        """Ensure aiohttp session is created"""
        if self._session is None:
            timeout = aiohttp.ClientTimeout(total=self.timeout)
            self._session = aiohttp.ClientSession(
                timeout=timeout,
                headers={
                    "X-Api-Key": self.api_key,
                    "User-Agent": self._user_agent,
                },
            )

    async def close(self):
        """Close the aiohttp session"""
        if self._session:
            await self._session.close()
            self._session = None

    async def _make_request(
        self, method: str, endpoint: str, **kwargs
    ) -> Dict[str, Any]:
        """Make an async request to the API"""
        await self._ensure_session()

        url = endpoint
        if not endpoint.startswith("http"):
            url = f"{self.base_url}/{endpoint.lstrip('/')}"

        try:
            return await self._request_json(method, url, **kwargs)
        except DatalabError as e:
            if method != "GET":
                raise _as_sent(e)
            raise

    async def _request_json(self, method: str, url: str, **kwargs) -> Dict[str, Any]:
        try:
            async with self._session.request(method, url, **kwargs) as response:
                if response.status >= 400:
                    # Read the body before the response is released, so the
                    # API error message is not lost.
                    raise _api_error_from_body(
                        response.status,
                        await response.read(),
                        response.reason,
                        response.headers.get("Retry-After"),
                    )
                return await _read_json(response)
        except asyncio.TimeoutError:
            raise DatalabTimeoutError(f"Request timed out after {self.timeout} seconds")
        except aiohttp.ClientError as e:
            raise DatalabAPIError(
                f"Request failed: {_describe(e)}", connection_error=_is_transient(e)
            )

    @retry(
        retry=retry_if_exception(_is_retryable_submit_error),
        stop=stop_after_attempt(10),
        wait=_wait_retry_after_or_backoff,
        reraise=True,
    )
    async def _submit_with_retry(
        self, endpoint: str, data=None, json=None
    ) -> Dict[str, Any]:
        """POST submission with retry for rate limits (429) and 503"""
        kwargs = {}
        if data is not None:
            kwargs["data"] = data
        if json is not None:
            kwargs["json"] = json
        return await self._make_request("POST", endpoint, **kwargs)

    async def _poll_result(
        self,
        check_url: str,
        max_polls: int = 300,
        poll_interval: int = 1,
        stream_response_to: Optional[Path] = None,
        on_progress: Optional[ProgressCallback] = None,
        result_transform: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None,
    ) -> Union[Dict[str, Any], FileResult]:
        """Poll for result completion"""
        full_url = (
            check_url
            if check_url.startswith("http")
            else f"{self.base_url}/{check_url.lstrip('/')}"
        )

        progress = _ProgressReporter(on_progress)
        # Most single-page results are ready within a few seconds, so the first
        # FAST_POLL_SECONDS poll every FAST_POLL_INTERVAL. After that the loop
        # polls every poll_interval. The budget is unchanged: the sleeps add up
        # to max_polls * poll_interval seconds, as in the plain loop. A caller
        # that asks for a poll_interval above 1 second gets no fast phase.
        loop = asyncio.get_running_loop()
        fast_until = loop.time() + FAST_POLL_SECONDS if 0 < poll_interval <= 1 else 0.0
        budget = max_polls * poll_interval
        slept = 0.0
        status = percent = None
        for i in range(max_polls if poll_interval <= 0 else _MAX_POLL_REQUESTS):
            if stream_response_to:
                result = await self._poll_get_streaming(full_url, stream_response_to)
                status, success, error = result.status, result.success, result.error
                percent = result.progress_percent
            else:
                data = await self._poll_get_with_retry(full_url)
                status = data.get("status")
                success = data.get("success", True)
                error = data.get("error")
                percent = data.get("progress_percent")

            if status == "complete":
                if not stream_response_to:
                    result = await self._resolve_signed_result(data)
                    if result_transform is not None:
                        result = result_transform(result)
                        success = result.get("success", False)
                        percent = result.get("progress_percent")
                await progress.report(percent, complete=bool(success))
                return result

            await progress.report(percent)

            if not success and status != "processing":
                raise DatalabProcessingError(
                    f"Processing failed: {error or 'Unknown error'}"
                )

            if poll_interval <= 0:
                await asyncio.sleep(poll_interval)
                continue
            if slept >= budget:
                break
            delay = FAST_POLL_INTERVAL if loop.time() < fast_until else poll_interval
            delay = min(delay, budget - slept)
            await asyncio.sleep(delay)
            slept += delay

        raise DatalabPollingTimeoutError(
            f"Polling timed out after {max_polls * poll_interval} seconds. "
            "The request is still running; call get_result() to keep waiting.",
            status=status,
            progress_percent=percent if type(percent) is int else None,
        )

    @_poll_retry
    async def _poll_get_with_retry(self, url: str) -> Dict[str, Any]:
        """GET wrapper for polling with scoped retries for transient failures"""
        try:
            return await self._make_request("GET", url)
        except DatalabAPIError as e:
            raise _page_quota_failure(e)

    def _signed_url_session(self) -> aiohttp.ClientSession:
        """A session without the API key header, for signed storage URLs."""
        return aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=self.timeout),
            headers={"User-Agent": self._user_agent},
        )

    @_poll_retry
    async def _fetch_signed_result(self, url: str) -> Dict[str, Any]:
        """Download a result JSON from a signed result_url"""
        try:
            async with self._signed_url_session() as session:
                async with session.get(url) as resp:
                    if resp.status >= 400:
                        raise _api_error_from_body(
                            resp.status,
                            await _read_error_body(resp),
                            resp.reason,
                            resp.headers.get("Retry-After"),
                        )
                    return await _read_json(resp)
        except asyncio.TimeoutError:
            raise DatalabTransferTimeoutError(
                f"Result download timed out after {self.timeout} seconds"
            )
        except aiohttp.ClientError as e:
            raise DatalabAPIError(
                f"Result download failed: {_describe(e)}",
                connection_error=_is_transient(e),
            )

    async def _download_signed_url_to_file(self, url: str, path: Path) -> None:
        """Stream a signed result_url to a file on disk.

        The bytes are copied without parsing, so the result is never held in
        memory. It runs inside _poll_get_streaming, so a 5xx or connection
        error retries the poll and the download on purpose: each retry gets
        a fresh signed URL.
        """
        try:
            async with self._signed_url_session() as session:
                async with session.get(url) as resp:
                    if resp.status >= 400:
                        raise _api_error_from_body(
                            resp.status,
                            await _read_error_body(resp),
                            resp.reason,
                            resp.headers.get("Retry-After"),
                        )
                    with open(path, "wb") as f:
                        async for chunk in resp.content.iter_any():
                            f.write(chunk)
        except asyncio.TimeoutError:
            # Not retried: the request has finished, and the same download
            # would time out again. Retrying it here also retried the poll,
            # because _poll_get_streaming retries every other timeout.
            raise DatalabTransferTimeoutError(
                f"Result download timed out after {self.timeout} seconds"
            )
        except aiohttp.ClientError as e:
            raise DatalabAPIError(
                f"Result download failed: {_describe(e)}",
                connection_error=_is_transient(e),
            )

    async def _resolve_signed_result(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Merge the full result when the API returns a signed result_url.

        For some requests (for example a request with a non-default
        processing_location), the API returns status "complete" with a
        signed result_url and no output. This method downloads the result
        and merges it with the fields of the API response. A field that the
        API response sets takes priority over the downloaded value.
        """
        result_url = data.get("result_url")
        if not result_url:
            return data
        downloaded = await self._fetch_signed_result(result_url)
        if not isinstance(downloaded, dict):
            return data
        merged = dict(downloaded)
        merged.update({k: v for k, v in data.items() if v is not None})
        return merged

    @_poll_retry
    async def _poll_get_streaming(
        self, url: str, stream_response_to: Path
    ) -> FileResult:
        """GET with streaming to disk. Extracts status/success/error via ijson."""
        await self._ensure_session()

        fd = None
        tmp_path = None
        try:
            fd, tmp_path = tempfile.mkstemp()

            try:
                resp = await self._session.get(url)
            except asyncio.TimeoutError:
                raise DatalabTimeoutError(
                    f"Request timed out after {self.timeout} seconds"
                )
            except aiohttp.ClientError as e:
                raise DatalabAPIError(
                    f"Request failed: {_describe(e)}", connection_error=_is_transient(e)
                )

            try:
                if resp.status >= 400:
                    raise _page_quota_failure(
                        _api_error_from_body(
                            resp.status,
                            await _read_error_body(resp),
                            resp.reason,
                            resp.headers.get("Retry-After"),
                        )
                    )

                # Push each chunk to ijson from this task. ijson.parse_async
                # reads in another task, which turns an aiohttp timeout into
                # a CancelledError.
                poll = _StreamedPollFields()
                events = ijson.sendable_list()
                parser = ijson.parse_coro(events)
                async for chunk in resp.content.iter_any():
                    os.write(fd, chunk)
                    parser.send(chunk)
                    poll.feed(events)
                    del events[:]
                parser.close()
                poll.feed(events)
            except ijson.JSONError as e:
                raise _not_json_error(resp) from e
            except asyncio.TimeoutError:
                # The API sends status near the start of the body. A finished
                # result that times out would time out again, so it is not
                # retried. Any other body is small, so its timeout is retried
                # like any poll timeout.
                if poll.status == "complete":
                    raise DatalabTransferTimeoutError(
                        f"Result transfer timed out after {self.timeout} seconds"
                    )
                raise DatalabTimeoutError(
                    f"Request timed out after {self.timeout} seconds"
                )
            except aiohttp.ClientError as e:
                # The body can fail after the headers arrive.
                raise DatalabAPIError(
                    f"Request failed: {_describe(e)}", connection_error=_is_transient(e)
                ) from e
            finally:
                resp.release()

            status, success, error = poll.status, poll.success, poll.error
            result_url, progress_percent = poll.result_url, poll.progress_percent
            fields = poll.fields

            if status is None:
                raise DatalabResponseError(
                    "Invalid status response: the response has no status",
                    resp.status,
                )

            if success is None:
                success = True

            # Close fd before moving
            os.close(fd)
            fd = None

            if status == "complete" and result_url:
                # The API sent a signed URL instead of the full result.
                # Stream the full result from that URL into the file. The
                # FileResult fields come from the poll response only.
                await self._download_signed_url_to_file(result_url, Path(tmp_path))

            if status == "complete":
                shutil.move(tmp_path, stream_response_to)
                tmp_path = None
            return FileResult(
                success=success,
                status=status,
                output_path=stream_response_to,
                error=error,
                progress_percent=progress_percent,
                **fields,
            )
        finally:
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            if tmp_path is not None:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass

    def _prepare_file_data(self, file_path: Union[str, Path]) -> tuple:
        """Prepare file data for upload"""
        file_path = Path(file_path)

        if not file_path.exists():
            raise DatalabFileError(f"File not found: {file_path}")

        # Read file content
        file_data = file_path.read_bytes()

        # Check if file is empty
        if not file_data:
            raise DatalabFileError(
                f"File is empty: {file_path}. Please provide a file with content."
            )

        # Determine MIME type
        mime_type, _ = mimetypes.guess_type(str(file_path))
        if not mime_type:
            # Try to detect from extension
            extension = file_path.suffix.lower()
            mime_type = MIMETYPE_MAP.get(extension, "application/octet-stream")

        return file_path.name, file_data, mime_type

    def get_form_params(
        self, file_path=None, file_url=None, options=None, require_file=True
    ):
        form_data = aiohttp.FormData()

        if file_url and file_path:
            raise DatalabValidationError(
                "Either file_path or file_url must be provided, not both."
            )

        # Use either file_url or file upload, not both
        if file_url:
            form_data.add_field("file_url", file_url)
        elif file_path:
            filename, file_data, mime_type = self._prepare_file_data(file_path)
            form_data.add_field(
                "file", file_data, filename=filename, content_type=mime_type
            )
        elif require_file:
            raise DatalabValidationError(
                "Either file_path or file_url must be provided"
            )

        if options:
            for key, value in options.to_form_data().items():
                if isinstance(value, tuple):
                    form_data.add_field(key, str(value[1]))
                else:
                    form_data.add_field(key, str(value))

        return form_data

    @staticmethod
    def _build_conversion_result(
        result_data: Dict[str, Any], default_format: str = "markdown"
    ) -> ConversionResult:
        """Build a ConversionResult from API response data"""
        return ConversionResult(
            success=result_data.get("success", False),
            output_format=result_data.get("output_format", default_format),
            markdown=result_data.get("markdown"),
            html=result_data.get("html"),
            json=result_data.get("json"),
            chunks=result_data.get("chunks"),
            extraction_schema_json=result_data.get("extraction_schema_json"),
            segmentation_results=result_data.get("segmentation_results"),
            images=result_data.get("images"),
            metadata=result_data.get("metadata"),
            error=result_data.get("error"),
            error_in=result_data.get("error_in"),
            page_count=result_data.get("page_count"),
            status=result_data.get("status", "complete"),
            checkpoint_id=result_data.get("checkpoint_id"),
            versions=result_data.get("versions"),
            parse_quality_score=result_data.get("parse_quality_score"),
            runtime=result_data.get("runtime"),
            cost_breakdown=result_data.get("cost_breakdown"),
            request_id=result_data.get("request_id"),
            result_url=result_data.get("result_url"),
            expires_in=result_data.get("expires_in"),
            extraction_score_average=result_data.get("extraction_score_average"),
            extraction_scoring_status=result_data.get("extraction_scoring_status"),
            extraction_mode=result_data.get("extraction_mode"),
            segmentation_schema=result_data.get("segmentation_schema"),
            checkpoint_reused=result_data.get("checkpoint_reused"),
            progress_percent=result_data.get("progress_percent"),
        )

    @staticmethod
    def _build_agent_result(result_data: Dict[str, Any]) -> AgentResult:
        return AgentResult(
            status=result_data.get("status", "complete"),
            success=result_data.get("success"),
            error=result_data.get("error"),
            output_shape=result_data.get("output_shape"),
            finished=result_data.get("finished"),
            turns=result_data.get("turns"),
            markdown=result_data.get("markdown"),
            html=result_data.get("html"),
            json=result_data.get("json"),
            chunks=result_data.get("chunks"),
            extraction_schema_json=result_data.get("extraction_schema_json"),
            segments=result_data.get("segments"),
            metadata=result_data.get("metadata"),
            verdict=result_data.get("verdict"),
            jats_xml=result_data.get("jats_xml"),
            accessible_pdf=result_data.get("accessible_pdf"),
            images=result_data.get("images"),
            verifier_metrics=result_data.get("verifier_metrics"),
            page_count=result_data.get("page_count"),
            cost_breakdown=result_data.get("cost_breakdown"),
            parse_quality_score=result_data.get("parse_quality_score"),
            runtime=result_data.get("runtime"),
            versions=result_data.get("versions"),
            request_id=result_data.get("request_id"),
            result_url=result_data.get("result_url"),
            expires_in=result_data.get("expires_in"),
            progress_percent=result_data.get("progress_percent"),
        )

    @staticmethod
    def _build_create_document_result(
        result_data: Dict[str, Any],
    ) -> CreateDocumentResult:
        return CreateDocumentResult(
            status=result_data.get("status", "complete"),
            success=result_data.get("success"),
            error=result_data.get("error"),
            output_format=result_data.get("output_format"),
            output_base64=result_data.get("output_base64"),
            runtime=result_data.get("runtime"),
            page_count=result_data.get("page_count"),
            cost_breakdown=result_data.get("cost_breakdown"),
            versions=result_data.get("versions"),
            request_id=result_data.get("request_id"),
            result_url=result_data.get("result_url"),
            expires_in=result_data.get("expires_in"),
            progress_percent=result_data.get("progress_percent"),
        )

    @staticmethod
    def _build_ocr_result(result_data: Dict[str, Any]) -> OCRResult:
        return OCRResult(
            success=result_data.get("success", False),
            pages=result_data.get("pages", []),
            error=result_data.get("error"),
            page_count=result_data.get("page_count"),
            status=result_data.get("status", "complete"),
            versions=result_data.get("versions"),
            cost_breakdown=result_data.get("cost_breakdown"),
            request_id=result_data.get("request_id"),
            progress_percent=result_data.get("progress_percent"),
        )

    @staticmethod
    def _build_form_filling_result(result_data: Dict[str, Any]) -> FormFillingResult:
        return FormFillingResult(
            status=result_data.get("status", "complete"),
            success=result_data.get("success"),
            error=result_data.get("error"),
            error_in=result_data.get("error_in"),
            output_format=result_data.get("output_format"),
            output_base64=result_data.get("output_base64"),
            fields_filled=result_data.get("fields_filled"),
            fields_not_found=result_data.get("fields_not_found"),
            runtime=result_data.get("runtime"),
            page_count=result_data.get("page_count"),
            cost_breakdown=result_data.get("cost_breakdown"),
            versions=result_data.get("versions"),
            request_id=result_data.get("request_id"),
            result_url=result_data.get("result_url"),
            expires_in=result_data.get("expires_in"),
            progress_percent=result_data.get("progress_percent"),
        )

    @staticmethod
    def _build_form_fields_result(result_data: Dict[str, Any]) -> FormFieldsResult:
        return FormFieldsResult(
            status=result_data.get("status", "complete"),
            success=result_data.get("success"),
            error=result_data.get("error"),
            pages=result_data.get("pages"),
            json=result_data.get("json"),
            text_error=result_data.get("text_error"),
            page_count=result_data.get("page_count"),
            cost_breakdown=result_data.get("cost_breakdown"),
            runtime=result_data.get("runtime"),
            versions=result_data.get("versions"),
            request_id=result_data.get("request_id"),
            result_url=result_data.get("result_url"),
            expires_in=result_data.get("expires_in"),
            progress_percent=result_data.get("progress_percent"),
        )

    @staticmethod
    def _build_redact_result(result_data: Dict[str, Any]) -> RedactResult:
        return RedactResult(
            **{
                key: value
                for key, value in result_data.items()
                if key in RedactResult.__dataclass_fields__
            }
        )

    async def _submit_only(
        self,
        endpoint: str,
        data: Optional[aiohttp.FormData] = None,
        json: Optional[Dict[str, Any]] = None,
    ) -> SubmittedRequest:
        """Submit a request and return it once the API has accepted it."""
        initial_data = await self._submit_with_retry(endpoint, data=data, json=json)
        if not initial_data.get("success"):
            raise DatalabAPIError(
                f"Request failed: {initial_data.get('error', 'Unknown error')}"
            )
        return SubmittedRequest(
            # The API always sends request_id; the check URL ends with it.
            request_id=initial_data.get("request_id")
            or urlsplit(initial_data["request_check_url"])
            .path.rstrip("/")
            .rsplit("/", 1)[-1],
            check_url=initial_data["request_check_url"],
            checkpoint_reused=initial_data.get("checkpoint_reused"),
        )

    async def _submit_and_poll(
        self,
        endpoint: str,
        data: Optional[aiohttp.FormData] = None,
        json: Optional[Dict[str, Any]] = None,
        **wait_kwargs,
    ) -> Union[Dict[str, Any], FileResult]:
        """Submit a request and poll for the result, for the endpoints that
        have no submit_* method."""
        return await self._wait(
            await self._submit_only(endpoint, data=data, json=json), **wait_kwargs
        )

    async def _wait(
        self,
        submitted: SubmittedRequest,
        max_polls: int = 300,
        poll_interval: int = 1,
        stream_response_to: Optional[Path] = None,
        on_progress: Optional[ProgressCallback] = None,
        result_transform: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None,
    ) -> Union[Dict[str, Any], FileResult]:
        """Poll an accepted request until its result is ready.

        The returned dict also carries the request_id and checkpoint_reused
        from the submission response.
        """
        result = await self._poll_request(
            submitted.check_url,
            submitted.request_id,
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=stream_response_to,
            result_transform=result_transform,
        )
        # Only the submission response says whether a checkpoint was reused.
        if (
            isinstance(result, dict)
            and result.get("checkpoint_reused") is None
            and submitted.checkpoint_reused is not None
        ):
            result = {**result, "checkpoint_reused": submitted.checkpoint_reused}
        return result

    async def _poll_request(
        self,
        check_url: str,
        request_id: Optional[str],
        result_transform: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None,
        **poll_kwargs,
    ) -> Union[Dict[str, Any], FileResult]:
        """Poll a request the API accepted.

        A DatalabError gets the request_id and check_url, so the caller can
        resume with get_result(). The result gets request_id when the poll
        response does not send it.
        """
        if result_transform is not None:
            poll_kwargs["result_transform"] = result_transform
        with _request_handle(request_id, check_url):
            result = await self._poll_result(check_url, **poll_kwargs)
        if request_id is None:
            return result
        if isinstance(result, FileResult):
            if result.request_id is None:
                result = dataclasses.replace(result, request_id=request_id)
        elif result.get("request_id") is None:
            result = {**result, "request_id": request_id}
        return result

    def _finish(
        self,
        policy: _ResultPolicy,
        result_data: Union[Dict[str, Any], FileResult],
        save_output: Optional[Union[str, Path]],
        **build_kwargs,
    ) -> Any:
        """Build an endpoint's result from its poll response and save it.

        The processing methods and get_result() share it, so a resumed
        request returns the same result as the method that submitted it.
        """
        if isinstance(result_data, FileResult):
            return result_data
        result = policy.build(result_data, **build_kwargs)
        policy.save(result, save_output)
        return result

    @staticmethod
    def _resolve_stream_path(
        save_output: Optional[Union[str, Path]],
        stream_response_to: Optional[Union[str, Path]],
    ) -> Optional[Path]:
        """Check the output arguments and return the streaming path, if any"""
        if save_output and stream_response_to:
            raise DatalabValidationError(
                "Cannot use both 'save_output' and 'stream_response_to'."
            )
        if not stream_response_to:
            return None
        resolved = Path(stream_response_to)
        if not resolved.parent.is_dir():
            raise DatalabValidationError(f"Directory does not exist: {resolved.parent}")
        return resolved

    @staticmethod
    def _check_file_or_checkpoint(file_path, file_url, checkpoint_id) -> None:
        has_file = file_path is not None or file_url is not None
        has_checkpoint = checkpoint_id is not None
        if not has_file and not has_checkpoint:
            raise DatalabValidationError(
                "Either file_path/file_url or options.checkpoint_id must be provided"
            )
        if has_file and has_checkpoint:
            raise DatalabValidationError(
                "Provide either file_path/file_url or checkpoint_id, not both"
            )

    # Convenient endpoint-specific methods
    async def convert(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[ConvertOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """
        Convert a document to markdown, HTML, JSON, or chunks

        Args:
            file_path: Path to the file to convert
            file_url: URL of the file to convert (http, https, or a
                datalab://file-{id} reference from upload_files())
            options: Processing options for conversion
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        if options is None:
            options = ConvertOptions()

        result_data = await self._wait(
            await self.submit_convert(file_path, file_url, options),
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=resolved_stream_response_to,
        )

        return self._finish(
            _CONVERSION, result_data, save_output, default_format=options.output_format
        )

    async def extract(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[ExtractOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """
        Extract structured data from a document using a JSON schema or saved extraction schema

        Provide a page_schema for inline extraction, or a schema_id to use a saved
        extraction schema. These are mutually exclusive.

        Args:
            file_path: Path to the file to extract from
            file_url: URL of the file to extract from
            options: Extraction options (must include page_schema or schema_id)
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        result_data = await self._wait(
            await self.submit_extract(file_path, file_url, options),
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=resolved_stream_response_to,
        )

        return self._finish(
            _CONVERSION, result_data, save_output, default_format=options.output_format
        )

    async def segment(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[SegmentOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """
        Segment a document into sections using a schema

        Returns page ranges for each identified segment. Provide a file for
        end-to-end processing, or set checkpoint_id in options to skip re-parsing.

        Args:
            file_path: Path to the file to segment
            file_url: URL of the file to segment
            options: Segmentation options (must include segmentation_schema)
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        result_data = await self._wait(
            await self.submit_segment(file_path, file_url, options),
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=resolved_stream_response_to,
        )

        return self._finish(_CONVERSION, result_data, save_output)

    async def run_agent(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[AgentOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[AgentResult, FileResult]:
        """
        Run a published agent processor on a document (open beta; API may change).

        The processor contract sets the prompt, the output shape and the
        schema. A custom processor cp_XXXXX also runs here as
        processor="cp_XXXXX".

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process
            options: Agent options (must include processor)
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        result_data = await self._wait(
            await self.submit_agent(file_path, file_url, options),
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=resolved_stream_response_to,
        )

        return self._finish(_AGENT, result_data, save_output)

    async def run_custom_processor(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[CustomProcessorOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """
        Execute a custom processor on a document

        .. deprecated::
            The API deprecates /custom-processor. Use run_agent() with AgentOptions(processor="cp_XXXXX") instead.

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process
            options: Custom processor options (must include pipeline_id)
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        warnings.warn(
            "run_custom_processor() uses the deprecated /custom-processor endpoint. "
            "Use run_agent() with AgentOptions(processor='cp_XXXXX') instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return await self._run_custom_processor(
            file_path=file_path,
            file_url=file_url,
            options=options,
            save_output=save_output,
            stream_response_to=stream_response_to,
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
        )

    async def _run_custom_processor(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[CustomProcessorOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        if options is None:
            raise DatalabValidationError("options must be provided with pipeline_id")

        result_data = await self._submit_and_poll(
            "/api/v1/custom-processor",
            data=self.get_form_params(
                file_path=file_path, file_url=file_url, options=options
            ),
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=resolved_stream_response_to,
        )

        return self._finish(
            _CONVERSION, result_data, save_output, default_format=options.output_format
        )

    async def run_custom_pipeline(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[CustomProcessorOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """Execute a custom processor on a document

        .. deprecated::
            Use run_agent() with AgentOptions(processor="cp_XXXXX") instead.
        """
        warnings.warn(
            "run_custom_pipeline() and run_custom_processor() are deprecated. "
            "Use run_agent() with AgentOptions(processor='cp_XXXXX') instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return await self._run_custom_processor(
            file_path=file_path,
            file_url=file_url,
            options=options,
            save_output=save_output,
            stream_response_to=stream_response_to,
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
        )

    async def track_changes(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[TrackChangesOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """
        Extract tracked changes and comments from DOCX or PDF documents

        Args:
            file_path: Path to the DOCX or PDF file
            file_url: URL of the DOCX or PDF file
            options: Track changes options
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        if options is None:
            options = TrackChangesOptions()

        result_data = await self._wait(
            await self.submit_track_changes(file_path, file_url, options),
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=resolved_stream_response_to,
        )

        return self._finish(
            _CONVERSION, result_data, save_output, default_format=options.output_format
        )

    async def create_document(
        self,
        markdown: str,
        output_format: str = "docx",
        webhook_url: Optional[str] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        processing_location: Optional[str] = None,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[CreateDocumentResult, FileResult]:
        """
        Create a DOCX document from markdown with track changes support

        The input markdown can contain track changes markup:
        - <ins> tags for insertions
        - <del> tags for deletions
        - <comment> tags for comments

        Args:
            markdown: The markdown content to convert to a document
            output_format: Output format (currently only 'docx')
            webhook_url: Optional webhook URL for completion notification
            save_output: Optional path to save the output file
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
            processing_location: Optional residency region, e.g. "eu"
        """
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        result_data = await self._wait(
            await self.submit_create_document(
                markdown, output_format, webhook_url, processing_location
            ),
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=resolved_stream_response_to,
        )

        return self._finish(_CREATE_DOCUMENT, result_data, save_output)

    async def ocr(
        self,
        file_path: Union[str, Path],
        options: Optional[ProcessingOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[OCRResult, FileResult]:
        """Perform OCR on a document

        .. deprecated::
            The /ocr endpoint is deprecated. Use convert() instead.
        """
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        warnings.warn(
            "The ocr() method is deprecated and will be removed in a future version. "
            "Use convert() instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        if options is None:
            options = OCROptions()

        result_data = await self._submit_and_poll(
            "/api/v1/ocr",
            data=self.get_form_params(file_path=file_path, options=options),
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=resolved_stream_response_to,
        )

        return self._finish(_OCR, result_data, save_output)

    @staticmethod
    def _normalize_redaction_result(data: Dict[str, Any]) -> Dict[str, Any]:
        """Project inline and signed worker results onto the public redaction contract."""
        result = {
            key: value
            for key, value in data.items()
            if key in RedactResult.__dataclass_fields__
        }
        document = (
            data.get("redacted_document")
            if "redacted_document" in data
            else data.get("output_base64")
        )
        result["output_base64"] = document or None
        result["withheld"] = not bool(document)
        if "redacted_document" in data:
            checks = [
                metric
                for metric in (data.get("verifier_metrics") or [])
                if isinstance(metric, dict)
                and metric.get("status") != "pass"
                and metric.get("severity", "blocking") != "advisory"
            ]
        else:
            checks = data.get("failing_checks") or []
        result["failing_checks"] = [
            {"id": check["id"]}
            for check in checks
            if isinstance(check, dict) and isinstance(check.get("id"), str)
        ]
        for field in ("targets_removed", "targets_not_found"):
            if result.get(f"{field}_count") is None and isinstance(
                data.get(field), list
            ):
                result[f"{field}_count"] = len(data[field])
        result["success"] = (
            bool(document)
            and data.get("verdict") == "PASS"
            and not checks
            and data.get("success") is not False
        )
        if result["success"]:
            result["error"] = None
        else:
            result["error"] = (
                "The PDF is available but did not pass all verification checks. Review failing_checks before using it."
                if document
                else "No redacted PDF is available. See failing_checks for verification results."
            )
            if result.get("progress_percent") == 100:
                result["progress_percent"] = None
        return result

    async def redact(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[RedactOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> RedactResult:
        """Redact a PDF or image. Inspect verdict/failing_checks before use.

        A completed request can return success=False and an available PDF.
        save_output saves that PDF too. Completed runs are charged even when
        verification fails. Redaction reviews the whole document.
        """
        result_data = await self._wait(
            await self.submit_redact(file_path, file_url, options),
            max_polls=max_polls,
            poll_interval=poll_interval,
            result_transform=_REDACT.result_transform,
            on_progress=on_progress,
        )
        return self._finish(_REDACT, result_data, save_output)

    async def get_redaction_presets(self) -> Dict[str, Any]:
        """Get built-in redaction preset IDs, labels, and specifications."""
        return await self._make_request("GET", "/api/v1/redact/presets")

    async def fill(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[FormFillingOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[FormFillingResult, FileResult]:
        """
        Fill PDF or image forms with provided field data

        Args:
            file_path: Path to the file to fill
            file_url: URL of the file to fill
            options: Form filling options (must include field_data)
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        result_data = await self._wait(
            await self.submit_fill(file_path, file_url, options),
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=resolved_stream_response_to,
        )

        return self._finish(_FORM_FILLING, result_data, save_output)

    async def form_fields(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[FormFieldsOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[FormFieldsResult, FileResult]:
        """
        Find the fillable fields on each page of a PDF or image

        The API finds blank lines, empty boxes, tick boxes and signature
        blanks, with their printed labels. With options.include_text, it also
        reads the page text and marks each field in that text.

        Args:
            file_path: Path to the PDF or image
            file_url: URL of the PDF or image
            options: Form field options
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        if options is None:
            options = FormFieldsOptions()

        result_data = await self._wait(
            await self.submit_form_fields(file_path, file_url, options),
            max_polls=max_polls,
            poll_interval=poll_interval,
            on_progress=on_progress,
            stream_response_to=resolved_stream_response_to,
        )

        return self._finish(_FORM_FIELDS, result_data, save_output)

    # Submit-only methods. Each one submits the same request as its blocking
    # method and returns a SubmittedRequest without polling, for callers that
    # wait elsewhere, such as a scheduler that checks with check_status().

    async def submit_convert(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[ConvertOptions] = None,
    ) -> SubmittedRequest:
        """
        Submit a convert() request and return without waiting for it

        Takes the same arguments as convert(). Pass the returned
        check_url to check_status(), then to get_result().

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process (http, https, or a
                datalab://file-{id} reference from upload_files())
            options: The same options as convert()
        """
        return await self._submit_only(
            "/api/v1/convert",
            data=self.get_form_params(
                file_path=file_path,
                file_url=file_url,
                options=options if options is not None else ConvertOptions(),
            ),
        )

    async def submit_extract(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[ExtractOptions] = None,
    ) -> SubmittedRequest:
        """
        Submit an extract() request and return without waiting for it

        Takes the same arguments as extract(). Pass the returned
        check_url to check_status(), then to get_result().

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process (http, https, or a
                datalab://file-{id} reference from upload_files())
            options: The same options as extract()
        """
        if options is None:
            raise DatalabValidationError(
                "options must be provided with page_schema or schema_id"
            )

        has_page_schema = bool(options.page_schema)
        has_schema_id = bool(options.schema_id)

        if has_page_schema and has_schema_id:
            raise DatalabValidationError(
                "page_schema and schema_id are mutually exclusive. Provide one or the other."
            )
        if not has_page_schema and not has_schema_id:
            raise DatalabValidationError(
                "Either page_schema or schema_id must be provided in options."
            )
        if options.schema_version is not None and not has_schema_id:
            raise DatalabValidationError(
                "schema_version can only be used with schema_id."
            )

        self._check_file_or_checkpoint(file_path, file_url, options.checkpoint_id)
        data = self.get_form_params(
            file_path=file_path,
            file_url=file_url,
            options=options,
            require_file=False,
        )
        return await self._submit_only("/api/v1/extract", data=data)

    async def submit_segment(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[SegmentOptions] = None,
    ) -> SubmittedRequest:
        """
        Submit a segment() request and return without waiting for it

        Takes the same arguments as segment(). Pass the returned
        check_url to check_status(), then to get_result().

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process (http, https, or a
                datalab://file-{id} reference from upload_files())
            options: The same options as segment()
        """
        if options is None:
            raise DatalabValidationError(
                "options must be provided with segmentation_schema"
            )

        self._check_file_or_checkpoint(file_path, file_url, options.checkpoint_id)
        data = self.get_form_params(
            file_path=file_path,
            file_url=file_url,
            options=options,
            require_file=False,
        )
        return await self._submit_only("/api/v1/segment", data=data)

    async def submit_agent(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[AgentOptions] = None,
    ) -> SubmittedRequest:
        """
        Submit a run_agent() request and return without waiting for it

        Takes the same arguments as run_agent(). Pass the returned
        check_url to check_status(), then to get_result(). Open beta; the API may change.

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process (http, https, or a
                datalab://file-{id} reference from upload_files())
            options: The same options as run_agent()
        """
        if options is None or not options.processor:
            raise DatalabValidationError("options must be provided with processor")
        data = self.get_form_params(
            file_path=file_path, file_url=file_url, options=options
        )
        return await self._submit_only("/api/v1/agent", data=data)

    async def submit_track_changes(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[TrackChangesOptions] = None,
    ) -> SubmittedRequest:
        """
        Submit a track_changes() request and return without waiting for it

        Takes the same arguments as track_changes(). Pass the returned
        check_url to check_status(), then to get_result().

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process (http, https, or a
                datalab://file-{id} reference from upload_files())
            options: The same options as track_changes()
        """
        return await self._submit_only(
            "/api/v1/track-changes",
            data=self.get_form_params(
                file_path=file_path,
                file_url=file_url,
                options=options if options is not None else TrackChangesOptions(),
            ),
        )

    async def submit_create_document(
        self,
        markdown: str,
        output_format: str = "docx",
        webhook_url: Optional[str] = None,
        processing_location: Optional[str] = None,
    ) -> SubmittedRequest:
        """
        Submit a create_document() request and return without waiting for it

        Takes the same arguments as create_document(). Pass the returned
        check_url to check_status(), then to get_result().

        Args:
            markdown: The markdown content to convert to a document
            output_format: Output format (currently only 'docx')
            webhook_url: Optional webhook URL for completion notification
            processing_location: Optional residency region, e.g. "eu"
        """
        payload = {
            "markdown": markdown,
            "output_format": output_format,
        }
        if webhook_url:
            payload["webhook_url"] = webhook_url
        if processing_location is not None:
            payload["processing_location"] = processing_location
        return await self._submit_only("/api/v1/create-document", json=payload)

    async def submit_fill(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[FormFillingOptions] = None,
    ) -> SubmittedRequest:
        """
        Submit a fill() request and return without waiting for it

        Takes the same arguments as fill(). Pass the returned
        check_url to check_status(), then to get_result().

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process (http, https, or a
                datalab://file-{id} reference from upload_files())
            options: The same options as fill()
        """
        if options is None:
            raise DatalabValidationError("options must be provided with field_data")
        data = self.get_form_params(
            file_path=file_path, file_url=file_url, options=options
        )
        return await self._submit_only("/api/v1/fill", data=data)

    async def submit_form_fields(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[FormFieldsOptions] = None,
    ) -> SubmittedRequest:
        """
        Submit a form_fields() request and return without waiting for it

        Takes the same arguments as form_fields(). Pass the returned
        check_url to check_status(), then to get_result().

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process (http, https, or a
                datalab://file-{id} reference from upload_files())
            options: The same options as form_fields()
        """
        return await self._submit_only(
            "/api/v1/form-fields",
            data=self.get_form_params(
                file_path=file_path,
                file_url=file_url,
                options=options if options is not None else FormFieldsOptions(),
            ),
        )

    async def submit_redact(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[RedactOptions] = None,
    ) -> SubmittedRequest:
        """
        Submit a redact() request and return without waiting for it

        Takes the same arguments as redact(). Pass the returned
        check_url to check_status(), then to get_result(). Beta; the API
        may change.

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process (http, https, or a
                datalab://file-{id} reference from upload_files())
            options: The same options as redact()
        """
        return await self._submit_only(
            "/api/v1/redact",
            data=self.get_form_params(
                file_path=file_path,
                file_url=file_url,
                options=options if options is not None else RedactOptions(),
            ),
        )

    async def generate_extraction_schemas(
        self,
        checkpoint_id: str,
        webhook_url: Optional[str] = None,
        processing_location: Optional[str] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
    ) -> ExtractionSchemaSuggestions:
        """
        Suggest extraction schemas for a parsed document

        Run convert() with ConvertOptions(save_checkpoint=True) first, then
        pass the checkpoint_id of that result.

        Args:
            checkpoint_id: Checkpoint ID from a previous convert()
            webhook_url: Optional webhook URL for completion notification
            processing_location: Optional residency region, e.g. "eu"
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
        """
        payload: Dict[str, Any] = {"checkpoint_id": checkpoint_id}
        if webhook_url is not None:
            payload["webhook_url"] = webhook_url
        if processing_location is not None:
            payload["processing_location"] = processing_location

        result_data = await self._submit_and_poll(
            "/api/v1/marker/extraction/gen_schemas",
            json=payload,
            max_polls=max_polls,
            poll_interval=poll_interval,
        )
        return ExtractionSchemaSuggestions(
            status=result_data.get("status", "complete"),
            success=result_data.get("success"),
            error=result_data.get("error"),
            suggestions=result_data.get("suggestions"),
            page_count=result_data.get("page_count"),
            request_id=result_data.get("request_id"),
        )

    async def get_result(
        self,
        request_id_or_check_url: str,
        endpoint: Optional[str] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[
        ConversionResult,
        AgentResult,
        CreateDocumentResult,
        FormFillingResult,
        FormFieldsResult,
        OCRResult,
        RedactResult,
        FileResult,
    ]:
        """
        Wait for the result of a request that was already submitted

        Use it after a DatalabTimeoutError or another error that has a
        request_id: it polls the same request again, so the document is not
        submitted or charged a second time. It returns the same result type
        as the method that submitted the request. A check URL does not carry
        the output_format you asked for, so if the response omits it, a
        conversion result has output_format "markdown".

        Args:
            request_id_or_check_url: The error's check_url, or a request ID.
                A check URL names its endpoint. Only its path is used; the
                request goes to this client's base_url.
            endpoint: With a request ID, the endpoint that received the
                request, for example "convert", "extract" or "agent".
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        route, request_id, policy = self._result_route(
            "get_result", request_id_or_check_url, endpoint
        )
        if not policy.streamable and stream_response_to:
            raise DatalabValidationError(
                f"{route} results cannot use stream_response_to."
            )
        resolved_stream_response_to = self._resolve_stream_path(
            save_output, stream_response_to
        )

        result_data = await self._poll_request(
            f"{self.base_url}/api/v1/{route}/{request_id}",
            request_id,
            max_polls=max_polls,
            poll_interval=poll_interval,
            stream_response_to=resolved_stream_response_to,
            on_progress=on_progress,
            result_transform=policy.result_transform,
        )
        # A check URL does not carry the output_format the caller asked for,
        # so a conversion result whose response omits it says "markdown".
        return self._finish(policy, result_data, save_output)

    @staticmethod
    def _result_route(
        method: str, request_id_or_check_url: str, endpoint: Optional[str]
    ) -> tuple:
        """Return the route, request ID and result policy of a request named
        by its check URL, or by its request ID and endpoint."""
        value = request_id_or_check_url.strip()
        if "/" in value:
            if endpoint is not None:
                raise DatalabValidationError(
                    "Pass endpoint only with a request ID; a check URL names its endpoint."
                )
            path = urlsplit(value).path.rstrip("/")
            prefix, _, request_id = path.rpartition("/")
            _, found, route = prefix.partition("/api/v1/")
            if not found or not request_id:
                raise DatalabValidationError(f"Not a request check URL: {value}")
        else:
            if endpoint is None:
                raise DatalabValidationError(
                    "Pass endpoint with a request ID, or pass the check URL instead."
                )
            request_id, route = value, endpoint.strip("/")
        policy = _RESULT_ROUTES.get(route)
        if policy is None or not request_id:
            raise DatalabValidationError(
                f"{method}() does not support the {route!r} endpoint. "
                f"Supported: {', '.join(sorted(_RESULT_ROUTES))}."
            )
        return route, request_id, policy

    async def check_status(
        self,
        request_id_or_check_url: str,
        endpoint: Optional[str] = None,
    ) -> RequestStatus:
        """
        Check whether a submitted request has finished, without its result

        Use it with the submit_* methods: it makes one status request and
        returns a RequestStatus with done, success, error and
        progress_percent. It never returns the result and reads at most about
        1 MB of a response; once done is True, call get_result() to
        download the result. Only finished
        requests have success and error, and the API reports most
        processing failures as a finished request with success=False.

        It asks the API to leave the result out of the response. An API
        version that sends the result anyway is read only until success and
        error arrive, and at most about 1 MB: a finished request whose
        result is larger than that has done=True and success=None, so
        check result.success after get_result().

        It does not retry the status request, so the caller decides when to
        check again; an error such as an HTTP 503 raises at once, with
        request_id and check_url. Check again later when the error's
        retryable is True, and stop otherwise. (aiohttp itself resends a
        request once when a reused keep-alive connection turns out to be
        closed.)

        Args:
            request_id_or_check_url: The check_url of a SubmittedRequest, or
                a request ID. Only the check URL's path is used; the request
                goes to this client's base_url. Prefer the check URL: it
                names the endpoint, and the API answers a request ID on any
                endpoint's route, so a wrong endpoint goes unnoticed.
            endpoint: With a request ID, the endpoint that received the
                request, for example "convert", "extract" or "agent".
        """
        route, request_id, _ = self._result_route(
            "check_status", request_id_or_check_url, endpoint
        )
        check_url = f"{self.base_url}/api/v1/{route}/{request_id}"
        with _request_handle(request_id, check_url):
            fields = await self._get_status_fields(check_url)
        return RequestStatus(
            request_id=request_id,
            check_url=check_url,
            status=fields.status,
            success=fields.success,
            error=fields.error,
            progress_percent=fields.progress_percent,
        )

    async def _get_status_fields(self, url: str) -> _status.StatusFields:
        """One status GET with include_result=false, read by the bounded
        status reader. Automatic decompression is off, so a small compressed
        body cannot expand past the reader's limit."""
        await self._ensure_session()
        try:
            async with self._session.get(
                url,
                params={"include_result": "false"},
                headers={"Accept-Encoding": "identity"},
                auto_decompress=False,
            ) as resp:
                # Leaving the block with the body unread closes the
                # connection instead of reusing it.
                if resp.status >= 400:
                    raise _page_quota_failure(
                        _api_error_from_body(
                            resp.status,
                            await _status.read_error_body(resp),
                            resp.reason,
                            resp.headers.get("Retry-After"),
                        )
                    )
                try:
                    return await _status.read_status(resp)
                except _status.ProcessingFailed as e:
                    raise DatalabProcessingError(
                        f"Processing failed: {e}", resp.status
                    ) from e
                except _status.StatusBodyError as e:
                    raise DatalabResponseError(
                        f"Invalid status response: {e}", resp.status
                    ) from e
        except asyncio.TimeoutError:
            raise DatalabTimeoutError(f"Request timed out after {self.timeout} seconds")
        except aiohttp.ClientError as e:
            raise DatalabAPIError(
                f"Request failed: {_describe(e)}", connection_error=_is_transient(e)
            ) from e

    async def delete_result(self, request_id: str) -> Dict[str, Any]:
        """
        Delete the stored result of a finished request

        Results otherwise expire on their own. Use this method to remove a
        result as soon as you have downloaded it.

        Args:
            request_id: The request_id of a result
        """
        return await self._make_request("DELETE", f"/api/v1/results/{request_id}")

    async def _upload_single_file(
        self,
        file_path: Union[str, Path],
        processing_location: Optional[str] = None,
        upload_session: Optional[aiohttp.ClientSession] = None,
        delete_on_failure: bool = True,
    ) -> UploadedFileMetadata:
        """
        Internal method to upload a single file to Datalab storage

        This method handles the complete upload flow:
        1. Request a presigned upload URL
        2. Upload the file to the presigned URL
        3. Confirm the upload with the API

        Args:
            file_path: Path to the local file to upload

        Returns:
            UploadedFileMetadata object with file information including file_id and reference
        """
        file_path = Path(file_path)

        if not file_path.exists():
            raise DatalabFileError(f"File not found: {file_path}")

        # Determine content type
        mime_type, _ = mimetypes.guess_type(str(file_path))
        if not mime_type:
            extension = file_path.suffix.lower()
            mime_type = MIMETYPE_MAP.get(extension, "application/octet-stream")

        # Step 1: Request presigned upload URL
        response = await self._make_request(
            "POST",
            "/api/v1/files/upload",
            json={
                "filename": file_path.name,
                "content_type": mime_type,
                **(
                    {"processing_location": processing_location}
                    if processing_location is not None
                    else {}
                ),
            },
        )

        file_id = response["file_id"]
        upload_url = response["upload_url"]
        reference = response["reference"]

        async with self._deleted_on_failure(file_id, delete_on_failure):
            # Step 2: Upload file to presigned URL
            try:
                async with (
                    self._signed_url_session()
                    if upload_session is None
                    else contextlib.nullcontext(upload_session)
                ) as session:
                    await _put_file(session, upload_url, file_path, mime_type)
            except Exception as e:
                reason = (
                    f"it did not finish within the client's timeout of "
                    f"{self.timeout} seconds; raise timeout and upload it again"
                    if type(e) in (asyncio.TimeoutError, TimeoutError)
                    else str(e)
                )
                error = DatalabFileError(f"Failed to upload file to storage: {reason}")
                error._retryable = _is_retryable_upload_error(e)
                raise error from e

            # Step 3: Confirm upload with API
            try:
                confirm_response = await self._make_request(
                    "GET",
                    f"/api/v1/files/{file_id}/confirm",
                )
            except DatalabAPIError:
                raise  # keeps its status code, and so its retryable
            except Exception as e:
                raise DatalabAPIError(
                    f"Failed to confirm file upload: {str(e)}",
                    connection_error=isinstance(e, DatalabTimeoutError),
                ) from e

        # Return file metadata
        return UploadedFileMetadata(
            file_id=file_id,
            original_filename=file_path.name,
            content_type=mime_type,
            reference=reference,
            upload_status="completed",
            file_size=file_path.stat().st_size,
            created=confirm_response.get("created"),
        )

    @contextlib.asynccontextmanager
    async def _deleted_on_failure(self, file_id: int, delete: bool = True):
        """When a DatalabError is raised inside the block, name the file record
        in undeleted_file_id and, with delete, try to delete it, so the failed
        upload does not leave it behind. undeleted_file_id is cleared when the
        API confirms the delete."""
        try:
            yield
        except DatalabError as e:
            e.undeleted_file_id = file_id
            if delete:
                try:
                    deleted = await asyncio.wait_for(
                        self.delete_file(file_id), timeout=_UPLOAD_CLEANUP_TIMEOUT
                    )
                    if deleted.get("success") is True:
                        e.undeleted_file_id = None
                except Exception:
                    pass
            raise

    async def upload_files(
        self,
        file_paths: Union[str, Path, list[Union[str, Path]]],
        processing_location: Optional[str] = None,
        *,
        max_concurrency: int = 5,
    ) -> Union[UploadedFileMetadata, list[UploadedFileMetadata]]:
        """
        Upload one or more files to Datalab storage

        This method handles the complete upload flow for each file:
        1. Request a presigned upload URL
        2. Upload the file to the presigned URL
        3. Confirm the upload with the API

        Files stream from disk, with at most max_concurrency uploads in flight.
        Results preserve the input order.

        Args:
            file_paths: Single file path or list of file paths to upload
            max_concurrency: Maximum concurrent uploads (default: 5, minimum: 1)
            processing_location: Optional residency region (e.g. "eu") for
                the stored file. Use the returned reference as file_url in a
                request with the same processing_location.

        Returns:
            If single file: UploadedFileMetadata object
            If multiple files: List of UploadedFileMetadata objects

        Example:
            # Upload single file
            metadata = client.upload_files("document.pdf")

            # Upload multiple files
            metadatas = client.upload_files(["doc1.pdf", "doc2.pdf"])
        """
        if type(max_concurrency) is not int or max_concurrency < 1:
            raise DatalabValidationError("max_concurrency must be a positive integer")

        if isinstance(file_paths, (str, Path)):
            return await self._upload_single_file(file_paths, processing_location)
        if not file_paths:
            return []

        results = [None] * len(file_paths)
        pending = iter(enumerate(file_paths))
        async with self._signed_url_session() as session:

            async def upload_worker():
                for index, file_path in pending:
                    # No clean-up delete here: waiting for it would let the
                    # other uploads keep taking files. The error reaches
                    # gather at once and names the record in
                    # undeleted_file_id instead.
                    results[index] = await self._upload_single_file(
                        file_path,
                        processing_location,
                        upload_session=session,
                        delete_on_failure=False,
                    )

            workers = [
                asyncio.create_task(upload_worker())
                for _ in range(min(max_concurrency, len(file_paths)))
            ]
            try:
                await asyncio.gather(*workers)
            finally:
                # Do not leave uploads running after a failure or cancellation.
                for worker in workers:
                    worker.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
        return results

    async def list_files(
        self,
        limit: int = 50,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """
        List uploaded files for the authenticated user's team

        Args:
            limit: Maximum number of files to return (default: 50)
            offset: Offset for pagination (default: 0)

        Returns:
            Dictionary containing:
                - files: List of UploadedFileMetadata objects
                - total: Total number of files
                - limit: Limit used
                - offset: Offset used
        """
        response = await self._make_request(
            "GET",
            f"/api/v1/files?limit={limit}&offset={offset}",
            headers={"Cache-Control": "no-cache, no-store, must-revalidate"},
        )

        # Parse file metadata
        files = [
            UploadedFileMetadata(
                file_id=file_data["file_id"],
                original_filename=file_data["original_filename"],
                content_type=file_data["content_type"],
                reference=file_data["reference"],
                upload_status=file_data["upload_status"],
                file_size=file_data.get("file_size"),
                created=file_data.get("created"),
            )
            for file_data in response.get("files", [])
        ]

        return {
            "files": files,
            "total": response.get("total", 0),
            "limit": response.get("limit", limit),
            "offset": response.get("offset", offset),
        }

    async def get_file_metadata(
        self,
        file_id: Union[int, str],
    ) -> UploadedFileMetadata:
        """
        Get metadata for an uploaded file

        Args:
            file_id: The integer file_id from upload_files() or list_files(); a hashid is not accepted

        Returns:
            UploadedFileMetadata object with file information
        """
        response = await self._make_request(
            "GET",
            f"/api/v1/files/{file_id}",
        )

        return UploadedFileMetadata(
            file_id=response["file_id"],
            original_filename=response["original_filename"],
            content_type=response["content_type"],
            reference=response["reference"],
            upload_status=response["upload_status"],
            file_size=response.get("file_size"),
            created=response.get("created"),
        )

    async def get_file_download_url(
        self,
        file_id: Union[int, str],
        expires_in: int = 3600,
    ) -> Dict[str, Any]:
        """
        Generate presigned URL for downloading a file

        Args:
            file_id: The integer file_id from upload_files() or list_files(); a hashid is not accepted
            expires_in: URL expiry time in seconds (default: 3600, max: 86400)

        Returns:
            Dictionary containing:
                - download_url: Presigned URL for downloading the file
                - expires_in: URL expiry time in seconds
                - file_id: File ID
                - original_filename: Original filename
        """
        if expires_in < 60 or expires_in > 86400:
            raise DatalabValidationError(
                "expires_in must be between 60 and 86400 seconds"
            )

        response = await self._make_request(
            "GET",
            f"/api/v1/files/{file_id}/download?expires_in={expires_in}",
        )

        return {
            "download_url": response["download_url"],
            "expires_in": response["expires_in"],
            "file_id": response["file_id"],
            "original_filename": response["original_filename"],
        }

    async def delete_file(
        self,
        file_id: Union[int, str],
    ) -> Dict[str, Any]:
        """
        Delete an uploaded file

        Removes the file from both storage and the database.

        Args:
            file_id: The integer file_id from upload_files() or list_files(); a hashid is not accepted

        Returns:
            Dictionary containing:
                - success: Whether the deletion was successful
                - message: Confirmation message
        """
        response = await self._make_request(
            "DELETE",
            f"/api/v1/files/{file_id}",
        )

        return {
            "success": response.get("success", True),
            "message": response.get("message", f"File {file_id} deleted successfully"),
        }

    # --- Extraction Schema methods ---

    async def create_extraction_schema(
        self,
        name: str,
        schema_json: Dict[str, Any],
        description: Optional[str] = None,
    ) -> ExtractionSchema:
        """
        Create a new extraction schema

        Args:
            name: Name for the schema (max 200 characters)
            schema_json: JSON schema for extraction (must contain 'properties' key)
            description: Optional description
        """
        payload: Dict[str, Any] = {"name": name, "schema_json": schema_json}
        if description is not None:
            payload["description"] = description

        response = await self._make_request(
            "POST", "/api/v1/extraction_schemas", json=payload
        )
        return self._build_extraction_schema(response)

    async def list_extraction_schemas(
        self,
        limit: int = 50,
        offset: int = 0,
        include_archived: bool = False,
    ) -> Dict[str, Any]:
        """
        List extraction schemas for the authenticated user's team

        Args:
            limit: Maximum number of schemas to return (default: 50, max: 200)
            offset: Offset for pagination (default: 0)
            include_archived: Include archived schemas (default: False)
        """
        params = f"limit={limit}&offset={offset}&include_archived={str(include_archived).lower()}"
        response = await self._make_request(
            "GET", f"/api/v1/extraction_schemas?{params}"
        )
        return {
            "schemas": [
                self._build_extraction_schema(s) for s in response.get("schemas", [])
            ],
            "total": response.get("total", 0),
        }

    async def get_extraction_schema(self, schema_id: str) -> ExtractionSchema:
        """
        Get an extraction schema by its schema_id

        Args:
            schema_id: Schema ID string (e.g. sch_k8Hx9mP2nQ4v)
        """
        response = await self._make_request(
            "GET", f"/api/v1/extraction_schemas/{schema_id}"
        )
        return self._build_extraction_schema(response)

    async def update_extraction_schema(
        self,
        schema_id: str,
        name: Optional[str] = None,
        description: Optional[str] = None,
        schema_json: Optional[Dict[str, Any]] = None,
        archived: Optional[bool] = None,
        create_new_version: bool = False,
    ) -> ExtractionSchema:
        """
        Update an extraction schema

        Args:
            schema_id: Schema ID string (e.g. sch_k8Hx9mP2nQ4v)
            name: New name (max 200 characters)
            description: New description
            schema_json: New JSON schema (must contain 'properties' key)
            archived: Set archived status
            create_new_version: If True, bump version and save current state to history
        """
        payload: Dict[str, Any] = {}
        if name is not None:
            payload["name"] = name
        if description is not None:
            payload["description"] = description
        if schema_json is not None:
            payload["schema_json"] = schema_json
        if archived is not None:
            payload["archived"] = archived
        if create_new_version:
            payload["create_new_version"] = True

        response = await self._make_request(
            "PUT", f"/api/v1/extraction_schemas/{schema_id}", json=payload
        )
        return self._build_extraction_schema(response)

    async def delete_extraction_schema(self, schema_id: str) -> ExtractionSchema:
        """
        Delete (archive) an extraction schema

        Args:
            schema_id: Schema ID string (e.g. sch_k8Hx9mP2nQ4v)
        """
        response = await self._make_request(
            "DELETE", f"/api/v1/extraction_schemas/{schema_id}"
        )
        return self._build_extraction_schema(response)

    @staticmethod
    def _build_extraction_schema(data: Dict[str, Any]) -> ExtractionSchema:
        return ExtractionSchema(
            id=data.get("id"),
            schema_id=data["schema_id"],
            name=data["name"],
            description=data.get("description"),
            schema_json=data["schema_json"],
            version=data.get("version", 1),
            version_history=data.get("version_history"),
            archived=data.get("archived", False),
            created=data.get("created"),
            updated=data.get("updated"),
        )

    # --- Pipeline CRUD methods ---

    async def create_pipeline(
        self,
        steps: list[PipelineProcessor],
        reuse_draft: bool = False,
    ) -> PipelineConfig:
        """
        Create a new pipeline

        Args:
            steps: Ordered list of PipelineProcessor objects
            reuse_draft: If True, reuse the most recent unsaved draft that has
                the same ordered step types, instead of a new pipeline. The
                API overwrites the steps of that draft. Saved pipelines are
                never reused. PipelineConfig.reused tells which case occurred.
        """
        payload: Dict[str, Any] = {"steps": [s.to_dict() for s in steps]}
        if reuse_draft:
            payload["reuse_draft"] = True
        response = await self._make_request("POST", "/api/v1/pipelines", json=payload)
        return self._build_pipeline_config(response)

    async def list_pipelines(
        self,
        saved_only: bool = True,
        include_archived: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """
        List pipelines for the authenticated user's team

        Args:
            saved_only: Only return saved pipelines (default: True)
            include_archived: Include archived pipelines (default: False)
            limit: Maximum number to return (default: 50, max: 200)
            offset: Offset for pagination (default: 0)
        """
        params = (
            f"saved_only={str(saved_only).lower()}"
            f"&include_archived={str(include_archived).lower()}"
            f"&limit={limit}&offset={offset}"
        )
        response = await self._make_request("GET", f"/api/v1/pipelines?{params}")
        return {
            "pipelines": [
                self._build_pipeline_config(p) for p in response.get("pipelines", [])
            ],
            "total": response.get("total", 0),
        }

    async def get_pipeline(self, pipeline_id: str) -> PipelineConfig:
        """
        Get a pipeline by its pipeline_id

        Args:
            pipeline_id: Pipeline ID string (e.g. pl_k8Hx9mP2nQ4v)
        """
        response = await self._make_request("GET", f"/api/v1/pipelines/{pipeline_id}")
        return self._build_pipeline_config(response)

    async def update_pipeline(
        self,
        pipeline_id: str,
        steps: list[PipelineProcessor],
    ) -> PipelineConfig:
        """
        Update pipeline steps (auto-save path for draft edits)

        Args:
            pipeline_id: Pipeline ID string
            steps: New ordered list of PipelineProcessor objects
        """
        payload = {"steps": [s.to_dict() for s in steps]}
        response = await self._make_request(
            "PUT", f"/api/v1/pipelines/{pipeline_id}", json=payload
        )
        return self._build_pipeline_config(response)

    async def save_pipeline(
        self,
        pipeline_id: str,
        name: str = "",
    ) -> PipelineConfig:
        """
        Name a pipeline and mark it saved. This doesn't publish a version:
        call create_pipeline_version() for that.

        Args:
            pipeline_id: Pipeline ID string
            name: Display name (auto-generated if empty)
        """
        response = await self._make_request(
            "PUT", f"/api/v1/pipelines/{pipeline_id}/save", json={"name": name}
        )
        return self._build_pipeline_config(response)

    async def archive_pipeline(self, pipeline_id: str) -> Dict[str, Any]:
        """Archive a pipeline, hiding it from the default list"""
        return await self._make_request(
            "POST", f"/api/v1/pipelines/{pipeline_id}/archive"
        )

    async def unarchive_pipeline(self, pipeline_id: str) -> Dict[str, Any]:
        """Unarchive a pipeline, restoring it to the default list"""
        return await self._make_request(
            "POST", f"/api/v1/pipelines/{pipeline_id}/unarchive"
        )

    # --- Pipeline Versioning methods ---

    async def create_pipeline_version(
        self,
        pipeline_id: str,
        description: Optional[str] = None,
    ) -> PipelineVersion:
        """
        Create a new version snapshot of the pipeline's current steps

        Args:
            pipeline_id: Pipeline ID string
            description: Optional description for this version
        """
        payload: Dict[str, Any] = {}
        if description is not None:
            payload["description"] = description
        response = await self._make_request(
            "POST", f"/api/v1/pipelines/{pipeline_id}/versions", json=payload
        )
        return PipelineVersion(
            id=response.get("id"),
            version=response["version"],
            steps=response.get("steps", []),
            description=response.get("description"),
            created=response.get("created"),
            outputs=response.get("outputs"),
        )

    async def list_pipeline_versions(self, pipeline_id: str) -> Dict[str, Any]:
        """List all versions of a pipeline, newest first"""
        response = await self._make_request(
            "GET", f"/api/v1/pipelines/{pipeline_id}/versions"
        )
        return {
            "versions": [
                PipelineVersion(
                    id=v.get("id"),
                    version=v["version"],
                    steps=v.get("steps", []),
                    description=v.get("description"),
                    created=v.get("created"),
                    outputs=v.get("outputs"),
                )
                for v in response.get("versions", [])
            ],
            "total": response.get("total", 0),
        }

    async def discard_pipeline_draft(
        self,
        pipeline_id: str,
        version: Optional[int] = None,
    ) -> PipelineConfig:
        """
        Replace the draft's steps with a published version's steps

        Without version, the draft goes back to the active version. With
        version=N, it gets version N's steps and N becomes the active version,
        which runs that don't pin a version use.

        Args:
            pipeline_id: Pipeline ID string
            version: Version to load and make active (default: the active version)
        """
        payload: Dict[str, Any] = {}
        if version is not None:
            payload["version"] = version
        response = await self._make_request(
            "POST", f"/api/v1/pipelines/{pipeline_id}/discard", json=payload
        )
        return self._build_pipeline_config(response)

    async def get_pipeline_step_types(self) -> Dict[str, Any]:
        """
        List every Step type a pipeline can use: the kinds each reads and writes,
        how it bills, the JSON Schema of its settings, and the size limits.
        """
        return await self._make_request("GET", "/api/v1/pipelines/step-types")

    async def validate_pipeline_steps(
        self,
        steps: list[PipelineProcessor | Dict[str, Any]],
        pipeline_id: Optional[str] = None,
        new_pipeline: bool = False,
    ) -> Dict[str, Any]:
        """
        Check Steps without saving them. Returns every problem a write would be
        refused with ("problems"), where each Step sits ("places"), the pipeline's
        outputs, one per end Step ("outputs"), and the Step types that fit each
        place a Step can be added ("slots"). Invalid Steps are reported, not refused.

        Args:
            steps: The Steps to check, as PipelineProcessor objects or dicts
            pipeline_id: Also check them as an update of this pipeline would
            new_pipeline: Also check them as create_pipeline() would
        """
        if pipeline_id is not None and new_pipeline:
            raise DatalabValidationError("Set pipeline_id or new_pipeline, not both")
        payload: Dict[str, Any] = {
            "steps": [
                s.to_dict() if isinstance(s, PipelineProcessor) else s for s in steps
            ]
        }
        if pipeline_id is not None:
            payload["pipeline_id"] = pipeline_id
        if new_pipeline:
            payload["new_pipeline"] = True
        return await self._make_request(
            "POST", "/api/v1/pipelines/validate-steps", json=payload
        )

    async def get_pipeline_rate(self, pipeline_id: str) -> Dict[str, Any]:
        """
        Get the per-page rate for a pipeline

        Returns dict with rate_per_1000_pages_cents and rate_breakdown.
        """
        return await self._make_request("GET", f"/api/v1/pipelines/{pipeline_id}/rate")

    # --- Pipeline Execution methods ---

    async def run_pipeline(
        self,
        pipeline_id: str,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        page_range: Optional[str] = None,
        output_format: Optional[str] = None,
        skip_cache: bool = False,
        webhook_url: Optional[str] = None,
        version: Optional[int] = None,
        max_polls: int = 1,
        poll_interval: int = 1,
        checkpoint_id: Optional[str] = None,
        processing_location: Optional[str] = None,
        on_progress: Optional[ProgressCallback] = None,
    ) -> PipelineExecution:
        """
        Execute a pipeline on a file

        Args:
            pipeline_id: Pipeline ID (pl_XXXXX)
            file_path: Path to the file to process
            file_url: URL of the file to process
            page_range: Page range to process (e.g. '0,2-4')
            output_format: Output format (json, html, markdown, chunks)
            skip_cache: Skip executor cache
            webhook_url: URL to POST when complete
            version: Pipeline version to execute (0=draft, omit=active)
            max_polls: Maximum polling attempts after submission (default: 1)
            poll_interval: Seconds between polls
            on_progress: Optional callback for increasing estimated percentages (0-100).
            checkpoint_id: Checkpoint from the convert step of an earlier run.
                The API skips re-parsing and runs only the later steps. You
                must still send the file.
            processing_location: Optional residency region, e.g. "eu"
        """
        form_data = self.get_form_params(file_path=file_path, file_url=file_url)
        if page_range is not None:
            form_data.add_field("page_range", page_range)
        if output_format is not None:
            form_data.add_field("output_format", output_format)
        if skip_cache:
            form_data.add_field("skip_cache", str(skip_cache))
        if webhook_url is not None:
            form_data.add_field("webhook_url", webhook_url)
        if version is not None:
            form_data.add_field("version", str(version))
        if checkpoint_id is not None:
            form_data.add_field("checkpoint_id", checkpoint_id)
        if processing_location is not None:
            form_data.add_field("processing_location", processing_location)

        response = await self._submit_with_retry(
            f"/api/v1/pipelines/{pipeline_id}/run", data=form_data
        )
        execution = self._build_pipeline_execution(response)
        progress = _ProgressReporter(on_progress)
        await progress.report(
            execution.progress_percent,
            complete=execution.status in _OUTPUT_READY_PIPELINE_STATUSES,
        )

        # Poll if requested
        if max_polls > 1 and execution.status not in _TERMINAL_PIPELINE_STATUSES:

            async def forward_progress(percent: int) -> None:
                await progress.report(percent, complete=percent == 100)

            # The run was accepted and is charged. An error carries the
            # execution ID as request_id, for get_pipeline_execution().
            with _request_handle(execution.execution_id):
                return await self.get_pipeline_execution(
                    execution.execution_id,
                    max_polls=max_polls - 1,
                    poll_interval=poll_interval,
                    on_progress=forward_progress,
                )
        return execution

    async def get_pipeline_execution(
        self,
        execution_id: str,
        max_polls: int = 1,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> PipelineExecution:
        """
        Get the status of a pipeline execution, optionally polling until completion

        Args:
            execution_id: Execution ID (pex_XXXXX)
            max_polls: Maximum polling attempts (default: 1 for single check)
            poll_interval: Seconds between polls
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        progress = _ProgressReporter(on_progress)
        for i in range(max_polls):
            response = await self._make_request(
                "GET", f"/api/v1/pipelines/executions/{execution_id}"
            )
            execution = self._build_pipeline_execution(response)
            await progress.report(
                execution.progress_percent,
                complete=execution.status in _OUTPUT_READY_PIPELINE_STATUSES,
            )

            if execution.status in _TERMINAL_PIPELINE_STATUSES:
                return execution

            if i < max_polls - 1:
                await asyncio.sleep(poll_interval)

        return execution

    async def list_pipeline_executions(
        self,
        pipeline_id: str,
        limit: int = 20,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """List recent executions for a pipeline"""
        response = await self._make_request(
            "GET",
            f"/api/v1/pipelines/{pipeline_id}/executions?limit={limit}&offset={offset}",
        )
        return {
            "executions": [
                self._build_pipeline_execution(e)
                for e in response.get("executions", [])
            ],
            "total": response.get("total", 0),
        }

    async def get_step_result(
        self,
        execution_id: str,
        step_index: int,
    ) -> Dict[str, Any]:
        """
        Fetch the result of a specific pipeline execution step

        Args:
            execution_id: Execution ID (pex_XXXXX)
            step_index: Zero-based step index
        """
        return await self._make_request(
            "GET",
            f"/api/v1/pipelines/executions/{execution_id}/steps/{step_index}/result",
        )

    @staticmethod
    def _build_pipeline_config(data: Dict[str, Any]) -> PipelineConfig:
        return PipelineConfig(
            id=data.get("id"),
            pipeline_id=data["pipeline_id"],
            name=data.get("name"),
            steps=data.get("steps", []),
            is_saved=data.get("is_saved", False),
            archived=data.get("archived", False),
            active_version=data.get("active_version", 0),
            created=data.get("created"),
            updated=data.get("updated"),
            reused=data.get("reused", False),
            draft_differs=data.get("draft_differs", False),
            outputs=data.get("outputs"),
        )

    @staticmethod
    def _build_pipeline_execution(data: Dict[str, Any]) -> PipelineExecution:
        steps = [
            PipelineExecutionStepResult(
                step_index=s["step_index"],
                step_type=s["step_type"],
                status=s["status"],
                lookup_key=s.get("lookup_key"),
                result_url=s.get("result_url"),
                started_at=s.get("started_at"),
                finished_at=s.get("finished_at"),
                error_message=s.get("error_message"),
                checkpoint_id=s.get("checkpoint_id"),
                source_step_type=s.get("source_step_type"),
                checkpoint_reused=s.get("checkpoint_reused"),
                progress_percent=s.get("progress_percent"),
                step_id=s.get("step_id"),
            )
            for s in data.get("steps", [])
        ]
        raw_outputs = data.get("outputs")
        outputs = (
            {
                step_id: PipelineExecutionOutput(
                    step_id=o.get("step_id", step_id),
                    step_index=o["step_index"],
                    step_type=o.get("step_type", ""),
                    status=o.get("status", "pending"),
                    kind=o.get("kind"),
                    route=list(o.get("route") or []),
                    reason=o.get("reason"),
                    result_url=o.get("result_url"),
                    pages=o.get("pages"),
                )
                for step_id, o in raw_outputs.items()
            }
            if isinstance(raw_outputs, dict)
            else None
        )
        return PipelineExecution(
            execution_id=data["execution_id"],
            pipeline_id=data.get("pipeline_id", ""),
            pipeline_version=data.get("pipeline_version", 0),
            status=data.get("status", "pending"),
            steps=steps,
            started_at=data.get("started_at"),
            completed_at=data.get("completed_at"),
            created=data.get("created"),
            config_snapshot=data.get("config_snapshot"),
            input_config=data.get("input_config"),
            rate_breakdown=data.get("rate_breakdown"),
            progress_percent=data.get("progress_percent"),
            outputs=outputs,
            failed_steps=data.get("failed_steps"),
            skipped_steps=data.get("skipped_steps"),
        )

    # --- Custom Processor Management methods (deprecated) ---
    # The /api/v1/custom_processors routes are deprecated; the public methods warn
    # and call the private implementations below, which the sync client shares.

    async def list_custom_processors(
        self,
        limit: int = 50,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Deprecated: list custom processors for your team.

        Args:
            limit: Maximum number to return (default: 50)
            offset: Offset for pagination (default: 0)
        """
        _warn_custom_processor_management("list_custom_processors")
        return await self._list_custom_processors(limit=limit, offset=offset)

    async def get_custom_processor_status(self, lookup_key: str) -> Dict[str, Any]:
        """Deprecated: check the status of a custom processor request.

        Args:
            lookup_key: The lookup key returned when the processor was submitted
        """
        _warn_custom_processor_management("get_custom_processor_status")
        return await self._get_custom_processor_status(lookup_key)

    async def list_custom_processor_versions(self, processor_id: str) -> Dict[str, Any]:
        """Deprecated: list the versions of a custom processor.

        Args:
            processor_id: Processor ID (cp_XXXXX)
        """
        _warn_custom_processor_management("list_custom_processor_versions")
        return await self._list_custom_processor_versions(processor_id)

    async def set_active_processor_version(
        self,
        processor_id: str,
        version: int,
    ) -> Dict[str, Any]:
        """Deprecated: set the active version of a custom processor.

        Args:
            processor_id: Processor ID (cp_XXXXX)
            version: Version number to activate
        """
        _warn_custom_processor_management("set_active_processor_version")
        return await self._set_active_processor_version(processor_id, version)

    async def archive_custom_processor(self, processor_id: str) -> Dict[str, Any]:
        """Deprecated: archive a custom processor.

        Args:
            processor_id: Processor ID (cp_XXXXX)
        """
        _warn_custom_processor_management("archive_custom_processor")
        return await self._archive_custom_processor(processor_id)

    async def _list_custom_processors(
        self,
        limit: int = 50,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """
        List custom processors for the authenticated user's team

        Args:
            limit: Maximum number to return (default: 50)
            offset: Offset for pagination (default: 0)
        """
        response = await self._make_request(
            "GET", f"/api/v1/custom_processors?limit={limit}&offset={offset}"
        )
        processors = [
            CustomProcessor(
                processor_id=p["processor_id"],
                name=p.get("name"),
                status=p.get("status", ""),
                success=p.get("success"),
                active_version=p.get("active_version", 0),
                max_version=p.get("max_version", 0),
                iteration_in_progress=p.get("iteration_in_progress", False),
                pipeline_id=p.get("pipeline_id"),
                created_at=p.get("created_at"),
                completed_at=p.get("completed_at"),
                error_message=p.get("error_message"),
                request_description=p.get("request_description"),
                is_template=p.get("is_template", False),
            )
            for p in response.get("pipelines", [])
        ]
        return {"processors": processors}

    async def _get_custom_processor_status(self, lookup_key: str) -> Dict[str, Any]:
        """
        Check the status of a custom processor request

        Args:
            lookup_key: The lookup key returned when the processor was submitted
        """
        return await self._make_request(
            "GET", f"/api/v1/custom_processors/{lookup_key}"
        )

    async def _list_custom_processor_versions(
        self, processor_id: str
    ) -> Dict[str, Any]:
        """
        List versions of a custom processor

        Args:
            processor_id: Processor ID (cp_XXXXX)
        """
        response = await self._make_request(
            "GET", f"/api/v1/custom_processors/{processor_id}/versions"
        )
        versions = [
            CustomProcessorVersion(
                version=v["version"],
                request_description=v.get("request_description", ""),
                created_at=v.get("created_at"),
                runtime=v.get("runtime"),
                is_active=v.get("is_active", False),
            )
            for v in response.get("versions", [])
        ]
        return {"versions": versions}

    async def _set_active_processor_version(
        self,
        processor_id: str,
        version: int,
    ) -> Dict[str, Any]:
        """
        Set the active version of a custom processor

        Args:
            processor_id: Processor ID (cp_XXXXX)
            version: Version number to activate
        """
        form_data = aiohttp.FormData()
        form_data.add_field("version", str(version))
        return await self._submit_with_retry(
            f"/api/v1/custom_processors/{processor_id}/set_active", data=form_data
        )

    async def _archive_custom_processor(self, processor_id: str) -> Dict[str, Any]:
        """
        Archive a custom processor

        Args:
            processor_id: Processor ID (cp_XXXXX)
        """
        return await self._make_request(
            "POST", f"/api/v1/custom_processors/{processor_id}/archive"
        )

    # --- Comparison methods (open beta; the API may change) ---

    async def create_comparison(
        self,
        pipeline_id: str,
        *,
        file_ids: Optional[list[int]] = None,
        collection_id: Optional[int] = None,
        variants: Optional[list[ComparisonVariant]] = None,
        version: Optional[int] = None,
    ) -> Comparison:
        """
        Run 2 to 4 variants of a pipeline on the same documents and compare them.

        Open beta: the API may change.

        Give exactly one of file_ids (uploaded with upload_files()) or
        collection_id. With no variants, the comparison runs the Fast,
        Balanced and Accurate modes. A variant may change only the mode
        settings: for a pipeline of Convert steps, output_mode and
        merge_cross_page; for a pipeline with one Extract step,
        extraction_mode and the Convert output_mode.

        Args:
            pipeline_id: Pipeline ID string (e.g. pl_k8Hx9mP2nQ4v)
            file_ids: Uploaded file IDs to compare (mutually exclusive with collection_id)
            collection_id: Collection whose files to compare (mutually exclusive with file_ids)
            variants: 2 to 4 ComparisonVariant objects, each with a different name.
                Omit to compare the default modes.
            version: Pipeline version to run (0=draft, omit=active)
        """
        if (file_ids is None) == (collection_id is None):
            raise DatalabValidationError(
                "Give exactly one of file_ids or collection_id."
            )
        payload: Dict[str, Any] = {}
        if file_ids is not None:
            payload["file_ids"] = file_ids
        if collection_id is not None:
            payload["collection_id"] = collection_id
        if variants is not None:
            payload["variants"] = [v.to_dict() for v in variants]
        if version is not None:
            payload["version"] = version
        response = await self._make_request(
            "POST", f"/api/v1/pipelines/{pipeline_id}/comparisons", json=payload
        )
        return self._build_comparison(response)

    async def get_comparison(self, comparison_id: int) -> Comparison:
        """
        Get a comparison's status, each variant's share of the differences, and each document

        Open beta: the API may change.

        Args:
            comparison_id: The comparison's ID
        """
        response = await self._make_request(
            "GET", f"/api/v1/comparisons/{comparison_id}"
        )
        return self._build_comparison(response)

    async def list_comparisons(
        self,
        pipeline_id: Optional[str] = None,
        collection_id: Optional[int] = None,
        limit: int = 20,
        offset: int = 0,
    ) -> ComparisonList:
        """
        List the team's comparisons, newest first, without per-document results

        Open beta: the API may change.

        Args:
            pipeline_id: Only comparisons of this pipeline
            collection_id: Only comparisons of this collection
            limit: Maximum number to return (default: 20, max: 100)
            offset: Offset for pagination (default: 0)
        """
        params = f"limit={limit}&offset={offset}"
        if pipeline_id is not None:
            params += f"&pipeline_id={pipeline_id}"
        if collection_id is not None:
            params += f"&collection_id={collection_id}"
        response = await self._make_request("GET", f"/api/v1/comparisons?{params}")
        return ComparisonList(
            comparisons=[
                self._build_comparison(c) for c in response.get("comparisons", [])
            ],
            total=response.get("total", 0),
        )

    async def get_comparison_differences(
        self, comparison_id: int, file_id: int
    ) -> ComparisonDifferences:
        """
        Get where a comparison's variants read one document differently, and which
        reading matches the page

        Open beta: the API may change.

        Args:
            comparison_id: The comparison's ID
            file_id: The file's ID, from get_comparison().files
        """
        response = await self._make_request(
            "GET",
            f"/api/v1/comparisons/{comparison_id}/files/{file_id}/differences",
        )
        return ComparisonDifferences(
            file_id=response.get("file_id", file_id),
            variant_names=response.get("variant_names") or [],
            differences=[
                self._build_comparison_difference(d)
                for d in response.get("differences") or []
            ],
            fields=[
                ComparisonField(
                    path=f.get("path", ""),
                    description=f.get("description", ""),
                    values=f.get("values") or [],
                )
                for f in response.get("fields") or []
            ],
        )

    async def wait_for_comparison(
        self,
        comparison_id: int,
        *,
        poll_interval: int = 10,
        timeout: int = 7200,
    ) -> Comparison:
        """
        Poll get_comparison() until the comparison completes or fails

        Open beta: the API may change.

        Args:
            comparison_id: The comparison's ID
            poll_interval: Seconds between polls
            timeout: Maximum seconds to wait before raising DatalabTimeoutError
        """
        slept = 0
        while True:
            result = await self.get_comparison(comparison_id)
            if result.status in ("completed", "failed"):
                return result
            if slept >= timeout:
                raise DatalabTimeoutError(
                    f"Comparison {comparison_id} did not finish within {timeout} seconds"
                )
            await asyncio.sleep(poll_interval)
            slept += poll_interval

    # --- Deprecated Eval methods (SDK 0.10.0): use the comparison methods ---

    async def create_eval(
        self,
        pipeline_id: str,
        *,
        file_ids: Optional[list[int]] = None,
        collection_id: Optional[int] = None,
        variants: Optional[list[ComparisonVariant]] = None,
        version: Optional[int] = None,
    ) -> Comparison:
        """Deprecated: use create_comparison()."""
        _warn_eval_renamed("create_eval", "create_comparison")
        return await self.create_comparison(
            pipeline_id,
            file_ids=file_ids,
            collection_id=collection_id,
            variants=variants,
            version=version,
        )

    async def get_eval(self, eval_id: int) -> Comparison:
        """Deprecated: use get_comparison()."""
        _warn_eval_renamed("get_eval", "get_comparison")
        return await self.get_comparison(eval_id)

    async def list_evals(
        self,
        pipeline_id: Optional[str] = None,
        collection_id: Optional[int] = None,
        limit: int = 20,
        offset: int = 0,
    ) -> ComparisonList:
        """Deprecated: use list_comparisons()."""
        _warn_eval_renamed("list_evals", "list_comparisons")
        return await self.list_comparisons(
            pipeline_id=pipeline_id,
            collection_id=collection_id,
            limit=limit,
            offset=offset,
        )

    async def get_eval_differences(
        self, eval_id: int, file_id: int
    ) -> ComparisonDifferences:
        """Deprecated: use get_comparison_differences()."""
        _warn_eval_renamed("get_eval_differences", "get_comparison_differences")
        return await self.get_comparison_differences(eval_id, file_id)

    async def wait_for_eval(
        self,
        eval_id: int,
        *,
        poll_interval: int = 10,
        timeout: int = 7200,
    ) -> Comparison:
        """Deprecated: use wait_for_comparison()."""
        _warn_eval_renamed("wait_for_eval", "wait_for_comparison")
        return await self.wait_for_comparison(
            eval_id, poll_interval=poll_interval, timeout=timeout
        )

    @staticmethod
    def _build_comparison_document_result(
        data: Dict[str, Any],
    ) -> ComparisonDocumentResult:
        return ComparisonDocumentResult(
            file_name=data.get("file_name", ""),
            status=data.get("status", ""),
            file_id=data.get("file_id"),
            lookup_key=data.get("lookup_key"),
            request_id=data.get("request_id"),
            share=data.get("share"),
            won=data.get("won", 0),
            decided=data.get("decided", 0),
            undecided=data.get("undecided", 0),
        )

    @staticmethod
    def _build_comparison_file(data: Dict[str, Any]) -> ComparisonFile:
        return ComparisonFile(
            file_id=data["file_id"],
            file_name=data.get("file_name", ""),
            comparison=data.get("comparison", "pending"),
            comparison_error=data.get("comparison_error"),
        )

    @staticmethod
    def _build_comparison_difference(data: Dict[str, Any]) -> ComparisonDifference:
        return ComparisonDifference(
            page=data.get("page", 0),
            before=data.get("before", ""),
            after=data.get("after", ""),
            readings=data.get("readings") or [],
            winners=data.get("winners") or [],
            verdict=data.get("verdict", "none"),
            decided_by=data.get("decided_by", ""),
            weight=data.get("weight", 0.0),
            question=data.get("question", ""),
            boxes=data.get("boxes") or [],
            description=data.get("description", ""),
        )

    @classmethod
    def _build_comparison_variant_result(
        cls, data: Dict[str, Any]
    ) -> ComparisonVariantResult:
        documents = data.get("documents")
        return ComparisonVariantResult(
            name=data.get("name", ""),
            steps=data.get("steps") or {},
            status=data.get("status", ""),
            share=data.get("share"),
            won=data.get("won", 0),
            decided=data.get("decided", 0),
            documents_compared=data.get("documents_compared", 0),
            documents_total=data.get("documents_total", 0),
            page_breaks_passed=data.get("page_breaks_passed", 0),
            page_breaks_total=data.get("page_breaks_total", 0),
            convert_settings=data.get("convert_settings") or {},
            extract_settings=data.get("extract_settings") or {},
            undecided=data.get("undecided", 0),
            rate_per_1000_pages_cents=data.get("rate_per_1000_pages_cents"),
            seconds_per_page=data.get("seconds_per_page"),
            documents=[cls._build_comparison_document_result(d) for d in documents]
            if documents is not None
            else None,
        )

    @classmethod
    def _build_comparison(cls, data: Dict[str, Any]) -> Comparison:
        files = data.get("files")
        return Comparison(
            # The deprecated /evals routes answer with eval_id.
            comparison_id=data.get("comparison_id", data.get("eval_id")),
            pipeline_id=data.get("pipeline_id", ""),
            status=data.get("status", ""),
            variants=[
                cls._build_comparison_variant_result(v)
                for v in data.get("variants") or []
            ],
            pipeline_name=data.get("pipeline_name"),
            pipeline_version=data.get("pipeline_version"),
            compared_step=data.get("compared_step", "convert"),
            collection_id=data.get("collection_id"),
            file_ids=data.get("file_ids"),
            files=[cls._build_comparison_file(f) for f in files]
            if files is not None
            else None,
            created=data.get("created"),
        )


_CONVERSION = _ResultPolicy(
    AsyncDatalabClient._build_conversion_result, _save_successful
)
_AGENT = _ResultPolicy(AsyncDatalabClient._build_agent_result, _save_successful)
_CREATE_DOCUMENT = _ResultPolicy(
    AsyncDatalabClient._build_create_document_result, _save_successful_document
)
_FORM_FILLING = _ResultPolicy(
    AsyncDatalabClient._build_form_filling_result, _save_successful_document
)
_FORM_FIELDS = _ResultPolicy(
    AsyncDatalabClient._build_form_fields_result, _save_successful
)
_OCR = _ResultPolicy(AsyncDatalabClient._build_ocr_result, _save_successful)
_REDACT = _ResultPolicy(
    AsyncDatalabClient._build_redact_result,
    _save_redacted_document,
    result_transform=AsyncDatalabClient._normalize_redaction_result,
    streamable=False,
)

# The result routes that get_result() accepts, by the path between /api/v1/
# and the request ID. Each route returns its own response shape, so the route
# sets the result policy. "marker" and its subpaths are the older routes that
# some check URLs still use.
_RESULT_ROUTES = {
    "convert": _CONVERSION,
    "extract": _CONVERSION,
    "segment": _CONVERSION,
    "track-changes": _CONVERSION,
    "custom-processor": _CONVERSION,
    "custom-pipeline": _CONVERSION,
    "marker": _CONVERSION,
    "marker/extraction": _CONVERSION,
    "marker/segmentation": _CONVERSION,
    "agent": _AGENT,
    "create-document": _CREATE_DOCUMENT,
    "fill": _FORM_FILLING,
    "form-fields": _FORM_FIELDS,
    "ocr": _OCR,
    "redact": _REDACT,
}


class DatalabClient:
    """Synchronous wrapper around AsyncDatalabClient"""

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str = settings.DATALAB_HOST,
        timeout: int = 300,
        *,
        user_agent_suffix: Optional[str] = None,
    ):
        """
        Initialize the Datalab client

        Args:
            api_key: Your Datalab API key. Defaults to DATALAB_API_KEY, then to
                the key saved by `datalab login` when base_url is the host it
                was saved for.
            base_url: Base URL for the API (default: https://www.datalab.to)
            timeout: Default timeout for requests in seconds
            user_agent_suffix: Identifies an integration built on the SDK,
                such as "my-app/1.2.0". Requests send the User-Agent
                "datalab-python-sdk/<version> <suffix>".
        """
        self._async_client = AsyncDatalabClient(
            api_key, base_url, timeout, user_agent_suffix=user_agent_suffix
        )

    def _run_async(self, coro):
        """Run async coroutine in sync context"""
        try:
            loop = asyncio.get_event_loop()
        except (RuntimeError, DeprecationWarning):
            # No current loop: the normal case in a script on Python 3.14. On
            # 3.12 and 3.13 the same case warns, which raises under
            # -W error::DeprecationWarning. An installed idle loop is reused,
            # because asyncio.run() would unset it for the caller.
            loop = None
        # Run outside the except block, so an error from the operation isn't
        # chained to the RuntimeError above. RuntimeError from the operation
        # itself propagates without rerunning it.
        if loop is None or loop.is_closed():
            return asyncio.run(self._async_wrapper(coro))
        if loop.is_running():
            coro.close()
            raise RuntimeError(
                "DatalabClient cannot run inside an active event loop; "
                "use AsyncDatalabClient instead."
            )
        return loop.run_until_complete(self._async_wrapper(coro))

    async def _async_wrapper(self, coro):
        """Wrapper to ensure session management"""
        async with self._async_client:
            return await coro

    def convert(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[ConvertOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """
        Convert a document to markdown, HTML, JSON, or chunks (sync version)

        Args:
            file_path: Path to the file to convert
            file_url: URL of the file to convert
            options: Processing options for conversion
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        return self._run_async(
            self._async_client.convert(
                file_path=file_path,
                file_url=file_url,
                options=options,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def extract(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[ExtractOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """
        Extract structured data using a JSON schema or saved extraction schema (sync version)

        Args:
            file_path: Path to the file to extract from
            file_url: URL of the file to extract from
            options: Extraction options (must include page_schema or schema_id)
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        return self._run_async(
            self._async_client.extract(
                file_path=file_path,
                file_url=file_url,
                options=options,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def segment(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[SegmentOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """
        Segment a document into sections using a schema (sync version)

        Args:
            file_path: Path to the file to segment
            file_url: URL of the file to segment
            options: Segmentation options (must include segmentation_schema)
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        return self._run_async(
            self._async_client.segment(
                file_path=file_path,
                file_url=file_url,
                options=options,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def run_custom_processor(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[CustomProcessorOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """
        Execute a custom processor on a document (sync version)

        .. deprecated::
            Use run_agent() with AgentOptions(processor="cp_XXXXX") instead.

        Args:
            file_path: Path to the file to process
            file_url: URL of the file to process
            options: Custom processor options (must include pipeline_id)
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        warnings.warn(
            "run_custom_processor() uses the deprecated /custom-processor endpoint. "
            "Use run_agent() with AgentOptions(processor='cp_XXXXX') instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return self._run_async(
            self._async_client._run_custom_processor(
                file_path=file_path,
                file_url=file_url,
                options=options,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def run_custom_pipeline(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[CustomProcessorOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """Execute a custom processor on a document (sync version)

        .. deprecated::
            Use run_agent() with AgentOptions(processor="cp_XXXXX") instead.
        """
        warnings.warn(
            "run_custom_pipeline() and run_custom_processor() are deprecated. "
            "Use run_agent() with AgentOptions(processor='cp_XXXXX') instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return self._run_async(
            self._async_client._run_custom_processor(
                file_path=file_path,
                file_url=file_url,
                options=options,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def track_changes(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[TrackChangesOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[ConversionResult, FileResult]:
        """
        Extract and display tracked changes from DOCX documents (sync version)

        Args:
            file_path: Path to the DOCX file
            file_url: URL of the DOCX file
            options: Track changes options
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        return self._run_async(
            self._async_client.track_changes(
                file_path=file_path,
                file_url=file_url,
                options=options,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def create_document(
        self,
        markdown: str,
        output_format: str = "docx",
        webhook_url: Optional[str] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        processing_location: Optional[str] = None,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[CreateDocumentResult, FileResult]:
        """
        Create a DOCX document from markdown (sync version)

        Args:
            markdown: The markdown content to convert to a document
            output_format: Output format (currently only 'docx')
            webhook_url: Optional webhook URL for completion notification
            save_output: Optional path to save the output file
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        return self._run_async(
            self._async_client.create_document(
                markdown=markdown,
                output_format=output_format,
                webhook_url=webhook_url,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
                processing_location=processing_location,
            )
        )

    def ocr(
        self,
        file_path: Union[str, Path],
        options: Optional[ProcessingOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[OCRResult, FileResult]:
        """Perform OCR on a document (sync version)

        .. deprecated::
            The /ocr endpoint is deprecated. Use convert() instead.
        """
        return self._run_async(
            self._async_client.ocr(
                file_path=file_path,
                options=options,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def redact(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[RedactOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> RedactResult:
        """Redact a PDF or image. Inspect verdict/failing_checks before use.

        A failed verification can still return a PDF and incur a charge.
        save_output saves any available PDF, including failed verification.
        """
        return self._run_async(
            self._async_client.redact(
                file_path=file_path,
                file_url=file_url,
                options=options,
                save_output=save_output,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def get_redaction_presets(self) -> Dict[str, Any]:
        """Get built-in redaction preset IDs, labels, and specifications."""
        return self._run_async(self._async_client.get_redaction_presets())

    def fill(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[FormFillingOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[FormFillingResult, FileResult]:
        """
        Fill PDF or image forms with provided field data (sync version)

        Args:
            file_path: Path to the file to fill
            file_url: URL of the file to fill
            options: Form filling options (must include field_data)
            save_output: Optional path to save output files
            stream_response_to: Optional path to stream raw JSON response to disk
            max_polls: Maximum number of polling attempts
            poll_interval: Seconds between polling attempts
            on_progress: Optional callback for increasing estimated percentages (0-100).
        """
        return self._run_async(
            self._async_client.fill(
                file_path=file_path,
                file_url=file_url,
                options=options,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def run_agent(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[AgentOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[AgentResult, FileResult]:
        """Run a published agent processor on a document (sync version)"""
        return self._run_async(
            self._async_client.run_agent(
                file_path=file_path,
                file_url=file_url,
                options=options,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def form_fields(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[FormFieldsOptions] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[FormFieldsResult, FileResult]:
        """Find the fillable fields in a PDF or image (sync version)"""
        return self._run_async(
            self._async_client.form_fields(
                file_path=file_path,
                file_url=file_url,
                options=options,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def submit_convert(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[ConvertOptions] = None,
    ) -> SubmittedRequest:
        """Submit a convert() request and return without waiting for it (sync version).

        See AsyncDatalabClient.submit_convert().
        """
        return self._run_async(
            self._async_client.submit_convert(
                file_path=file_path, file_url=file_url, options=options
            )
        )

    def submit_extract(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[ExtractOptions] = None,
    ) -> SubmittedRequest:
        """Submit an extract() request and return without waiting for it (sync version).

        See AsyncDatalabClient.submit_extract().
        """
        return self._run_async(
            self._async_client.submit_extract(
                file_path=file_path, file_url=file_url, options=options
            )
        )

    def submit_segment(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[SegmentOptions] = None,
    ) -> SubmittedRequest:
        """Submit a segment() request and return without waiting for it (sync version).

        See AsyncDatalabClient.submit_segment().
        """
        return self._run_async(
            self._async_client.submit_segment(
                file_path=file_path, file_url=file_url, options=options
            )
        )

    def submit_agent(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[AgentOptions] = None,
    ) -> SubmittedRequest:
        """Submit a run_agent() request and return without waiting for it (sync version).

        See AsyncDatalabClient.submit_agent().
        """
        return self._run_async(
            self._async_client.submit_agent(
                file_path=file_path, file_url=file_url, options=options
            )
        )

    def submit_track_changes(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[TrackChangesOptions] = None,
    ) -> SubmittedRequest:
        """Submit a track_changes() request and return without waiting for it (sync version).

        See AsyncDatalabClient.submit_track_changes().
        """
        return self._run_async(
            self._async_client.submit_track_changes(
                file_path=file_path, file_url=file_url, options=options
            )
        )

    def submit_create_document(
        self,
        markdown: str,
        output_format: str = "docx",
        webhook_url: Optional[str] = None,
        processing_location: Optional[str] = None,
    ) -> SubmittedRequest:
        """Submit a create_document() request and return without waiting for it (sync version).

        See AsyncDatalabClient.submit_create_document().
        """
        return self._run_async(
            self._async_client.submit_create_document(
                markdown,
                output_format=output_format,
                webhook_url=webhook_url,
                processing_location=processing_location,
            )
        )

    def submit_fill(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[FormFillingOptions] = None,
    ) -> SubmittedRequest:
        """Submit a fill() request and return without waiting for it (sync version).

        See AsyncDatalabClient.submit_fill().
        """
        return self._run_async(
            self._async_client.submit_fill(
                file_path=file_path, file_url=file_url, options=options
            )
        )

    def submit_form_fields(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[FormFieldsOptions] = None,
    ) -> SubmittedRequest:
        """Submit a form_fields() request and return without waiting for it (sync version).

        See AsyncDatalabClient.submit_form_fields().
        """
        return self._run_async(
            self._async_client.submit_form_fields(
                file_path=file_path, file_url=file_url, options=options
            )
        )

    def submit_redact(
        self,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        options: Optional[RedactOptions] = None,
    ) -> SubmittedRequest:
        """Submit a redact() request and return without waiting for it (sync version).

        See AsyncDatalabClient.submit_redact().
        """
        return self._run_async(
            self._async_client.submit_redact(
                file_path=file_path, file_url=file_url, options=options
            )
        )

    def generate_extraction_schemas(
        self,
        checkpoint_id: str,
        webhook_url: Optional[str] = None,
        processing_location: Optional[str] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
    ) -> ExtractionSchemaSuggestions:
        """Suggest extraction schemas for a parsed document (sync version)"""
        return self._run_async(
            self._async_client.generate_extraction_schemas(
                checkpoint_id=checkpoint_id,
                webhook_url=webhook_url,
                processing_location=processing_location,
                max_polls=max_polls,
                poll_interval=poll_interval,
            )
        )

    def get_result(
        self,
        request_id_or_check_url: str,
        endpoint: Optional[str] = None,
        save_output: Optional[Union[str, Path]] = None,
        stream_response_to: Optional[Union[str, Path]] = None,
        max_polls: int = 300,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> Union[
        ConversionResult,
        AgentResult,
        CreateDocumentResult,
        FormFillingResult,
        FormFieldsResult,
        OCRResult,
        RedactResult,
        FileResult,
    ]:
        """Wait for the result of a request that was already submitted (sync version).

        See AsyncDatalabClient.get_result().
        """
        return self._run_async(
            self._async_client.get_result(
                request_id_or_check_url,
                endpoint=endpoint,
                save_output=save_output,
                stream_response_to=stream_response_to,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def check_status(
        self,
        request_id_or_check_url: str,
        endpoint: Optional[str] = None,
    ) -> RequestStatus:
        """Check whether a submitted request has finished, without its result (sync version).

        See AsyncDatalabClient.check_status().
        """
        return self._run_async(
            self._async_client.check_status(request_id_or_check_url, endpoint=endpoint)
        )

    def delete_result(self, request_id: str) -> Dict[str, Any]:
        """Delete the stored result of a finished request (sync version)"""
        return self._run_async(self._async_client.delete_result(request_id=request_id))

    # File upload methods (sync)
    def upload_files(
        self,
        file_paths: Union[str, Path, list[Union[str, Path]]],
        processing_location: Optional[str] = None,
        *,
        max_concurrency: int = 5,
    ) -> Union[UploadedFileMetadata, list[UploadedFileMetadata]]:
        """
        Upload one or more files to Datalab storage (sync version)

        This method handles the complete upload flow for each file:
        1. Request a presigned upload URL
        2. Upload the file to the presigned URL
        3. Confirm the upload with the API

        Files stream from disk, with at most max_concurrency uploads in flight.
        Results preserve the input order.

        Args:
            file_paths: Single file path or list of file paths to upload
            max_concurrency: Maximum concurrent uploads (default: 5, minimum: 1)
            processing_location: Optional residency region, e.g. "eu"

        Returns:
            If single file: UploadedFileMetadata object
            If multiple files: List of UploadedFileMetadata objects

        Example:
            # Upload single file
            metadata = client.upload_files("document.pdf")

            # Upload multiple files
            metadatas = client.upload_files(["doc1.pdf", "doc2.pdf"])
        """
        return self._run_async(
            self._async_client.upload_files(
                file_paths=file_paths,
                processing_location=processing_location,
                max_concurrency=max_concurrency,
            )
        )

    def list_files(
        self,
        limit: int = 50,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """
        List uploaded files for the authenticated user's team (sync version)

        Args:
            limit: Maximum number of files to return (default: 50)
            offset: Offset for pagination (default: 0)

        Returns:
            Dictionary containing:
                - files: List of UploadedFileMetadata objects
                - total: Total number of files
                - limit: Limit used
                - offset: Offset used
        """
        return self._run_async(
            self._async_client.list_files(limit=limit, offset=offset)
        )

    def get_file_metadata(
        self,
        file_id: Union[int, str],
    ) -> UploadedFileMetadata:
        """
        Get metadata for an uploaded file (sync version)

        Args:
            file_id: The integer file_id from upload_files() or list_files(); a hashid is not accepted

        Returns:
            UploadedFileMetadata object with file information
        """
        return self._run_async(self._async_client.get_file_metadata(file_id=file_id))

    def get_file_download_url(
        self,
        file_id: Union[int, str],
        expires_in: int = 3600,
    ) -> Dict[str, Any]:
        """
        Generate presigned URL for downloading a file (sync version)

        Args:
            file_id: The integer file_id from upload_files() or list_files(); a hashid is not accepted
            expires_in: URL expiry time in seconds (default: 3600, max: 86400)

        Returns:
            Dictionary containing:
                - download_url: Presigned URL for downloading the file
                - expires_in: URL expiry time in seconds
                - file_id: File ID
                - original_filename: Original filename
        """
        return self._run_async(
            self._async_client.get_file_download_url(
                file_id=file_id, expires_in=expires_in
            )
        )

    def delete_file(
        self,
        file_id: Union[int, str],
    ) -> Dict[str, Any]:
        """
        Delete an uploaded file (sync version)

        Removes the file from both storage and the database.

        Args:
            file_id: The integer file_id from upload_files() or list_files(); a hashid is not accepted

        Returns:
            Dictionary containing:
                - success: Whether the deletion was successful
                - message: Confirmation message
        """
        return self._run_async(self._async_client.delete_file(file_id=file_id))

    # --- Extraction Schema methods (sync) ---

    def create_extraction_schema(
        self,
        name: str,
        schema_json: Dict[str, Any],
        description: Optional[str] = None,
    ) -> ExtractionSchema:
        """Create a new extraction schema (sync version)"""
        return self._run_async(
            self._async_client.create_extraction_schema(
                name=name,
                schema_json=schema_json,
                description=description,
            )
        )

    def list_extraction_schemas(
        self,
        limit: int = 50,
        offset: int = 0,
        include_archived: bool = False,
    ) -> Dict[str, Any]:
        """List extraction schemas (sync version)"""
        return self._run_async(
            self._async_client.list_extraction_schemas(
                limit=limit,
                offset=offset,
                include_archived=include_archived,
            )
        )

    def get_extraction_schema(self, schema_id: str) -> ExtractionSchema:
        """Get an extraction schema by ID (sync version)"""
        return self._run_async(
            self._async_client.get_extraction_schema(schema_id=schema_id)
        )

    def update_extraction_schema(
        self,
        schema_id: str,
        name: Optional[str] = None,
        description: Optional[str] = None,
        schema_json: Optional[Dict[str, Any]] = None,
        archived: Optional[bool] = None,
        create_new_version: bool = False,
    ) -> ExtractionSchema:
        """Update an extraction schema (sync version)"""
        return self._run_async(
            self._async_client.update_extraction_schema(
                schema_id=schema_id,
                name=name,
                description=description,
                schema_json=schema_json,
                archived=archived,
                create_new_version=create_new_version,
            )
        )

    def delete_extraction_schema(self, schema_id: str) -> ExtractionSchema:
        """Delete (archive) an extraction schema (sync version)"""
        return self._run_async(
            self._async_client.delete_extraction_schema(schema_id=schema_id)
        )

    # --- Pipeline methods (sync) ---

    def create_pipeline(
        self, steps: list[PipelineProcessor], reuse_draft: bool = False
    ) -> PipelineConfig:
        """Create a new pipeline (sync version)"""
        return self._run_async(
            self._async_client.create_pipeline(steps=steps, reuse_draft=reuse_draft)
        )

    def list_pipelines(
        self,
        saved_only: bool = True,
        include_archived: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """List pipelines (sync version)"""
        return self._run_async(
            self._async_client.list_pipelines(
                saved_only=saved_only,
                include_archived=include_archived,
                limit=limit,
                offset=offset,
            )
        )

    def get_pipeline(self, pipeline_id: str) -> PipelineConfig:
        """Get a pipeline by ID (sync version)"""
        return self._run_async(self._async_client.get_pipeline(pipeline_id=pipeline_id))

    def update_pipeline(
        self, pipeline_id: str, steps: list[PipelineProcessor]
    ) -> PipelineConfig:
        """Update pipeline steps (sync version)"""
        return self._run_async(
            self._async_client.update_pipeline(pipeline_id=pipeline_id, steps=steps)
        )

    def save_pipeline(self, pipeline_id: str, name: str = "") -> PipelineConfig:
        """Save and name a pipeline (sync version)"""
        return self._run_async(
            self._async_client.save_pipeline(pipeline_id=pipeline_id, name=name)
        )

    def archive_pipeline(self, pipeline_id: str) -> Dict[str, Any]:
        """Archive a pipeline (sync version)"""
        return self._run_async(
            self._async_client.archive_pipeline(pipeline_id=pipeline_id)
        )

    def unarchive_pipeline(self, pipeline_id: str) -> Dict[str, Any]:
        """Unarchive a pipeline (sync version)"""
        return self._run_async(
            self._async_client.unarchive_pipeline(pipeline_id=pipeline_id)
        )

    def create_pipeline_version(
        self,
        pipeline_id: str,
        description: Optional[str] = None,
    ) -> PipelineVersion:
        """Create a pipeline version snapshot (sync version)"""
        return self._run_async(
            self._async_client.create_pipeline_version(
                pipeline_id=pipeline_id,
                description=description,
            )
        )

    def list_pipeline_versions(self, pipeline_id: str) -> Dict[str, Any]:
        """List pipeline versions (sync version)"""
        return self._run_async(
            self._async_client.list_pipeline_versions(pipeline_id=pipeline_id)
        )

    def discard_pipeline_draft(
        self,
        pipeline_id: str,
        version: Optional[int] = None,
    ) -> PipelineConfig:
        """Replace the draft's steps with a published version's steps (sync version)

        Without version, the draft goes back to the active version. With
        version=N, it gets version N's steps and N becomes the active version,
        which runs that don't pin a version use.
        """
        return self._run_async(
            self._async_client.discard_pipeline_draft(
                pipeline_id=pipeline_id,
                version=version,
            )
        )

    def get_pipeline_step_types(self) -> Dict[str, Any]:
        """List every Step type a pipeline can use (sync version)"""
        return self._run_async(self._async_client.get_pipeline_step_types())

    def validate_pipeline_steps(
        self,
        steps: list[PipelineProcessor | Dict[str, Any]],
        pipeline_id: Optional[str] = None,
        new_pipeline: bool = False,
    ) -> Dict[str, Any]:
        """Check Steps without saving them (sync version)"""
        return self._run_async(
            self._async_client.validate_pipeline_steps(
                steps=steps,
                pipeline_id=pipeline_id,
                new_pipeline=new_pipeline,
            )
        )

    def get_pipeline_rate(self, pipeline_id: str) -> Dict[str, Any]:
        """Get pipeline per-page rate (sync version)"""
        return self._run_async(
            self._async_client.get_pipeline_rate(pipeline_id=pipeline_id)
        )

    def run_pipeline(
        self,
        pipeline_id: str,
        file_path: Optional[Union[str, Path]] = None,
        file_url: Optional[str] = None,
        page_range: Optional[str] = None,
        output_format: Optional[str] = None,
        skip_cache: bool = False,
        webhook_url: Optional[str] = None,
        version: Optional[int] = None,
        max_polls: int = 1,
        poll_interval: int = 1,
        checkpoint_id: Optional[str] = None,
        processing_location: Optional[str] = None,
        on_progress: Optional[ProgressCallback] = None,
    ) -> PipelineExecution:
        """Execute a pipeline on a file (sync version)"""
        return self._run_async(
            self._async_client.run_pipeline(
                pipeline_id=pipeline_id,
                file_path=file_path,
                file_url=file_url,
                page_range=page_range,
                output_format=output_format,
                skip_cache=skip_cache,
                webhook_url=webhook_url,
                version=version,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
                checkpoint_id=checkpoint_id,
                processing_location=processing_location,
            )
        )

    def get_pipeline_execution(
        self,
        execution_id: str,
        max_polls: int = 1,
        poll_interval: int = 1,
        on_progress: Optional[ProgressCallback] = None,
    ) -> PipelineExecution:
        """Get pipeline execution status (sync version)"""
        return self._run_async(
            self._async_client.get_pipeline_execution(
                execution_id=execution_id,
                max_polls=max_polls,
                poll_interval=poll_interval,
                on_progress=on_progress,
            )
        )

    def list_pipeline_executions(
        self,
        pipeline_id: str,
        limit: int = 20,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """List pipeline executions (sync version)"""
        return self._run_async(
            self._async_client.list_pipeline_executions(
                pipeline_id=pipeline_id,
                limit=limit,
                offset=offset,
            )
        )

    def get_step_result(self, execution_id: str, step_index: int) -> Dict[str, Any]:
        """Get a pipeline execution step result (sync version)"""
        return self._run_async(
            self._async_client.get_step_result(
                execution_id=execution_id,
                step_index=step_index,
            )
        )

    # --- Custom Processor Management methods (sync) ---

    def list_custom_processors(
        self, limit: int = 50, offset: int = 0
    ) -> Dict[str, Any]:
        """Deprecated (sync version of AsyncDatalabClient.list_custom_processors).

        Args:
            limit: Maximum number to return (default: 50)
            offset: Offset for pagination (default: 0)
        """
        _warn_custom_processor_management("list_custom_processors")
        return self._run_async(
            self._async_client._list_custom_processors(limit=limit, offset=offset)
        )

    def get_custom_processor_status(self, lookup_key: str) -> Dict[str, Any]:
        """Deprecated (sync version of AsyncDatalabClient.get_custom_processor_status).

        Args:
            lookup_key: The lookup key returned when the processor was submitted
        """
        _warn_custom_processor_management("get_custom_processor_status")
        return self._run_async(
            self._async_client._get_custom_processor_status(lookup_key=lookup_key)
        )

    def list_custom_processor_versions(self, processor_id: str) -> Dict[str, Any]:
        """Deprecated (sync version of AsyncDatalabClient.list_custom_processor_versions).

        Args:
            processor_id: Processor ID (cp_XXXXX)
        """
        _warn_custom_processor_management("list_custom_processor_versions")
        return self._run_async(
            self._async_client._list_custom_processor_versions(
                processor_id=processor_id
            )
        )

    def set_active_processor_version(
        self, processor_id: str, version: int
    ) -> Dict[str, Any]:
        """Deprecated (sync version of AsyncDatalabClient.set_active_processor_version).

        Args:
            processor_id: Processor ID (cp_XXXXX)
            version: Version number to activate
        """
        _warn_custom_processor_management("set_active_processor_version")
        return self._run_async(
            self._async_client._set_active_processor_version(
                processor_id=processor_id,
                version=version,
            )
        )

    def archive_custom_processor(self, processor_id: str) -> Dict[str, Any]:
        """Deprecated (sync version of AsyncDatalabClient.archive_custom_processor).

        Args:
            processor_id: Processor ID (cp_XXXXX)
        """
        _warn_custom_processor_management("archive_custom_processor")
        return self._run_async(
            self._async_client._archive_custom_processor(processor_id=processor_id)
        )

    # --- Comparison methods (sync; open beta, the API may change) ---

    def create_comparison(
        self,
        pipeline_id: str,
        *,
        file_ids: Optional[list[int]] = None,
        collection_id: Optional[int] = None,
        variants: Optional[list[ComparisonVariant]] = None,
        version: Optional[int] = None,
    ) -> Comparison:
        """Run and compare pipeline variants (sync version). Open beta: the API may change."""
        return self._run_async(
            self._async_client.create_comparison(
                pipeline_id,
                file_ids=file_ids,
                collection_id=collection_id,
                variants=variants,
                version=version,
            )
        )

    def get_comparison(self, comparison_id: int) -> Comparison:
        """Get a comparison's status and results (sync version). Open beta: the API may change."""
        return self._run_async(self._async_client.get_comparison(comparison_id))

    def list_comparisons(
        self,
        pipeline_id: Optional[str] = None,
        collection_id: Optional[int] = None,
        limit: int = 20,
        offset: int = 0,
    ) -> ComparisonList:
        """List the team's comparisons (sync version). Open beta: the API may change."""
        return self._run_async(
            self._async_client.list_comparisons(
                pipeline_id=pipeline_id,
                collection_id=collection_id,
                limit=limit,
                offset=offset,
            )
        )

    def get_comparison_differences(
        self, comparison_id: int, file_id: int
    ) -> ComparisonDifferences:
        """Get one document's differences (sync version). Open beta: the API may change."""
        return self._run_async(
            self._async_client.get_comparison_differences(comparison_id, file_id)
        )

    def wait_for_comparison(
        self,
        comparison_id: int,
        *,
        poll_interval: int = 10,
        timeout: int = 7200,
    ) -> Comparison:
        """Poll until the comparison completes or fails (sync version). Open beta: the API may change."""
        return self._run_async(
            self._async_client.wait_for_comparison(
                comparison_id,
                poll_interval=poll_interval,
                timeout=timeout,
            )
        )

    # --- Deprecated Eval methods (sync, SDK 0.10.0): use the comparison methods ---

    def create_eval(
        self,
        pipeline_id: str,
        *,
        file_ids: Optional[list[int]] = None,
        collection_id: Optional[int] = None,
        variants: Optional[list[ComparisonVariant]] = None,
        version: Optional[int] = None,
    ) -> Comparison:
        """Deprecated: use create_comparison()."""
        _warn_eval_renamed("create_eval", "create_comparison")
        return self.create_comparison(
            pipeline_id,
            file_ids=file_ids,
            collection_id=collection_id,
            variants=variants,
            version=version,
        )

    def get_eval(self, eval_id: int) -> Comparison:
        """Deprecated: use get_comparison()."""
        _warn_eval_renamed("get_eval", "get_comparison")
        return self.get_comparison(eval_id)

    def list_evals(
        self,
        pipeline_id: Optional[str] = None,
        collection_id: Optional[int] = None,
        limit: int = 20,
        offset: int = 0,
    ) -> ComparisonList:
        """Deprecated: use list_comparisons()."""
        _warn_eval_renamed("list_evals", "list_comparisons")
        return self.list_comparisons(
            pipeline_id=pipeline_id,
            collection_id=collection_id,
            limit=limit,
            offset=offset,
        )

    def get_eval_differences(self, eval_id: int, file_id: int) -> ComparisonDifferences:
        """Deprecated: use get_comparison_differences()."""
        _warn_eval_renamed("get_eval_differences", "get_comparison_differences")
        return self.get_comparison_differences(eval_id, file_id)

    def wait_for_eval(
        self,
        eval_id: int,
        *,
        poll_interval: int = 10,
        timeout: int = 7200,
    ) -> Comparison:
        """Deprecated: use wait_for_comparison()."""
        _warn_eval_renamed("wait_for_eval", "wait_for_comparison")
        return self.wait_for_comparison(
            eval_id, poll_interval=poll_interval, timeout=timeout
        )
