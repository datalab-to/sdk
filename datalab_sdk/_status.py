"""The bounded reader behind check_status().

check_status() needs four top-level fields of a status response. An API
that does not support include_result=false sends the whole result, which can
be gigabytes, before success and error. This reader never reads more than
READ_LIMIT bytes of a body, and the caller turns off automatic decompression,
so the limit counts the bytes received.
"""

from dataclasses import dataclass
from typing import Optional

import aiohttp
import ijson

READ_LIMIT = 1024 * 1024
_CHUNK = 64 * 1024


class StatusBodyError(Exception):
    """The status body was compressed, invalid JSON, had no status, or was
    too large without a finished status."""


class ProcessingFailed(Exception):
    """The API reported success=False for a request that is not complete."""


@dataclass
class StatusFields:
    """A status snapshot. read_status() returns it normalized: success and
    error are None while the request runs, and None for a finished request
    whose body reached READ_LIMIT before they arrived (outcome unknown)."""

    status: Optional[str] = None
    success: Optional[bool] = None
    error: Optional[str] = None
    progress_percent: Optional[int] = None
    _error_seen: bool = False

    def _feed(self, events) -> None:
        for prefix, event, value in events:
            if prefix == "status" and event == "string":
                self.status = value
            elif prefix == "success" and event == "boolean":
                self.success = value
            elif prefix == "error" and event in ("string", "null"):
                self.error = value
                self._error_seen = True
            elif prefix == "progress_percent" and event == "number":
                self.progress_percent = value if type(value) is int else None

    def _normalized(self, outcome_known: bool) -> "StatusFields":
        if self.status is None:
            raise StatusBodyError("the response has no status")
        if self.status != "complete" and self.success is False:
            raise ProcessingFailed(self.error or "Unknown error")
        if self.status != "complete" or not outcome_known:
            self.success = self.error = None
        elif self.success is None:
            self.success = True
        # Some routes send error="" for a success: report no error as None.
        self.error = self.error or None
        return self

    def _finished(self) -> bool:
        return (
            self.status == "complete"
            and self.success is not None
            and (self.success or self._error_seen)
        )


async def read_error_body(resp: aiohttp.ClientResponse) -> bytes:
    """At most READ_LIMIT bytes of an error body. A cut-off body still lets
    the caller raise the error for the status code."""
    try:
        return await resp.content.read(READ_LIMIT)
    except aiohttp.ClientError:
        return b""


async def read_status(resp: aiohttp.ClientResponse) -> StatusFields:
    """Read and normalize the status fields of a 2xx status response,
    reading at most READ_LIMIT bytes."""
    encoding = resp.headers.get("Content-Encoding", "identity").lower()
    if encoding != "identity":
        raise StatusBodyError(f"status response is {encoding}-encoded")

    fields = StatusFields()
    events = ijson.sendable_list()
    parser = ijson.parse_coro(events)
    remaining = READ_LIMIT
    try:
        while remaining > 0:
            chunk = await resp.content.read(min(_CHUNK, remaining))
            if not chunk:
                parser.close()
                fields._feed(events)
                return fields._normalized(outcome_known=True)
            remaining -= len(chunk)
            parser.send(chunk)
            fields._feed(events)
            del events[:]
            if fields._finished():
                return fields._normalized(outcome_known=True)
        # The budget is spent. A body of exactly READ_LIMIT bytes has ended.
        if await resp.content.read(1) == b"":
            parser.close()
            fields._feed(events)
            return fields._normalized(outcome_known=True)
    except ijson.JSONError as e:
        # ijson's message adds lines that point at the bad character.
        reason = str(e).splitlines()[0] if str(e) else type(e).__name__
        raise StatusBodyError(f"invalid JSON: {reason}") from e

    if fields.status != "complete":
        raise StatusBodyError(f"no finished status in the first {READ_LIMIT} bytes")
    return fields._normalized(outcome_known=False)
