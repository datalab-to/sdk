"""
Datalab SDK exceptions
"""

from typing import Any, Optional


class DatalabError(Exception):
    """Base exception for Datalab SDK errors.

    Attributes:
        request_id: The request ID, when a document-processing method or
            get_result() fails after the API accepted the request. Pass
            check_url to get_result() to fetch the result without submitting
            the document again. For run_pipeline(), the execution ID.
        check_url: The URL that returns the request's status and result.
        retryable: True when making the same call again later may succeed
            and is safe. For a status check or a result download
            (check_status(), get_result()), that is a timeout, a dropped
            connection, HTTP 408 or 429, or a 5xx. For a call that sends
            something, such as a submit_* method, it is only HTTP 429 or
            503, which mean the API did not accept the request: after a
            timeout or another error the API may have accepted it, and
            sending it again would charge for it twice.
        undeleted_file_id: When upload_files() fails after the API created
            the file's record, the record's ID, unless the SDK deleted it.
            For one file the SDK tries to delete the record and clears this
            when the API confirms the delete; for several files it does not
            try. Check the record and delete it with delete_file(). None when
            no file record is involved.
    """

    request_id: Optional[str] = None
    check_url: Optional[str] = None
    undeleted_file_id: Optional[int] = None
    # Set where the SDK knows more than the error's type, such as on a
    # submission.
    _retryable: Optional[bool] = None

    @property
    def retryable(self) -> bool:
        if self._retryable is not None:
            return self._retryable
        return self._retryable_for_a_read()

    def _retryable_for_a_read(self) -> bool:
        return False


class DatalabAPIError(DatalabError):
    """Exception raised when the API returns an error response.

    Attributes:
        status_code: The HTTP status code, or None when no response said
            why the request failed, such as a connection error.
        response_data: The parsed JSON error body, when the API sent one.
    """

    def __init__(
        self,
        message: str,
        status_code: Optional[int] = None,
        response_data: Optional[Any] = None,
        *,
        connection_error: bool = False,
    ):
        super().__init__(message)
        self.status_code = status_code
        self.response_data = response_data
        self._connection_error = connection_error

    def _retryable_for_a_read(self) -> bool:
        if self.status_code is None:
            return self._connection_error
        return _retryable_status(self.status_code)


class DatalabAuthenticationError(DatalabAPIError):
    """The API rejected the API key (HTTP 401 or 403)."""

    pass


class DatalabPaymentRequiredError(DatalabAPIError):
    """The request needs payment (HTTP 402).

    The API sends this when the account is out of credit, when an API key
    is over its spend limit, or when a plan limit is reached.
    """

    pass


class DatalabNotFoundError(DatalabAPIError):
    """The resource does not exist or has expired (HTTP 404)."""

    pass


class DatalabRateLimitError(DatalabAPIError):
    """The API rate limit was hit (HTTP 429).

    The SDK retries a 429 with backoff before it raises this error.
    """

    pass


class DatalabServerError(DatalabAPIError):
    """The API had a server error (HTTP 5xx)."""

    pass


class DatalabProcessingError(DatalabAPIError):
    """The API reported that the request failed while it was not complete,
    for example an on-prem request that expired, or a request the API
    rejected for the team's page quota after accepting it (an HTTP 429 on
    the poll). Polling it again does not help. A request that finishes with success=False is not an error: its
    result has success and error.

    status_code is the HTTP status of the poll response.
    """

    def _retryable_for_a_read(self) -> bool:
        return False


class DatalabResponseError(DatalabAPIError):
    """The API sent a response the SDK cannot read: a successful response
    that is not JSON, such as a sign-in page's HTML after a redirect, or a status response with no
    status, a compressed body, or more than check_status() reads before a
    finished status. status_code is the HTTP status of that response.
    """

    def _retryable_for_a_read(self) -> bool:
        return False


class DatalabTimeoutError(DatalabError):
    """A request or the polling budget timed out.

    When request_id is None, the submission itself timed out, and the API
    may still have accepted the request. Otherwise the subclass says what
    happened to the request:

    - DatalabPollingTimeoutError: the request is still running.
    - DatalabTransferTimeoutError: the result timed out while it downloaded.
    """

    def _retryable_for_a_read(self) -> bool:
        return True


class DatalabTransferTimeoutError(DatalabTimeoutError):
    """The result timed out while it downloaded. The request has finished.

    The SDK does not retry this error: the timeout limits each whole
    request, so a result too large to download within it would time out
    again. Raise the client's timeout and call get_result().
    """

    def _retryable_for_a_read(self) -> bool:
        return False


class DatalabPollingTimeoutError(DatalabTimeoutError):
    """The polling budget (max_polls * poll_interval) ran out before the
    request finished. The request keeps running on the server and is
    charged; call get_result() to wait for it again.

    Attributes:
        status: The status of the last poll, for example "processing".
        progress_percent: The estimated progress of the last poll, if any.
    """

    def __init__(
        self,
        message: str,
        status: Optional[str] = None,
        progress_percent: Optional[int] = None,
    ):
        super().__init__(message)
        self.status = status
        self.progress_percent = progress_percent

    def _retryable_for_a_read(self) -> bool:
        # Calling a processing method again would submit the document again.
        return False


class DatalabFileError(DatalabError):
    """Exception raised when there's an issue with file operations"""

    pass


class DatalabValidationError(DatalabError, ValueError):
    """Exception raised when input validation fails.

    This class is also a ValueError, so existing `except ValueError`
    handlers continue to catch it.
    """

    pass


def _retryable_status(status_code: int) -> bool:
    """Whether a read that got this HTTP status may succeed later: 408, 429
    or a 5xx."""
    return status_code in (408, 429) or status_code >= 500


def api_error_for_status(
    message: str,
    status_code: Optional[int] = None,
    response_data: Optional[Any] = None,
) -> DatalabAPIError:
    """Return the DatalabAPIError subclass that matches an HTTP status code."""
    if status_code in (401, 403):
        cls = DatalabAuthenticationError
    elif status_code == 402:
        cls = DatalabPaymentRequiredError
    elif status_code == 404:
        cls = DatalabNotFoundError
    elif status_code == 429:
        cls = DatalabRateLimitError
    elif status_code is not None and status_code >= 500:
        cls = DatalabServerError
    else:
        cls = DatalabAPIError
    return cls(message, status_code, response_data)
