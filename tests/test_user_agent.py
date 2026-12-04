"""The User-Agent the clients send, with and without an integration suffix."""

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from datalab_sdk import AsyncDatalabClient, DatalabClient, DatalabValidationError
from datalab_sdk.settings import settings

_SDK = f"datalab-python-sdk/{settings.VERSION}"


def _app(seen):
    async def poll(request):
        seen.append(("api", request.headers.get("User-Agent")))
        return web.json_response(
            {
                "status": "complete",
                "success": True,
                "result_url": str(request.url.with_path("/signed").with_query({})),
            }
        )

    async def signed(request):
        seen.append(("signed", request.headers.get("User-Agent")))
        return web.json_response(
            {"status": "complete", "success": True, "markdown": "# x"}
        )

    app = web.Application()
    app.router.add_get("/api/v1/convert/{request_id}", poll)
    app.router.add_get("/signed", signed)
    return app


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "suffix,expected",
    [
        (None, _SDK),
        (
            "apache-airflow-providers-datalab/1.0.0",
            f"{_SDK} apache-airflow-providers-datalab/1.0.0",
        ),
        ("  my-app/2.0  ", f"{_SDK} my-app/2.0"),
    ],
)
async def test_requests_and_signed_downloads_send_the_user_agent(suffix, expected):
    seen = []
    async with TestServer(_app(seen)) as server:
        url = str(server.make_url(""))
        async with AsyncDatalabClient(
            api_key="local-test-only", base_url=url, user_agent_suffix=suffix
        ) as client:
            result = await client.get_result("req-1", endpoint="convert")

    assert result.markdown == "# x"
    assert seen == [("api", expected), ("signed", expected)]


def test_the_sync_client_passes_the_suffix_on():
    client = DatalabClient(api_key="local-test-only", user_agent_suffix="my-app/2.0")
    assert client._async_client._user_agent == f"{_SDK} my-app/2.0"


@pytest.mark.parametrize(
    "suffix", ["", "   ", "my-app/1.0\r\nX-Injected: 1", "app/é", 7]
)
def test_an_unusable_suffix_is_rejected(suffix):
    with pytest.raises(DatalabValidationError, match="user_agent_suffix"):
        AsyncDatalabClient(api_key="local-test-only", user_agent_suffix=suffix)
