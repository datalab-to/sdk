"""A failed upload deletes the file record it created, and names it on the
error when the delete is not confirmed."""

import asyncio

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from datalab_sdk import AsyncDatalabClient
from datalab_sdk.exceptions import (
    DatalabAPIError,
    DatalabError,
    DatalabFileError,
    DatalabServerError,
)


async def _upload(
    tmp_path,
    *,
    put=200,
    confirm=200,
    delete=200,
    delete_success=True,
    put_delay=0.0,
    timeout=30,
):
    """Upload one file against a fake API; return (error, deleted file IDs)."""
    deleted = []
    path = tmp_path / "doc.pdf"
    path.write_bytes(b"%PDF-1.4 test")

    async def sign(request):
        return web.json_response(
            {
                "file_id": 7,
                "upload_url": str(server.make_url("/storage/doc.pdf")),
                "reference": "datalab://file-7",
            }
        )

    async def store(request):
        await request.read()
        await asyncio.sleep(put_delay)
        return web.Response(status=put)

    async def confirm_upload(request):
        if confirm != 200:
            return web.json_response(
                {"detail": "File not found in storage."}, status=confirm
            )
        return web.json_response({"created": None})

    async def delete_file(request):
        deleted.append(request.match_info["file_id"])
        if delete != 200:
            return web.json_response({"detail": "boom"}, status=delete)
        return web.json_response({"success": delete_success, "message": "deleted"})

    app = web.Application()
    app.router.add_post("/api/v1/files/upload", sign)
    app.router.add_put("/storage/doc.pdf", store)
    app.router.add_get("/api/v1/files/{file_id}/confirm", confirm_upload)
    app.router.add_delete("/api/v1/files/{file_id}", delete_file)
    async with TestServer(app) as server:
        async with AsyncDatalabClient(
            api_key="local-test-only",
            base_url=str(server.make_url("")),
            timeout=timeout,
        ) as client:
            try:
                await client.upload_files(path)
            except DatalabError as e:
                return e, deleted
    return None, deleted


@pytest.mark.asyncio
@pytest.mark.parametrize("status,retryable", [(503, True), (408, True), (403, False)])
async def test_a_failed_storage_upload_deletes_the_record(tmp_path, status, retryable):
    error, deleted = await _upload(tmp_path, put=status)

    assert isinstance(error, DatalabFileError)
    assert error.retryable is retryable
    assert error.undeleted_file_id is None
    assert deleted == ["7"]


@pytest.mark.asyncio
async def test_a_storage_upload_that_times_out_is_not_retryable(tmp_path):
    """The timeout limits the whole upload, so the same file would time out
    again: raise the timeout instead."""
    error, deleted = await _upload(tmp_path, put_delay=1.0, timeout=0.3)

    assert isinstance(error, DatalabFileError)
    assert error.retryable is False
    assert "raise timeout" in str(error)
    assert error.undeleted_file_id is None


@pytest.mark.asyncio
async def test_a_failed_confirm_keeps_its_status_and_deletes_the_record(tmp_path):
    error, deleted = await _upload(tmp_path, confirm=400)

    assert type(error) is DatalabAPIError
    assert error.status_code == 400 and error.retryable is False
    assert error.undeleted_file_id is None
    assert deleted == ["7"]


@pytest.mark.asyncio
async def test_a_failed_delete_raises_the_original_error(tmp_path):
    error, deleted = await _upload(tmp_path, confirm=500, delete=500)

    assert isinstance(error, DatalabServerError) and error.status_code == 500
    assert error.undeleted_file_id == 7
    assert deleted


@pytest.mark.asyncio
async def test_a_delete_the_api_does_not_confirm_names_the_record(tmp_path):
    error, deleted = await _upload(tmp_path, put=503, delete_success=False)

    assert isinstance(error, DatalabFileError)
    assert error.undeleted_file_id == 7


def test_other_errors_have_no_file_record():
    assert DatalabAPIError("unauthorized", 401).undeleted_file_id is None


@pytest.mark.asyncio
async def test_a_failed_batch_names_the_record_and_stops_at_once(tmp_path):
    paths = [tmp_path / f"{name}.pdf" for name in ("bad", "slow", "never")]
    for path in paths:
        path.write_bytes(b"%PDF-1.4 test")
    signed, deleted = [], []

    async def sign(request):
        name = (await request.json())["filename"]
        signed.append(name)
        return web.json_response(
            {
                "file_id": len(signed),
                "upload_url": str(server.make_url(f"/storage/{name}")),
                "reference": f"datalab://file-{len(signed)}",
            }
        )

    async def store(request):
        await request.read()
        if request.match_info["name"] == "bad.pdf":
            return web.Response(status=403)
        await asyncio.sleep(0.2)
        return web.Response()

    async def confirm_upload(request):
        return web.json_response({"created": None})

    async def delete_file(request):
        deleted.append(request.match_info["file_id"])
        return web.json_response({"success": True})

    app = web.Application()
    app.router.add_post("/api/v1/files/upload", sign)
    app.router.add_put("/storage/{name}", store)
    app.router.add_get("/api/v1/files/{file_id}/confirm", confirm_upload)
    app.router.add_delete("/api/v1/files/{file_id}", delete_file)
    async with TestServer(app) as server:
        async with AsyncDatalabClient(
            api_key="local-test-only", base_url=str(server.make_url(""))
        ) as client:
            with pytest.raises(DatalabFileError) as raised:
                await client.upload_files(paths, max_concurrency=2)

    assert raised.value.undeleted_file_id == signed.index("bad.pdf") + 1
    assert deleted == []  # the batch leaves the delete to the caller
    assert "never.pdf" not in signed
