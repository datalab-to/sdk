"""Branching pipelines: Step ids and inputs, outputs per end Step, and the Steps check."""

from unittest.mock import AsyncMock, patch

import pytest

from datalab_sdk import (
    AsyncDatalabClient,
    DatalabClient,
    PipelineExecutionOutput,
    PipelineProcessor,
)
from datalab_sdk.exceptions import DatalabValidationError

STEPS = [
    PipelineProcessor(
        type="segment",
        id="split",
        settings={
            "segmentation_schema": {
                "segments": [{"name": "main_document"}, {"name": "exhibit"}]
            }
        },
    ),
    PipelineProcessor(
        type="convert",
        id="read_main",
        input={"step": "split", "segment": "main_document"},
    ),
    PipelineProcessor(type="extract", id="facts", settings={"page_schema": {}}),
    PipelineProcessor(
        type="redact", id="redact", input={"step": "split", "segment": "exhibit"}
    ),
]

EXECUTION = {
    "execution_id": "pex_1",
    "pipeline_id": "pl_1",
    "pipeline_version": 1,
    "status": "completed",
    "steps": [
        {
            "step_index": 0,
            "step_type": "segment",
            "status": "completed",
            "step_id": "split",
        },
        {
            "step_index": 1,
            "step_type": "convert",
            "status": "completed",
            "step_id": "read_main",
        },
        {
            "step_index": 2,
            "step_type": "extract",
            "status": "completed",
            "step_id": "facts",
        },
        {
            "step_index": 3,
            "step_type": "redact",
            "status": "skipped",
            "step_id": "redact",
            "error_message": "No Segment named 'exhibit' was found.",
        },
    ],
    "outputs": {
        "facts": {
            "step_id": "facts",
            "step_index": 2,
            "step_type": "extract",
            "kind": "extraction",
            "route": ["main_document"],
            "status": "completed",
            "result_url": "https://x/2",
            "pages": 40,
        },
        "redact": {
            "step_id": "redact",
            "step_index": 3,
            "step_type": "redact",
            "kind": "redacted_file",
            "route": ["exhibit"],
            "status": "skipped",
            "reason": "No Segment named 'exhibit' was found.",
        },
    },
    "skipped_steps": {"redact": "No Segment named 'exhibit' was found."},
}


def test_a_step_sends_its_id_and_input_only_when_set():
    assert STEPS[1].to_dict() == {
        "type": "convert",
        "settings": {},
        "id": "read_main",
        "input": {"step": "split", "segment": "main_document"},
    }
    assert PipelineProcessor(type="convert").to_dict() == {
        "type": "convert",
        "settings": {},
    }


@pytest.mark.asyncio
async def test_create_pipeline_sends_the_tree_and_reads_its_outputs():
    outputs = [{"step_id": "facts", "route": ["main_document"], "kind": "extraction"}]
    async with AsyncDatalabClient(api_key="k") as client:
        with patch.object(client, "_make_request", new_callable=AsyncMock) as req:
            req.return_value = {"pipeline_id": "pl_1", "steps": [], "outputs": outputs}
            config = await client.create_pipeline(STEPS)
    sent = req.await_args.kwargs["json"]["steps"]
    assert [s.get("input") for s in sent] == [
        None,
        {"step": "split", "segment": "main_document"},
        None,
        {"step": "split", "segment": "exhibit"},
    ]
    assert config.outputs == outputs


def test_an_execution_reads_each_end_step_s_output():
    execution = AsyncDatalabClient._build_pipeline_execution(EXECUTION)
    assert list(execution.outputs) == ["facts", "redact"]
    facts = execution.outputs["facts"]
    assert isinstance(facts, PipelineExecutionOutput)
    assert (facts.status, facts.step_index, facts.route, facts.pages) == (
        "completed",
        2,
        ["main_document"],
        40,
    )
    assert execution.outputs["redact"].reason == "No Segment named 'exhibit' was found."
    assert execution.skipped_steps == {
        "redact": "No Segment named 'exhibit' was found."
    }
    assert execution.failed_steps is None
    assert [s.step_id for s in execution.steps] == [
        "split",
        "read_main",
        "facts",
        "redact",
    ]
    assert execution.to_dict()["outputs"]["facts"]["route"] == ["main_document"]


def test_a_chain_s_execution_has_no_outputs():
    chain = {
        k: v for k, v in EXECUTION.items() if k not in ("outputs", "skipped_steps")
    }
    execution = AsyncDatalabClient._build_pipeline_execution(chain)
    assert execution.outputs is None and execution.skipped_steps is None


@pytest.mark.asyncio
async def test_validate_pipeline_steps_posts_the_steps():
    async with AsyncDatalabClient(api_key="k") as client:
        with patch.object(client, "_make_request", new_callable=AsyncMock) as req:
            req.return_value = {"problems": [], "places": [], "runs": [], "outputs": []}
            await client.validate_pipeline_steps(STEPS, new_pipeline=True)
            assert req.await_args.args == ("POST", "/api/v1/pipelines/validate-steps")
            assert req.await_args.kwargs["json"]["new_pipeline"] is True
            assert req.await_args.kwargs["json"]["steps"][3]["id"] == "redact"
            await client.validate_pipeline_steps(
                [{"type": "convert"}], pipeline_id="pl_1"
            )
            assert req.await_args.kwargs["json"] == {
                "steps": [{"type": "convert"}],
                "pipeline_id": "pl_1",
            }
            await client.get_pipeline_step_types()
            assert req.await_args.args == ("GET", "/api/v1/pipelines/step-types")
        with pytest.raises(DatalabValidationError):
            await client.validate_pipeline_steps(
                STEPS, pipeline_id="pl_1", new_pipeline=True
            )


def test_the_sync_client_has_the_same_helpers():
    client = DatalabClient(api_key="k")
    with patch.object(
        client._async_client, "_make_request", new_callable=AsyncMock
    ) as req:
        req.return_value = {"problems": []}
        assert client.validate_pipeline_steps(STEPS) == {"problems": []}
        client.get_pipeline_step_types()
    assert req.await_args.args == ("GET", "/api/v1/pipelines/step-types")
