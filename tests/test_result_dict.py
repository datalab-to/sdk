"""to_dict() on the result types: JSON-safe, and compact with exclude_base64."""

import dataclasses
import decimal
import json

import pytest

from datalab_sdk import (
    AgentResult,
    Comparison,
    ComparisonDocumentResult,
    ComparisonList,
    ComparisonVariantResult,
    PipelineExecution,
    PipelineExecutionStepResult,
    ConversionResult,
    CreateDocumentResult,
    FileResult,
    FormFieldsResult,
    FormFillingResult,
    OCRResult,
    RedactResult,
)
from datalab_sdk.models import ExtractionSchemaSuggestions

_B64 = "JVBERi0xLjQK"

# (result, the fields exclude_base64 leaves out)
CASES = [
    (
        ConversionResult(
            success=True,
            output_format="markdown",
            markdown="# Title\n![](a.png)",
            images={"a.png": _B64},
            page_count=2,
            parse_quality_score=4.5,
            checkpoint_id="ckpt-1",
        ),
        {"images"},
    ),
    (
        AgentResult(
            status="complete",
            success=True,
            output_shape="wcag",
            markdown="# x",
            accessible_pdf=_B64,
            images={"a.png": _B64},
        ),
        {"images", "accessible_pdf"},
    ),
    (
        RedactResult(status="complete", success=False, output_base64=_B64),
        {"output_base64"},
    ),
    (
        FormFillingResult(status="complete", success=True, output_base64=_B64),
        {"output_base64"},
    ),
    (
        CreateDocumentResult(status="complete", success=True, output_base64=_B64),
        {"output_base64"},
    ),
    (OCRResult(success=True, pages=[{"text_lines": []}]), set()),
    (FormFieldsResult(status="complete", success=True, pages=[]), set()),
]


@pytest.mark.parametrize("result,base64_fields", CASES)
def test_to_dict_has_every_field_and_is_json_safe(result, base64_fields):
    data = result.to_dict()

    assert set(data) == {f.name for f in dataclasses.fields(result)}
    json.dumps(data, allow_nan=False)


@pytest.mark.parametrize("result,base64_fields", CASES)
def test_exclude_base64_leaves_out_only_the_base64_fields(result, base64_fields):
    full = result.to_dict()
    compact = result.to_dict(exclude_base64=True)

    assert set(full) - set(compact) == base64_fields
    assert _B64 not in json.dumps(compact)
    assert {k: v for k, v in full.items() if k not in base64_fields} == compact


def test_a_streamed_result_gives_its_path_as_a_string(tmp_path):
    result = FileResult(
        success=True,
        status="complete",
        output_path=tmp_path / "result.json",
        cost_breakdown={"total": decimal.Decimal("0.25")},
    )

    data = result.to_dict(exclude_base64=True)

    assert data["output_path"] == str(tmp_path / "result.json")
    assert data["cost_breakdown"] == {"total": 0.25}
    json.dumps(data)


def test_to_dict_copies_nested_values():
    result = ConversionResult(
        success=True, output_format="json", json={"blocks": [{"id": 1}]}
    )

    data = result.to_dict()
    data["json"]["blocks"].append({"id": 2})

    assert result.json == {"blocks": [{"id": 1}]}


def test_to_dict_does_not_add_a_field_to_the_result():
    assert "_BASE64_FIELDS" not in {
        f.name for f in dataclasses.fields(ConversionResult)
    }


def _block(block_id, children=None):
    block = {
        "id": block_id,
        "block_type": "Picture",
        "html": f"<img src='{block_id}.png'>",
        "images": {f"{block_id}.png": _B64},
        "image": {"alt": "a chart", "text": None},
    }
    if children is not None:
        block["children"] = children
    return block


@pytest.mark.parametrize(
    "result",
    [
        ConversionResult(
            success=True,
            output_format="json,chunks",
            json={"children": [_block("p0", [_block("b1")])]},
            chunks={"blocks": [_block("b1")]},
        ),
        AgentResult(
            status="complete",
            success=True,
            output_shape="parse",
            json={"children": [_block("p0", [_block("b1")])]},
            chunks={"blocks": [_block("b1")]},
        ),
        FormFieldsResult(
            status="complete",
            success=True,
            json={"children": [_block("p0", [_block("b1")])]},
        ),
    ],
)
def test_exclude_base64_leaves_out_the_images_of_each_block(result):
    full = json.dumps(result.to_dict())
    compact = result.to_dict(exclude_base64=True)
    text = json.dumps(compact)

    assert _B64 in full
    assert _B64 not in text
    # Each block keeps its other fields, including the figure's text.
    block = compact["json"]["children"][0]["children"][0]
    assert block["id"] == "b1" and block["image"] == {"alt": "a chart", "text": None}
    assert "images" not in block


def test_exclude_base64_keeps_an_images_key_that_is_not_a_block_image_map():
    result = ConversionResult(
        success=True, output_format="json", json={"images": ["listed by name"]}
    )

    assert result.to_dict(exclude_base64=True)["json"] == {"images": ["listed by name"]}


def test_nan_and_infinity_become_none():
    result = ConversionResult(
        success=True,
        output_format="json",
        parse_quality_score=float("nan"),
        json={"score": float("inf"), "costs": [decimal.Decimal("Infinity")]},
    )

    data = result.to_dict()

    assert data["parse_quality_score"] is None
    assert data["json"] == {"score": None, "costs": [None]}
    json.dumps(data, allow_nan=False)


def test_a_pipeline_execution_and_its_steps_become_plain_dicts():
    execution = PipelineExecution(
        execution_id="pex_1",
        pipeline_id="pl_1",
        pipeline_version=2,
        status="completed",
        steps=[
            PipelineExecutionStepResult(
                step_index=0, step_type="convert", status="completed"
            )
        ],
    )

    data = execution.to_dict(exclude_base64=True)

    assert data["steps"] == [
        {
            f.name: getattr(execution.steps[0], f.name)
            for f in dataclasses.fields(execution.steps[0])
        }
    ]
    assert execution.steps[0].to_dict()["step_type"] == "convert"
    json.dumps(data, allow_nan=False)


def test_a_comparison_and_its_variants_become_plain_dicts():
    comparison = Comparison(
        comparison_id=1,
        pipeline_id="pl_1",
        status="completed",
        variants=[
            ComparisonVariantResult(
                name="accurate",
                steps={"convert": {"mode": "accurate"}},
                status="completed",
                share=float("nan"),
                documents=[
                    ComparisonDocumentResult(file_name="a.pdf", status="completed")
                ],
            )
        ],
    )

    data = comparison.to_dict()

    variant = data["variants"][0]
    assert variant["share"] is None
    assert variant["documents"][0]["file_name"] == "a.pdf"
    json.dumps(data, allow_nan=False)
    assert ComparisonList(comparisons=[comparison]).to_dict()["total"] == 0


def test_internal_schema_suggestions_have_no_to_dict():
    """generate_extraction_schemas() is internal: no new SDK surface."""
    assert not hasattr(ExtractionSchemaSuggestions, "to_dict")


def test_exclude_base64_strips_block_images_from_json_text():
    tree = {"children": [_block("p0", [_block("b1")])]}
    result = AgentResult(
        status="complete",
        success=True,
        output_shape="parse",
        json=json.dumps(tree),
        chunks="not json",
    )

    compact = result.to_dict(exclude_base64=True)

    assert isinstance(compact["json"], str)
    assert _B64 not in compact["json"]
    assert json.loads(compact["json"])["children"][0]["children"][0]["id"] == "b1"
    assert compact["chunks"] == "not json"


def test_exclude_base64_leaves_strings_inside_a_block_as_they_are():
    block = _block("b1")
    block["html"] = "[1, 2]"
    block["text"] = '{"k": "café"}'
    result = ConversionResult(
        success=True, output_format="json", json={"children": [block]}
    )

    kept = result.to_dict(exclude_base64=True)["json"]["children"][0]

    assert kept["html"] == "[1, 2]"
    assert kept["text"] == '{"k": "café"}'


def _renderer_output():
    """json and chunks as the renderer builds them, with an images key inside
    block, page and document metadata that is not a block's image map."""
    meta = {"images": {"alt": "a chart", "count": 1}}
    block = dict(_block("b1"), metadata=meta)
    json_tree = {
        "children": [
            {"id": "p0", "block_type": "Page", "children": [block], "metadata": meta}
        ],
        "metadata": meta,
    }
    chunks = {
        "blocks": [block],
        "page_info": {"0": {"bbox": [0, 0, 1, 1], "metadata": meta}},
        "metadata": meta,
    }
    return json_tree, chunks, meta


@pytest.mark.parametrize("as_text", [False, True])
def test_exclude_base64_keeps_an_images_key_inside_metadata(as_text):
    json_tree, chunks, meta = _renderer_output()
    if as_text:
        json_tree, chunks = json.dumps(json_tree), json.dumps(chunks)
    result = AgentResult(
        status="complete",
        success=True,
        output_shape="parse",
        json=json_tree,
        chunks=chunks,
    )

    compact = result.to_dict(exclude_base64=True)
    tree, blocks = compact["json"], compact["chunks"]
    if as_text:
        tree, blocks = json.loads(tree), json.loads(blocks)

    assert _B64 not in json.dumps(compact)
    page = tree["children"][0]
    assert "images" not in page["children"][0]
    assert "images" not in blocks["blocks"][0]
    assert tree["metadata"] == page["metadata"] == meta
    assert page["children"][0]["metadata"] == blocks["blocks"][0]["metadata"] == meta
    assert blocks["page_info"]["0"]["metadata"] == blocks["metadata"] == meta


@pytest.mark.parametrize(
    "cls",
    [
        ConversionResult,
        AgentResult,
        RedactResult,
        FormFillingResult,
        CreateDocumentResult,
        FormFieldsResult,
    ],
)
def test_the_field_lists_name_real_fields(cls):
    names = {f.name for f in dataclasses.fields(cls)}
    assert set(cls._BASE64_FIELDS) | set(cls._BLOCK_TREE_FIELDS) <= names
