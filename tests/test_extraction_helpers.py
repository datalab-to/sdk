"""Unit and property-based tests for extraction citation, confidence, and metadata helpers."""

import copy
import dataclasses
import json
import math
import random

from datalab_sdk import (
    AgentResult,
    Citation,
    ConversionResult,
    ExtractedField,
    extracted_data,
    extracted_fields,
)
from datalab_sdk.extraction import _index_blocks, _resolve_citations


def _sample_parsed_json():
    return {
        "children": [
            {
                "id": "/page/0/Page/0",
                "block_type": "Page",
                "bbox": [0.0, 0.0, 1000.0, 1400.0],
                "children": [
                    {
                        "id": "/page/0/Text/4",
                        "block_type": "Text",
                        "bbox": [100.0, 120.0, 420.0, 150.0],
                        "html": "<p>Invoice: INV-2026-041</p>",
                    },
                    {
                        "id": "/page/0/Text/7",
                        "block_type": "Text",
                        "bbox": [100.0, 200.0, 500.0, 230.0],
                        "html": "<p>Tags: urgent, net-30</p>",
                    },
                    {
                        "id": "/page/0/Table/2",
                        "block_type": "Table",
                        "bbox": [80.0, 300.0, 920.0, 620.0],
                        "html": "<table><tr><td>Consulting</td><td>1250.0</td></tr></table>",
                    },
                ],
            },
            {
                "id": "/page/1/Page/1",
                "block_type": "Page",
                "bbox": [0.0, 0.0, 1000.0, 1400.0],
                "children": [
                    {
                        "id": "/page/1/Text/1",
                        "block_type": "Text",
                        "bbox": [50.0, 60.0, 300.0, 90.0],
                        "html": "<p>Vendor: Acme Corp</p>",
                    }
                ],
            },
        ]
    }


def _sample_extraction_block_mode():
    return {
        "invoice_number": "INV-2026-041",
        "invoice_number_citations": ["/page/0/Text/4"],
        "invoice_number_meta": {"confidence": 0.99},
        "po_number": None,
        "po_number_citations": [],
        "po_number_meta": {"confidence": 0.95},
        "tags": ["urgent", "net-30"],
        "tags_citations": ["/page/0/Text/7"],
        "tags_meta": {"items": [{"confidence": 0.98}, {"confidence": 0.92}]},
        "vendor": {
            "name": "Acme Corp",
            "name_citations": ["/page/1/Text/1"],
            "name_meta": {"confidence": 0.97},
        },
        "line_items": [
            {
                "description": "Consulting services",
                "description_citations": ["/page/0/Table/2"],
                "description_meta": {"confidence": 0.99},
                "amount": 1250.0,
                "amount_citations": ["/page/0/Table/2"],
                "amount_meta": {"confidence": 0.98},
            },
            {
                "description": "Misc. travel",
                "description_citations": ["/page/0/Table/2"],
                "description_meta": {"confidence": 0.84},
                "amount": 140.5,
                "amount_citations": ["/page/0/Table/2"],
            },
        ],
        "line_items_citations": ["/page/0/Table/2"],
    }


def test_index_blocks_supports_json_tree_and_chunks():
    tree = _sample_parsed_json()
    blocks = _index_blocks(tree)
    assert blocks["/page/0/Text/4"]["page"] == 0
    assert blocks["/page/0/Text/4"]["bbox"] == [100.0, 120.0, 420.0, 150.0]
    assert blocks["/page/0/Text/4"]["page_bbox"] == [0.0, 0.0, 1000.0, 1400.0]
    assert blocks["/page/1/Text/1"]["page"] == 1

    # Does not mutate input tree
    assert "page_bbox" not in tree["children"][0]["children"][0]

    # Chunks format (flat blocks + page_info)
    chunks = {
        "blocks": [
            {
                "id": "/page/0/Text/4",
                "block_type": "Text",
                "bbox": [10.0, 20.0, 30.0, 40.0],
                "html": "<p>Hello</p>",
            }
        ],
        "page_info": {"0": {"bbox": [0.0, 0.0, 612.0, 792.0]}},
    }
    chunk_blocks = _index_blocks(chunks)
    assert chunk_blocks["/page/0/Text/4"]["page"] == 0
    assert chunk_blocks["/page/0/Text/4"]["page_bbox"] == [0.0, 0.0, 612.0, 792.0]


def test_conversion_result_extracted_fields_block_citations():
    result = ConversionResult(
        success=True,
        output_format="json",
        json=_sample_parsed_json(),
        extraction_schema_json=json.dumps(_sample_extraction_block_mode()),
    )
    fields = {f.path: f for f in result.extracted_fields()}

    assert set(fields) == {
        "invoice_number",
        "po_number",
        "tags[0]",
        "tags[1]",
        "vendor.name",
        "line_items[0].description",
        "line_items[0].amount",
        "line_items[1].description",
        "line_items[1].amount",
    }

    inv = fields["invoice_number"]
    assert isinstance(inv, ExtractedField)
    assert inv.value == "INV-2026-041"
    assert inv.confidence == 0.99
    assert len(inv.citations) == 1
    cite = inv.citations[0]
    assert isinstance(cite, Citation)
    assert cite.block_id == "/page/0/Text/4"
    assert cite.page == 0
    assert cite.bbox == (100.0, 120.0, 420.0, 150.0)
    assert cite.boxes == ((100.0, 120.0, 420.0, 150.0),)
    assert cite.page_bbox == (0.0, 0.0, 1000.0, 1400.0)
    assert cite.block_type == "Text"
    assert cite.html == "<p>Invoice: INV-2026-041</p>"

    # Null leaf keeps its confidence and empty citations
    assert fields["po_number"].value is None
    assert fields["po_number"].confidence == 0.95
    assert fields["po_number"].citations == ()

    # Primitive array items carry per-item confidence and shared block citation
    assert fields["tags[0]"].value == "urgent"
    assert fields["tags[0]"].confidence == 0.98
    assert fields["tags[0]"].citations[0].block_id == "/page/0/Text/7"
    assert fields["tags[1]"].value == "net-30"
    assert fields["tags[1]"].confidence == 0.92
    assert fields["tags[1]"].citations[0].block_id == "/page/0/Text/7"

    # Nested object and object array items (including missing _meta)
    assert fields["vendor.name"].citations[0].page == 1
    assert fields["line_items[1].description"].confidence == 0.84
    assert fields["line_items[1].amount"].confidence is None


def test_phrase_citations_value_index_multiline_and_block_fallback():
    extraction = {
        "invoice_number": "INV-2026-041",
        "invoice_number_citations": [
            {
                "block": "/page/0/Text/4",
                "page": 0,
                "text": "INV-2026-041",
                "offset": 9,
                "length": 12,
                "score": 1.0,
                "bbox": [210.0, 122.0, 415.0, 148.0],
                "bboxes": [
                    [210.0, 122.0, 310.0, 148.0],
                    [315.0, 122.0, 415.0, 148.0],
                ],
            }
        ],
        "invoice_number_meta": {"confidence": 0.99},
        "is_paid": True,
        "is_paid_citations": [{"block": "/page/0/Text/4", "page": 0}],
        "is_paid_meta": {"confidence": 0.91},
        "tags": ["urgent", "net-30"],
        "tags_citations": [
            {
                "block": "/page/0/Text/7",
                "page": 0,
                "text": "urgent",
                "bbox": [160.0, 202.0, 230.0, 228.0],
                "value_index": 0,
            },
            {
                "block": "/page/0/Text/7",
                "page": 0,
                "text": "net-30",
                "bbox": [245.0, 202.0, 320.0, 228.0],
                "value_index": 1,
            },
        ],
        "tags_meta": {"items": [{"confidence": 0.98}, {"confidence": 0.92}]},
    }

    fields = {f.path: f for f in extracted_fields(extraction, _sample_parsed_json())}

    # Multi-line phrase citation exposes both bbox and per-line boxes
    inv_cite = fields["invoice_number"].citations[0]
    assert inv_cite.bbox == (210.0, 122.0, 415.0, 148.0)
    assert inv_cite.boxes == (
        (210.0, 122.0, 310.0, 148.0),
        (315.0, 122.0, 415.0, 148.0),
    )
    assert inv_cite.text == "INV-2026-041"
    assert inv_cite.score == 1.0
    assert inv_cite.page_bbox == (0.0, 0.0, 1000.0, 1400.0)

    # Computed/boolean citation without inline bbox falls back to block bbox
    paid_cite = fields["is_paid"].citations[0]
    assert paid_cite.bbox == (100.0, 120.0, 420.0, 150.0)
    assert paid_cite.boxes == ((100.0, 120.0, 420.0, 150.0),)

    # Primitive array phrase citations split cleanly by value_index
    assert [c.text for c in fields["tags[0]"].citations] == ["urgent"]
    assert fields["tags[0]"].citations[0].bbox == (160.0, 202.0, 230.0, 228.0)
    assert [c.text for c in fields["tags[1]"].citations] == ["net-30"]
    assert fields["tags[1]"].citations[0].bbox == (245.0, 202.0, 320.0, 228.0)


def test_strip_extraction_metadata_and_customer_collisions():
    raw = {
        "price": 10.0,
        "price_citations": ["/page/0/Text/4"],
        "price_meta": "USD per unit",
        "risk": "high",
        "risk_meta": {"confidence": 0.88},
        "custom": "ok",
        "custom_meta": {"confidence": 0.5},
        "items": [
            {
                "sku": "A1",
                "sku_citations": ["/page/0/Table/2"],
                "sku_meta": {"confidence": 0.99},
            }
        ],
        "items_citations": ["/page/0/Table/2"],
    }

    # Without schema: non-sidecar price_meta string and non-numeric confidence label are preserved
    raw_with_label = {**raw, "tier": "gold", "tier_meta": {"confidence": "high"}}
    stripped = extracted_data(raw_with_label)
    assert stripped == {
        "price": 10.0,
        "price_meta": "USD per unit",
        "risk": "high",
        "custom": "ok",
        "tier": "gold",
        "tier_meta": {"confidence": "high"},
        "items": [{"sku": "A1"}],
    }

    # Boolean JSON Schema subschema ("custom_meta": True) still protects declared collision keys
    bool_schema = {
        "type": "object",
        "properties": {"custom": {"type": "string"}, "custom_meta": True},
    }
    assert extracted_data(
        {"custom": "ok", "custom_meta": {"confidence": 0.5}}, schema=bool_schema
    ) == {"custom": "ok", "custom_meta": {"confidence": 0.5}}

    # With schema declaring custom_meta: even an Extract-shaped custom_meta is preserved
    schema = {
        "type": "object",
        "properties": {
            "price": {"type": "number"},
            "price_meta": {"type": "string"},
            "risk": {"type": "string"},
            "custom": {"type": "string"},
            "custom_meta": {
                "type": "object",
                "properties": {"confidence": {"type": "number"}},
            },
            "items": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {"sku": {"type": "string"}},
                },
            },
        },
    }
    stripped_with_schema = extracted_data(raw, schema=schema)
    assert stripped_with_schema["custom_meta"] == {"confidence": 0.5}
    assert "risk_meta" not in stripped_with_schema

    fields = {f.path: f for f in extracted_fields(raw, schema=schema)}
    assert fields["price_meta"].value == "USD per unit"
    assert fields["custom_meta.confidence"].value == 0.5
    assert fields["risk"].confidence == 0.88


def test_works_without_parsed_json_and_on_agent_result():
    extraction = {
        "total": 42.0,
        "total_citations": ["/page/2/Text/9"],
        "total_meta": {"confidence": 0.93},
        "empty_list": [],
    }
    agent = AgentResult(
        status="complete",
        success=True,
        output_shape="json",
        extraction_schema_json=extraction,
    )
    assert agent.extracted_data() == {"total": 42.0, "empty_list": []}

    fields = {f.path: f for f in agent.extracted_fields()}
    assert fields["total"].confidence == 0.93
    assert fields["total"].citations[0].block_id == "/page/2/Text/9"
    assert fields["total"].citations[0].page == 2
    assert fields["total"].citations[0].bbox is None
    assert fields["total"].citations[0].boxes == ()
    assert fields["empty_list"].value == []

    # Internal citation resolver works directly
    resolved = _resolve_citations(
        ["/page/0/Text/4"], _index_blocks(_sample_parsed_json())
    )
    assert resolved[0].bbox == (100.0, 120.0, 420.0, 150.0)


def test_phrase_bboxes_without_bbox_computes_union_not_block_bbox():
    blocks = _index_blocks(_sample_parsed_json())
    resolved = _resolve_citations(
        [
            {
                "block": "/page/0/Text/4",
                "page": 0,
                "text": "INV-2026-041",
                "bboxes": [
                    [210.0, 122.0, 310.0, 148.0],
                    [315.0, 124.0, 415.0, 149.0],
                ],
            }
        ],
        blocks,
    )
    assert resolved[0].bbox == (210.0, 122.0, 415.0, 149.0)
    assert resolved[0].boxes == (
        (210.0, 122.0, 310.0, 148.0),
        (315.0, 124.0, 415.0, 149.0),
    )


def test_schema_collisions_additional_properties_tuples_anyof_and_root_ref():
    # anyOf branch merge where a second branch declares x as null
    anyof_schema = {
        "type": "object",
        "anyOf": [
            {
                "properties": {
                    "x": {
                        "type": "object",
                        "properties": {
                            "custom_meta": {
                                "type": "object",
                                "properties": {"confidence": {"type": "number"}},
                            }
                        },
                    }
                }
            },
            {"properties": {"x": {"type": "null"}}},
        ],
    }
    raw_anyof = {"x": {"custom": "a", "custom_meta": {"confidence": 0.5}}}
    assert extracted_data(raw_anyof, schema=anyof_schema) == raw_anyof

    # additionalProperties object schema + prefixItems tuple + root "$ref": "#"
    complex_schema = {
        "type": "object",
        "properties": {
            "dict_map": {
                "type": "object",
                "additionalProperties": {
                    "type": "object",
                    "properties": {
                        "v": {"type": "string"},
                        "v_meta": {
                            "type": "object",
                            "properties": {"confidence": {"type": "number"}},
                        },
                    },
                },
            },
            "pair": {
                "type": "array",
                "prefixItems": [
                    {
                        "type": "object",
                        "properties": {
                            "code": {"type": "string"},
                            "code_citations": {
                                "type": "array",
                                "items": {"type": "string"},
                            },
                        },
                    },
                    {"type": "string"},
                ],
            },
            "child": {"$ref": "#"},
        },
    }
    raw_complex = {
        "dict_map": {
            "entry1": {
                "v": "ok",
                "v_meta": {"confidence": 0.4},
                "v_citations": ["/page/0/Text/4"],
            }
        },
        "pair": [
            {
                "code": "X1",
                "code_citations": ["keep-me"],
                "code_meta": {"confidence": 0.9},
            },
            "second",
        ],
        "child": {
            "dict_map": {
                "nested": {"v": "yes", "v_meta": {"confidence": 0.7}},
            }
        },
    }
    cleaned = extracted_data(raw_complex, schema=complex_schema)
    assert cleaned["dict_map"]["entry1"] == {"v": "ok", "v_meta": {"confidence": 0.4}}
    assert cleaned["pair"][0] == {"code": "X1", "code_citations": ["keep-me"]}
    assert cleaned["child"]["dict_map"]["nested"] == {
        "v": "yes",
        "v_meta": {"confidence": 0.7},
    }


def test_chunks_fallback_empty_json_legacy_meta_and_nested_lists():
    chunks = {
        "blocks": [
            {
                "id": "/page/0/Text/4",
                "block_type": "Text",
                "polygon": [[10.0, 20.0], [110.0, 20.0], [110.0, 50.0], [10.0, 50.0]],
                "html": "<p>From chunks</p>",
            }
        ],
        "page_info": {0: {"bbox": [0.0, 0.0, 612.0, 792.0]}},
    }
    # Empty json string "{}" falls back cleanly to chunks
    agent = AgentResult(
        status="complete",
        success=True,
        output_shape="json",
        json="{}",
        chunks=json.dumps(chunks),
        extraction_schema_json=json.dumps(
            {
                "title": "Report",
                "title_citations": ["/page/0/Text/4"],
                "title_meta": {"failed": False, "low_confidence": False, "reasons": []},
                "matrix": [["a", "b"], ["c", "d"]],
                "matrix_citations": [
                    {
                        "block": "/page/0/Text/4",
                        "page": 0,
                        "text": "row0",
                        "value_index": 0,
                    },
                    {
                        "block": "/page/0/Text/4",
                        "page": 0,
                        "text": "row1",
                        "value_index": 1,
                    },
                ],
                "empty_obj": {},
            }
        ),
    )
    assert agent.extracted_data() == {
        "title": "Report",
        "matrix": [["a", "b"], ["c", "d"]],
        "empty_obj": {},
    }
    fields = {f.path: f for f in agent.extracted_fields()}
    assert fields["title"].citations[0].bbox == (10.0, 20.0, 110.0, 50.0)
    assert fields["title"].citations[0].page_bbox == (0.0, 0.0, 612.0, 792.0)
    assert fields["matrix[0][1]"].citations[0].text == "row0"
    assert fields["matrix[1][0]"].citations[0].text == "row1"
    assert fields["empty_obj"].value == {}

    # Top-level list input to _index_blocks and malformed/empty JSON inputs
    list_blocks = _index_blocks(_sample_parsed_json()["children"])
    assert list_blocks["/page/0/Text/4"]["page"] == 0
    assert extracted_fields(None) == []
    assert extracted_fields("not json") == []
    assert extracted_data("   ") == {}
    assert _index_blocks("not json") == {}
    assert (
        extracted_fields({"a": 1, "a_meta": {"confidence": float("nan")}})[0].confidence
        is None
    )


# ---------------------------------------------------------------------------
# Property-based tests (deterministic seeded generators, zero extra deps)
# ---------------------------------------------------------------------------


def _gen_parsed_pair(rng: random.Random):
    """Build equivalent `result.json` tree and `result.chunks` dicts plus expected block metadata."""
    n_pages = rng.randint(1, 3)
    tree_pages = []
    chunk_blocks = []
    page_info = {}
    expected_blocks = {}

    for p in range(n_pages):
        pw = float(rng.randint(500, 1200))
        ph = float(rng.randint(700, 1600))
        page_bbox = (0.0, 0.0, pw, ph)
        page_children = []
        n_blocks = rng.randint(1, 4)
        for bi in range(n_blocks):
            btype = rng.choice(["Text", "Table", "SectionHeader"])
            bid = f"/page/{p}/{btype}/{bi}"
            x0 = float(rng.randint(0, int(pw // 2)))
            y0 = float(rng.randint(0, int(ph // 2)))
            x1 = float(rng.randint(int(x0) + 10, int(pw)))
            y1 = float(rng.randint(int(y0) + 10, int(ph)))
            bbox = (x0, y0, x1, y1)
            html = f"<p>p{p}-b{bi}</p>"
            use_polygon = rng.random() < 0.25
            if use_polygon:
                block_dict = {
                    "id": bid,
                    "block_type": btype,
                    "polygon": [[x0, y0], [x1, y0], [x1, y1], [x0, y1]],
                    "html": html,
                }
            else:
                block_dict = {
                    "id": bid,
                    "block_type": btype,
                    "bbox": list(bbox),
                    "html": html,
                }
            page_children.append(dict(block_dict))
            chunk_blocks.append(dict(block_dict))
            expected_blocks[bid] = {
                "page": p,
                "bbox": bbox,
                "page_bbox": page_bbox,
                "block_type": btype,
                "html": html,
            }
        tree_pages.append(
            {
                "id": f"/page/{p}/Page/{p}",
                "block_type": "Page",
                "bbox": list(page_bbox),
                "children": page_children,
            }
        )
        page_info[str(p)] = {"bbox": list(page_bbox)}

    return (
        {"children": tree_pages},
        {"blocks": chunk_blocks, "page_info": page_info},
        expected_blocks,
    )


def _gen_scalar(rng: random.Random):
    kind = rng.choice(["str", "int", "float", "bool", "null"])
    if kind == "str":
        return f"val_{rng.randint(0, 999)}"
    if kind == "int":
        return rng.randint(-100, 1000)
    if kind == "float":
        return round(rng.uniform(-50.0, 500.0), 2)
    if kind == "bool":
        return rng.choice([True, False])
    return None


def _gen_citation_entry(rng: random.Random, bid: str, binfo: dict, value_index=None):
    mode = rng.choice(["block", "phrase_bbox", "phrase_multiline", "phrase_no_box"])
    if mode == "block" and value_index is None:
        return bid
    x0, y0, x1, y1 = binfo["bbox"]
    entry = {"block": bid, "page": binfo["page"]}
    if value_index is not None:
        entry["value_index"] = value_index
    if mode == "phrase_bbox":
        entry.update(
            {
                "text": "snippet",
                "offset": 0,
                "length": 7,
                "score": 1.0,
                "bbox": [x0 + 1.0, y0 + 1.0, x1 - 1.0, y1 - 1.0],
            }
        )
    elif mode == "phrase_multiline":
        mid = (x0 + x1) / 2.0
        entry.update(
            {
                "text": "wrapped snippet",
                "score": 0.95,
                "bboxes": [
                    [x0 + 1.0, y0 + 1.0, mid, y1 - 1.0],
                    [mid, y0 + 2.0, x1 - 1.0, y1],
                ],
            }
        )
    return entry


def _gen_case(rng: random.Random, expected_blocks: dict, depth: int = 0):
    """Generate (schema_obj, clean_obj, raw_obj, expected_leaves) with random collisions and sidecars."""
    block_ids = list(expected_blocks)
    props = {}
    clean = {}
    raw = {}
    leaves = []

    n_fields = rng.randint(1, 4 if depth == 0 else 2)
    used_names = set()
    for i in range(n_fields):
        name = f"f{depth}_{i}"
        if name in used_names:
            continue
        used_names.add(name)

        # Occasionally inject a schema-declared collision property (`<name>_meta` or `<name>_citations`).
        collide_meta = rng.random() < 0.2
        collide_cites = rng.random() < 0.15

        choices = ["scalar", "prim_array", "empty_array", "empty_obj"]
        if depth < 2:
            choices.extend(["object", "obj_array", "nested_prim_array"])
        kind = rng.choice(choices)

        if kind == "scalar":
            val = _gen_scalar(rng)
            props[name] = {
                "anyOf": [
                    {"type": "string"},
                    {"type": "number"},
                    {"type": "boolean"},
                    {"type": "null"},
                ]
            }
            clean[name] = val
            raw[name] = val

            bid = rng.choice(block_ids)
            if not collide_cites:
                cites = (
                    [_gen_citation_entry(rng, bid, expected_blocks[bid])]
                    if val is not None
                    else []
                )
                raw[f"{name}_citations"] = cites
            else:
                cites = []

            conf = None
            if not collide_meta and rng.random() < 0.8:
                conf_roll = rng.random()
                if conf_roll < 0.8:
                    conf = round(rng.uniform(0.0, 1.0), 3)
                    raw[f"{name}_meta"] = {"confidence": conf}
                elif conf_roll < 0.9:
                    raw[f"{name}_meta"] = {"confidence": float("nan")}
                else:
                    raw[f"{name}_meta"] = {"failed": False, "reasons": []}
            leaves.append((name, val, conf, len(cites)))

        elif kind == "prim_array":
            length = rng.randint(1, 3)
            arr = [_gen_scalar(rng) for _ in range(length)]
            props[name] = {"type": "array", "items": {"type": "string"}}
            clean[name] = list(arr)
            raw[name] = list(arr)

            use_value_index = rng.random() < 0.5
            bid = rng.choice(block_ids)
            if not collide_cites:
                if use_value_index:
                    raw[f"{name}_citations"] = [
                        _gen_citation_entry(
                            rng, bid, expected_blocks[bid], value_index=idx
                        )
                        for idx in range(length)
                    ]
                else:
                    raw[f"{name}_citations"] = [bid]
            meta_items = []
            confs = []
            if not collide_meta and rng.random() < 0.8:
                for _ in range(length):
                    if rng.random() < 0.75:
                        c = round(rng.uniform(0.0, 1.0), 3)
                        meta_items.append({"confidence": c})
                        confs.append(c)
                    else:
                        meta_items.append({})
                        confs.append(None)
                raw[f"{name}_meta"] = {"items": meta_items}
            else:
                confs = [None] * length

            for idx, v in enumerate(arr):
                expected_n_cites = 0 if collide_cites else 1
                leaves.append((f"{name}[{idx}]", v, confs[idx], expected_n_cites))

        elif kind == "nested_prim_array":
            outer = [[_gen_scalar(rng) for _ in range(2)] for _ in range(2)]
            props[name] = {
                "type": "array",
                "items": {"type": "array", "items": {"type": "string"}},
            }
            clean[name] = copy.deepcopy(outer)
            raw[name] = copy.deepcopy(outer)
            bid = rng.choice(block_ids)
            if not collide_cites:
                raw[f"{name}_citations"] = [
                    _gen_citation_entry(rng, bid, expected_blocks[bid], value_index=0),
                    _gen_citation_entry(rng, bid, expected_blocks[bid], value_index=1),
                ]
            for oi, inner in enumerate(outer):
                for ii, v in enumerate(inner):
                    leaves.append(
                        (f"{name}[{oi}][{ii}]", v, None, 0 if collide_cites else 1)
                    )

        elif kind == "empty_array":
            props[name] = {"type": "array", "items": {"type": "string"}}
            clean[name] = []
            raw[name] = []
            leaves.append((name, [], None, 0))

        elif kind == "empty_obj":
            props[name] = {"type": "object"}
            clean[name] = {}
            raw[name] = {}
            leaves.append((name, {}, None, 0))

        elif kind == "object":
            sub_schema, sub_clean, sub_raw, sub_leaves = _gen_case(
                rng, expected_blocks, depth + 1
            )
            props[name] = sub_schema
            clean[name] = sub_clean
            raw[name] = sub_raw
            for sp, sv, sc, snc in sub_leaves:
                leaves.append((f"{name}.{sp}", sv, sc, snc))

        elif kind == "obj_array":
            n_items = rng.randint(1, 2)
            item_schemas = []
            clean_items = []
            raw_items = []
            for idx in range(n_items):
                s_schema, s_clean, s_raw, s_leaves = _gen_case(
                    rng, expected_blocks, depth + 1
                )
                item_schemas.append(s_schema)
                clean_items.append(s_clean)
                raw_items.append(s_raw)
                for sp, sv, sc, snc in s_leaves:
                    leaves.append((f"{name}[{idx}].{sp}", sv, sc, snc))
            props[name] = {"type": "array", "prefixItems": item_schemas}
            clean[name] = clean_items
            raw[name] = raw_items
            if not collide_cites:
                raw[f"{name}_citations"] = [rng.choice(block_ids)]

        # Add declared collision properties to schema, clean, raw, and expected leaves.
        if collide_meta:
            mkey = f"{name}_meta"
            used_names.add(mkey)
            if rng.random() < 0.5:
                # Declared Extract-shaped object collision
                mval = round(rng.uniform(0.0, 1.0), 2)
                props[mkey] = {
                    "type": "object",
                    "properties": {"confidence": {"type": "number"}},
                }
                clean[mkey] = {"confidence": mval}
                raw[mkey] = {"confidence": mval}
                leaves.append((f"{mkey}.confidence", mval, None, 0))
            else:
                props[mkey] = {"type": "string"}
                clean[mkey] = "customer-meta"
                raw[mkey] = "customer-meta"
                leaves.append((mkey, "customer-meta", None, 0))

        if collide_cites:
            ckey = f"{name}_citations"
            used_names.add(ckey)
            props[ckey] = {"type": "array", "items": {"type": "string"}}
            clean[ckey] = ["user-ref"]
            raw[ckey] = ["user-ref"]
            leaves.append((f"{ckey}[0]", "user-ref", None, 0))

    return {"type": "object", "properties": props}, clean, raw, leaves


def test_property_roundtrip_leaf_bijection_boxes_and_chunks_parity():
    rng = random.Random(20261211)
    for _ in range(150):
        json_tree, chunks_doc, expected_blocks = _gen_parsed_pair(rng)
        schema, clean, raw, expected_leaves = _gen_case(rng, expected_blocks)

        raw_snapshot = copy.deepcopy(raw)
        tree_snapshot = copy.deepcopy(json_tree)

        # Property 1 & 2: extracted_data recovers exact clean data and is idempotent
        got_clean = extracted_data(raw, schema=schema)
        assert got_clean == clean
        assert extracted_data(got_clean, schema=schema) == clean

        # Property 3: JSON string inputs match dict inputs (skipping NaN cases where JSON differs)
        has_nan = "NaN" in json.dumps(raw)
        if not has_nan:
            assert extracted_data(json.dumps(raw), schema=json.dumps(schema)) == clean

        # Property 4, 5, 6: exact leaf bijection, confidence fidelity, and box/page invariants
        fields_from_tree = extracted_fields(raw, json_tree, schema=schema)
        assert len(fields_from_tree) == len(expected_leaves)
        for field, (exp_path, exp_val, exp_conf, exp_n_cites) in zip(
            fields_from_tree, expected_leaves, strict=True
        ):
            assert field.path == exp_path
            assert field.value == exp_val
            assert field.confidence == exp_conf
            if field.confidence is not None:
                assert not isinstance(field.confidence, bool)
                assert math.isfinite(field.confidence)
            assert len(field.citations) == exp_n_cites
            for cite in field.citations:
                assert cite.block_id in expected_blocks
                binfo = expected_blocks[cite.block_id]
                assert cite.page == binfo["page"]
                assert cite.page_bbox == binfo["page_bbox"]
                assert cite.block_type == binfo["block_type"]
                assert cite.html == binfo["html"]
                assert cite.bbox is not None
                assert all(math.isfinite(c) for c in cite.bbox)
                if cite.bboxes:
                    assert cite.boxes == cite.bboxes
                    for sub in cite.bboxes:
                        assert cite.bbox[0] <= sub[0] and cite.bbox[1] <= sub[1]
                        assert cite.bbox[2] >= sub[2] and cite.bbox[3] >= sub[3]
                else:
                    assert cite.boxes == (cite.bbox,)

        # Property 7: json tree and chunks produce identical ExtractedField lists
        fields_from_chunks = extracted_fields(raw, chunks_doc, schema=schema)
        assert fields_from_chunks == fields_from_tree

        # Property 8: inputs never mutated and outputs JSON-serialize strictly (no NaN/Inf)
        assert raw == raw_snapshot
        assert json_tree == tree_snapshot
        serialized = json.dumps(
            [dataclasses.asdict(f) for f in fields_from_tree], allow_nan=False
        )
        assert isinstance(serialized, str)


def test_property_adversarial_inputs_never_crash_or_emit_nonfinite():
    rng = random.Random(998877)

    def rand_val(depth: int = 0):
        if depth >= 3:
            return rng.choice(
                [
                    None,
                    True,
                    False,
                    0,
                    -1,
                    0.5,
                    float("nan"),
                    float("inf"),
                    "",
                    "x",
                    "/page/0/Text/0",
                ]
            )
        t = rng.choice(["prim", "list", "dict"])
        if t == "prim":
            return rand_val(3)
        if t == "list":
            return [rand_val(depth + 1) for _ in range(rng.randint(0, 4))]
        keys = [
            "a",
            "a_meta",
            "a_citations",
            "b",
            "b_meta",
            "confidence",
            "items",
            "block",
            "bbox",
            "bboxes",
            "value_index",
        ]
        return {rng.choice(keys): rand_val(depth + 1) for _ in range(rng.randint(0, 5))}

    cyclic_schema = {
        "$defs": {"Loop": {"$ref": "#/$defs/Loop"}},
        "type": "object",
        "properties": {"a": {"$ref": "#"}, "b": {"$ref": "#/$defs/Loop"}},
    }

    for _ in range(200):
        payload = rand_val(0)
        parsed = rand_val(0)
        cleaned = extracted_data(payload, schema=cyclic_schema)
        assert isinstance(cleaned, dict)
        fields = extracted_fields(payload, parsed, schema=cyclic_schema)
        assert isinstance(fields, list)
        for field in fields:
            if field.confidence is not None:
                assert not isinstance(field.confidence, bool)
                assert math.isfinite(field.confidence)
            for cite in field.citations:
                if cite.bbox is not None:
                    assert len(cite.bbox) == 4 and all(
                        math.isfinite(x) for x in cite.bbox
                    )
                for box in cite.boxes:
                    assert len(box) == 4 and all(math.isfinite(x) for x in box)
