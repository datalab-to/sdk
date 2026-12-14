"""Helpers for reading extracted values, confidence scores, and citation boxes.

Extraction results return schema values next to ``<field>_citations`` and
``<field>_meta`` siblings inside ``extraction_schema_json``. When the request
also asks for ``output_format="json"`` (or ``"chunks"``), block IDs in
``<field>_citations`` reference blocks in ``result.json`` / ``result.chunks``.

Core types:
    Citation: one resolved source reference (block ID, page, bbox/bboxes,
        page_bbox, block_type, html, and phrase match fields when present).
    ExtractedField: one leaf value paired with its path, confidence, and
        resolved citations.

Core functions (also available as methods on ``ConversionResult`` and ``AgentResult``):
    extracted_data: return clean schema values with Extract-added
        ``*_citations`` and ``*_meta`` sidecars removed.
    extracted_fields: walk an extraction payload and return one
        ``ExtractedField`` per leaf with confidence and resolved citations.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

_CITATIONS_SUFFIX = "_citations"
_META_SUFFIX = "_meta"
_META_SIDECAR_KEYS = frozenset(
    {
        "confidence",
        "items",
        "extraction_status",
        "reasoning",
        "citations",
        "verification",
        "failed",
        "low_confidence",
        "reasons",
    }
)


@dataclass(frozen=True)
class Citation:
    """One resolved source citation for an extracted field."""

    block_id: str | None = None
    page: int | None = None
    bbox: tuple[float, float, float, float] | None = None
    bboxes: tuple[tuple[float, float, float, float], ...] = ()
    page_bbox: tuple[float, float, float, float] | None = None
    block_type: str | None = None
    html: str | None = None
    text: str | None = None
    offset: int | None = None
    length: int | None = None
    score: float | None = None

    @property
    def boxes(self) -> tuple[tuple[float, float, float, float], ...]:
        """All bounding boxes for this citation (per-line phrase boxes, or the single bbox)."""
        if self.bboxes:
            return self.bboxes
        return (self.bbox,) if self.bbox is not None else ()


@dataclass(frozen=True)
class ExtractedField:
    """One extracted leaf value paired with its confidence score and resolved citations."""

    path: str
    value: Any
    confidence: float | None = None
    citations: tuple[Citation, ...] = ()


def _parse_json(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return json.loads(text)
        except ValueError:
            return None
    return value


def _parse_json_object(
    value: Mapping[str, Any] | str | None,
) -> Mapping[str, Any] | None:
    parsed = _parse_json(value)
    return parsed if isinstance(parsed, Mapping) else None


def _finite_float(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    f = float(value)
    return f if math.isfinite(f) else None


def _box(value: Any) -> tuple[float, float, float, float] | None:
    if not isinstance(value, (list, tuple)) or len(value) != 4:
        return None
    coords = [_finite_float(x) for x in value]
    if any(c is None for c in coords):
        return None
    return (coords[0], coords[1], coords[2], coords[3])  # type: ignore[return-value]


def _box_from_polygon(value: Any) -> tuple[float, float, float, float] | None:
    if not isinstance(value, (list, tuple)) or len(value) < 2:
        return None
    xs: list[float] = []
    ys: list[float] = []
    for pt in value:
        if not isinstance(pt, (list, tuple)) or len(pt) != 2:
            return None
        x, y = _finite_float(pt[0]), _finite_float(pt[1])
        if x is None or y is None:
            return None
        xs.append(x)
        ys.append(y)
    return (min(xs), min(ys), max(xs), max(ys))


def _node_bbox(node: Mapping[str, Any]) -> tuple[float, float, float, float] | None:
    return _box(node.get("bbox")) or _box_from_polygon(node.get("polygon"))


def _boxes(value: Any) -> tuple[tuple[float, float, float, float], ...]:
    if not isinstance(value, (list, tuple)):
        return ()
    out = [b for item in value if (b := _box(item)) is not None]
    return tuple(out)


def _union_box(
    boxes: Sequence[tuple[float, float, float, float]],
) -> tuple[float, float, float, float]:
    return (
        min(b[0] for b in boxes),
        min(b[1] for b in boxes),
        max(b[2] for b in boxes),
        max(b[3] for b in boxes),
    )


def _int_value(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _page_from_id(block_id: Any) -> int | None:
    if not isinstance(block_id, str) or not block_id.startswith("/page/"):
        return None
    parts = block_id.split("/")
    if len(parts) > 2 and parts[2].isdigit():
        return int(parts[2])
    return None


def _index_blocks(
    parsed: Mapping[str, Any] | Sequence[Any] | str | None,
) -> dict[str, dict[str, Any]]:
    """Index every block in ``result.json`` or ``result.chunks`` by its block ID."""
    doc = _parse_json(parsed)
    if not isinstance(doc, (Mapping, list)):
        return {}

    blocks: dict[str, dict[str, Any]] = {}

    # Chunks format: {"blocks": [...], "page_info": {"0": {"bbox": [...]}}}
    if isinstance(doc, Mapping) and isinstance(doc.get("blocks"), list):
        page_info = (
            doc.get("page_info") if isinstance(doc.get("page_info"), Mapping) else {}
        )
        for item in doc["blocks"]:
            if not isinstance(item, Mapping):
                continue
            block_id = item.get("id")
            if not isinstance(block_id, str) or not block_id:
                continue
            page = _int_value(item.get("page"))
            if page is None:
                page = _page_from_id(block_id)
            pinfo = None
            if page is not None and page_info:
                pinfo = page_info.get(str(page))
                if pinfo is None:
                    pinfo = page_info.get(page)
            page_bbox = (
                _node_bbox(pinfo)
                if isinstance(pinfo, Mapping)
                else _box(item.get("page_bbox"))
            )
            entry = dict(item)
            if (
                entry.get("bbox") is None
                and (poly_box := _box_from_polygon(entry.get("polygon"))) is not None
            ):
                entry["bbox"] = list(poly_box)
            if page is not None:
                entry["page"] = page
            if page_bbox is not None:
                entry["page_bbox"] = list(page_bbox)
            blocks[block_id] = entry

    # JSON tree format: {"children": [{"block_type": "Page", ...}]} or [Page, ...]
    page_counter = 0

    def walk(node: Any, page: int | None, page_bbox: Any) -> None:
        nonlocal page_counter
        if isinstance(node, list):
            for child in node:
                walk(child, page, page_bbox)
            return
        if not isinstance(node, Mapping):
            return
        cur_page, cur_page_bbox = page, page_bbox
        if node.get("block_type") == "Page":
            parsed_page = _int_value(node.get("page"))
            if parsed_page is None:
                parsed_page = _page_from_id(node.get("id"))
            if parsed_page is None:
                parsed_page = page_counter
            page_counter += 1
            cur_page = parsed_page
            if (pbox := _node_bbox(node)) is not None:
                cur_page_bbox = list(pbox)
        block_id = node.get("id")
        if isinstance(block_id, str) and block_id:
            resolved_page = _int_value(node.get("page"))
            if resolved_page is None:
                resolved_page = (
                    cur_page if cur_page is not None else _page_from_id(block_id)
                )
            existing = blocks.get(block_id)
            entry = dict(node)
            if (
                entry.get("bbox") is None
                and (poly_box := _box_from_polygon(entry.get("polygon"))) is not None
            ):
                entry["bbox"] = list(poly_box)
            if resolved_page is not None:
                entry["page"] = resolved_page
            if cur_page_bbox is not None and "page_bbox" not in entry:
                entry["page_bbox"] = cur_page_bbox
            elif (
                "page_bbox" not in entry
                and existing is not None
                and "page_bbox" in existing
            ):
                entry["page_bbox"] = existing["page_bbox"]
            blocks[block_id] = entry
        children = node.get("children")
        if isinstance(children, list):
            for child in children:
                walk(child, cur_page, cur_page_bbox)

    walk(doc, None, None)
    return blocks


def _resolve_citations(
    citations: Sequence[Any] | None,
    blocks: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[Citation, ...]:
    """Resolve block-ID or phrase-citation entries into ``Citation`` objects."""
    if not isinstance(citations, Sequence) or isinstance(citations, (str, bytes)):
        return ()

    out: list[Citation] = []
    for item in citations:
        if isinstance(item, str):
            block = blocks.get(item) if blocks else None
            page = _int_value(block.get("page")) if block else None
            if page is None:
                page = _page_from_id(item)
            out.append(
                Citation(
                    block_id=item,
                    page=page,
                    bbox=_node_bbox(block) if block else None,
                    page_bbox=_box(block.get("page_bbox")) if block else None,
                    block_type=block.get("block_type")
                    if block and isinstance(block.get("block_type"), str)
                    else None,
                    html=block.get("html")
                    if block and isinstance(block.get("html"), str)
                    else None,
                )
            )
        elif isinstance(item, Mapping):
            raw_block_id = item.get("block") or item.get("block_id")
            block_id = raw_block_id if isinstance(raw_block_id, str) else None
            block = blocks.get(block_id) if (blocks and block_id) else None
            page = _int_value(item.get("page"))
            if page is None and block is not None:
                page = _int_value(block.get("page"))
            if page is None:
                page = _page_from_id(block_id)
            phrase_bboxes = _boxes(item.get("bboxes"))
            phrase_bbox = _box(item.get("bbox"))
            if phrase_bbox is None and phrase_bboxes:
                phrase_bbox = _union_box(phrase_bboxes)
            elif phrase_bbox is None and block is not None:
                phrase_bbox = _node_bbox(block)
            out.append(
                Citation(
                    block_id=block_id,
                    page=page,
                    bbox=phrase_bbox,
                    bboxes=phrase_bboxes,
                    page_bbox=_box(block.get("page_bbox")) if block else None,
                    block_type=block.get("block_type")
                    if block and isinstance(block.get("block_type"), str)
                    else None,
                    html=block.get("html")
                    if block and isinstance(block.get("html"), str)
                    else None,
                    text=item.get("text")
                    if isinstance(item.get("text"), str)
                    else None,
                    offset=_int_value(item.get("offset")),
                    length=_int_value(item.get("length")),
                    score=_finite_float(item.get("score")),
                )
            )
    return tuple(out)


def _resolve_ref(ref: str, root: Mapping[str, Any]) -> Mapping[str, Any] | None:
    if ref == "#":
        return root
    if not ref.startswith("#/"):
        return None
    cur: Any = root
    for part in ref[2:].split("/"):
        part = part.replace("~1", "/").replace("~0", "~")
        if isinstance(cur, Mapping) and part in cur:
            cur = cur[part]
        else:
            return None
    return cur if isinstance(cur, Mapping) else None


def _schema_variants(
    node: Mapping[str, Any] | None,
    root: Mapping[str, Any] | None,
    seen: frozenset[str] = frozenset(),
) -> list[Mapping[str, Any]]:
    if not isinstance(node, Mapping):
        return []
    out: list[Mapping[str, Any]] = []
    ref = node.get("$ref")
    if isinstance(ref, str) and root is not None and ref not in seen:
        target = _resolve_ref(ref, root)
        if target is not None:
            out.extend(_schema_variants(target, root, seen | {ref}))
    out.append(node)
    for combiner in ("anyOf", "oneOf", "allOf"):
        branches = node.get(combiner)
        if isinstance(branches, list):
            for branch in branches:
                if isinstance(branch, Mapping):
                    out.extend(_schema_variants(branch, root, seen))
    return out


def _merge_schemas(schemas: list[Mapping[str, Any]]) -> Mapping[str, Any] | None:
    if not schemas:
        return None
    if len(schemas) == 1:
        return schemas[0]
    return {"anyOf": schemas}


def _schema_properties(
    node: Mapping[str, Any] | None, root: Mapping[str, Any] | None
) -> dict[str, Mapping[str, Any] | None]:
    collected: dict[str, list[Mapping[str, Any]]] = {}
    for variant in _schema_variants(node, root):
        raw = variant.get("properties")
        if isinstance(raw, Mapping):
            for k, v in raw.items():
                if not isinstance(k, str):
                    continue
                bucket = collected.setdefault(k, [])
                if isinstance(v, Mapping) and not any(
                    existing is v for existing in bucket
                ):
                    bucket.append(v)
    return {k: _merge_schemas(bucket) for k, bucket in collected.items()}


def _schema_additional_properties(
    node: Mapping[str, Any] | None, root: Mapping[str, Any] | None
) -> Mapping[str, Any] | None:
    found: list[Mapping[str, Any]] = []
    for variant in _schema_variants(node, root):
        addl = variant.get("additionalProperties")
        if isinstance(addl, Mapping) and not any(
            existing is addl for existing in found
        ):
            found.append(addl)
    return _merge_schemas(found)


def _schema_item_at(
    node: Mapping[str, Any] | None,
    root: Mapping[str, Any] | None,
    index: int,
) -> Mapping[str, Any] | None:
    found: list[Mapping[str, Any]] = []
    for variant in _schema_variants(node, root):
        prefix = variant.get("prefixItems")
        if (
            isinstance(prefix, list)
            and index < len(prefix)
            and isinstance(prefix[index], Mapping)
        ):
            item = prefix[index]
            if not any(existing is item for existing in found):
                found.append(item)
            continue
        items = variant.get("items")
        if isinstance(items, Mapping):
            if not any(existing is items for existing in found):
                found.append(items)
        elif (
            isinstance(items, list)
            and index < len(items)
            and isinstance(items[index], Mapping)
        ):
            item = items[index]
            if not any(existing is item for existing in found):
                found.append(item)
    return _merge_schemas(found)


def _is_extract_meta_sidecar(value: Any) -> bool:
    if not isinstance(value, Mapping) or not value:
        return False
    if not all(k in _META_SIDECAR_KEYS for k in value):
        return False
    if "confidence" in value:
        conf = value["confidence"]
        if conf is not None and (
            isinstance(conf, bool) or not isinstance(conf, (int, float))
        ):
            return False
    if "items" in value:
        items = value["items"]
        if not isinstance(items, list) or not all(
            isinstance(item, Mapping) for item in items
        ):
            return False
    return True


def _is_sidecar_key(
    key: str,
    obj: Mapping[str, Any],
    declared: Mapping[str, Mapping[str, Any] | None],
) -> bool:
    if key in declared:
        return False
    if key.endswith(_CITATIONS_SUFFIX):
        base = key[: -len(_CITATIONS_SUFFIX)]
        val = obj[key]
        return bool(base) and base in obj and (val is None or isinstance(val, list))
    if key.endswith(_META_SUFFIX):
        base = key[: -len(_META_SUFFIX)]
        return bool(base) and base in obj and _is_extract_meta_sidecar(obj[key])
    return False


def _meta_confidence(meta: Any) -> float | None:
    if not isinstance(meta, Mapping):
        return None
    return _finite_float(meta.get("confidence"))


def _item_citations(raw_citations: Any, index: int) -> list[Any]:
    if not isinstance(raw_citations, list):
        return []
    indexed = [
        c
        for c in raw_citations
        if isinstance(c, Mapping) and _int_value(c.get("value_index")) is not None
    ]
    if not indexed:
        return raw_citations
    matched = [c for c in indexed if _int_value(c.get("value_index")) == index]
    if matched:
        return matched
    return [
        c
        for c in raw_citations
        if not (isinstance(c, Mapping) and _int_value(c.get("value_index")) is not None)
    ]


def _without_value_index(citations: list[Any]) -> list[Any]:
    out: list[Any] = []
    for c in citations:
        if isinstance(c, Mapping) and "value_index" in c:
            out.append({k: v for k, v in c.items() if k != "value_index"})
        else:
            out.append(c)
    return out


def extracted_data(
    extraction_schema_json: Mapping[str, Any] | str | None,
    *,
    schema: Mapping[str, Any] | str | None = None,
) -> dict[str, Any]:
    """Return extracted values with Extract-added ``*_citations`` and ``*_meta`` removed.

    Customer-declared properties ending in ``_citations`` or ``_meta`` are kept
    when ``schema`` is passed; non-sidecar ``*_meta`` values (such as a string
    or an object with custom keys) are also kept even without ``schema``.
    """
    data = _parse_json_object(extraction_schema_json)
    if data is None:
        return {}
    schema_root = _parse_json_object(schema)

    def clean(node: Any, schema_node: Mapping[str, Any] | None) -> Any:
        if isinstance(node, Mapping):
            declared = _schema_properties(schema_node, schema_root)
            addl = _schema_additional_properties(schema_node, schema_root)
            return {
                k: clean(v, declared[k] if k in declared else addl)
                for k, v in node.items()
                if not _is_sidecar_key(k, node, declared)
            }
        if isinstance(node, list):
            return [
                clean(item, _schema_item_at(schema_node, schema_root, i))
                for i, item in enumerate(node)
            ]
        return node

    return clean(data, schema_root)


def extracted_fields(
    extraction_schema_json: Mapping[str, Any] | str | None,
    parsed_json: Mapping[str, Any] | Sequence[Any] | str | None = None,
    *,
    schema: Mapping[str, Any] | str | None = None,
) -> list[ExtractedField]:
    """Walk an extraction payload and return one ``ExtractedField`` per leaf.

    Each returned field pairs its path (for example ``"invoice_number"``,
    ``"tags[0]"``, or ``"line_items[1].amount"``) with its value, confidence
    score (``float | None``), and resolved ``Citation`` objects.

    Args:
        extraction_schema_json: ``result.extraction_schema_json`` (JSON string
            or already-parsed dict, e.g. from a pipeline step).
        parsed_json: Optional ``result.json`` or ``result.chunks`` used to
            resolve block IDs to bounding boxes, pages, and HTML.
        schema: Optional JSON Schema used to disambiguate customer-declared
            ``*_meta`` or ``*_citations`` fields.
    """
    return _extracted_fields_with_blocks(
        extraction_schema_json, _index_blocks(parsed_json), schema=schema
    )


def _extracted_fields_with_blocks(
    extraction_schema_json: Mapping[str, Any] | str | None,
    blocks: Mapping[str, Mapping[str, Any]],
    *,
    schema: Mapping[str, Any] | str | None = None,
) -> list[ExtractedField]:
    data = _parse_json_object(extraction_schema_json)
    if data is None:
        return []
    schema_root = _parse_json_object(schema)
    out: list[ExtractedField] = []

    def walk_object(
        obj: Mapping[str, Any],
        prefix: str,
        schema_node: Mapping[str, Any] | None,
    ) -> None:
        declared = _schema_properties(schema_node, schema_root)
        addl = _schema_additional_properties(schema_node, schema_root)
        for key, value in obj.items():
            if _is_sidecar_key(key, obj, declared):
                continue
            path = f"{prefix}.{key}" if prefix else key
            cite_key = f"{key}{_CITATIONS_SUFFIX}"
            meta_key = f"{key}{_META_SUFFIX}"
            raw_citations = (
                obj.get(cite_key)
                if cite_key in obj and _is_sidecar_key(cite_key, obj, declared)
                else None
            )
            raw_meta = (
                obj.get(meta_key)
                if meta_key in obj and _is_sidecar_key(meta_key, obj, declared)
                else None
            )
            child_schema = declared[key] if key in declared else addl
            walk_value(value, path, raw_citations, raw_meta, child_schema)

    def walk_value(
        value: Any,
        path: str,
        raw_citations: Any,
        raw_meta: Any,
        schema_node: Mapping[str, Any] | None,
    ) -> None:
        if isinstance(value, Mapping):
            if value:
                walk_object(value, path, schema_node)
            else:
                out.append(
                    ExtractedField(
                        path=path,
                        value={},
                        confidence=_meta_confidence(raw_meta),
                        citations=_resolve_citations(raw_citations, blocks),
                    )
                )
            return

        if isinstance(value, list):
            if not value:
                out.append(
                    ExtractedField(
                        path=path,
                        value=[],
                        confidence=_meta_confidence(raw_meta),
                        citations=_resolve_citations(raw_citations, blocks),
                    )
                )
                return
            meta_items = (
                raw_meta.get("items")
                if isinstance(raw_meta, Mapping)
                and isinstance(raw_meta.get("items"), list)
                else None
            )
            for i, item in enumerate(value):
                item_path = f"{path}[{i}]"
                item_schema = _schema_item_at(schema_node, schema_root, i)
                item_meta = (
                    meta_items[i]
                    if meta_items is not None and i < len(meta_items)
                    else None
                )
                if isinstance(item, Mapping):
                    walk_value(item, item_path, None, item_meta, item_schema)
                else:
                    child_cites = _item_citations(raw_citations, i)
                    if isinstance(item, list):
                        # Avoid re-filtering inner list items against the outer element's value_index.
                        child_cites = _without_value_index(child_cites)
                    walk_value(
                        item,
                        item_path,
                        child_cites,
                        item_meta,
                        item_schema,
                    )
            return

        out.append(
            ExtractedField(
                path=path,
                value=value,
                confidence=_meta_confidence(raw_meta),
                citations=_resolve_citations(raw_citations, blocks),
            )
        )

    walk_object(data, "", schema_root)
    return out
