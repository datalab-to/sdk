"""to_dict() for the result types: a JSON-safe copy, and a compact one
without base64 data."""

import dataclasses
import decimal
import json
import math
from dataclasses import fields
from pathlib import Path
from typing import Any, ClassVar, Dict, Tuple


def _json_safe(value: Any) -> Any:
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, decimal.Decimal):
        value = float(value)
    if isinstance(value, float) and not math.isfinite(value):
        # NaN and Infinity are not JSON: strict readers reject them.
        return None
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _json_safe(getattr(value, f.name)) for f in fields(value)}
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


# The keys of a parse JSON tree or chunk list that hold its blocks: a page's
# or block's children, and the chunk list's blocks.
_BLOCK_EDGES = ("children", "blocks")


def _without_block_images(value: Any) -> Any:
    """A parse JSON tree or chunk list without each block's images, a map of
    image names to base64 data. Only blocks, reached through children and
    blocks, lose their images; metadata and every other value stay."""
    if isinstance(value, list):
        return [_without_block_images(v) for v in value]
    if not isinstance(value, dict):
        return value
    node = dict(value)
    if isinstance(node.get("images"), dict):
        del node["images"]
    for edge in _BLOCK_EDGES:
        if isinstance(node.get(edge), list):
            node[edge] = [_without_block_images(v) for v in node[edge]]
    return node


def _tree_without_block_images(value: Any) -> Any:
    """_without_block_images for a json or chunks field. The agent's json and
    chunks can arrive as JSON text, which stays text; only the field's own
    value is parsed, never a string inside the tree."""
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return value
        if isinstance(parsed, (dict, list)):
            return json.dumps(_without_block_images(parsed))
        return value
    return _without_block_images(value)


class _ResultDict:
    """to_dict() for the result types."""

    # Fields that hold base64 data: images or a whole file.
    _BASE64_FIELDS: ClassVar[Tuple[str, ...]] = ()
    # Parse JSON trees and chunk lists, whose blocks carry their own images.
    _BLOCK_TREE_FIELDS: ClassVar[Tuple[str, ...]] = ()

    def to_dict(self, exclude_base64: bool = False) -> Dict[str, Any]:
        """The result as a JSON-safe dict, for example to store or pass on.

        Args:
            exclude_base64: Leave out the base64 data, which can be large:
                the fields that hold images or a whole file (such as
                output_base64), which are left out of the dict rather than
                set to None, and the images of each block in json and
                chunks. Text, scores, counts and metadata stay.

        NaN and Infinity become None, so strict JSON readers accept the dict.
        """
        data = _json_safe(self)
        if exclude_base64:
            for name in self._BASE64_FIELDS:
                data.pop(name, None)
            for name in self._BLOCK_TREE_FIELDS:
                data[name] = _tree_without_block_images(data[name])
        return data
