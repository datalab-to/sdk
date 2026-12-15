"""
Datalab SDK data models
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any, Union, Literal
from pathlib import Path
import inspect
import json
import base64
import warnings

from datalab_sdk._output_names import output_file
from datalab_sdk._result_dict import _ResultDict
from datalab_sdk.extraction import (
    ExtractedField,
    _extracted_fields_with_blocks,
    _index_blocks,
    extracted_data as _extracted_data,
)


def _warn_outside_sdk(message: str, category: type[Warning]) -> None:
    """Emit a warning attributed to the first stack frame outside datalab_sdk."""
    stacklevel = 2
    frame = inspect.currentframe()
    try:
        frame = frame.f_back if frame is not None else None
        while frame is not None:
            module = frame.f_globals.get("__name__", "")
            if module not in ("datalab_sdk", "dataclasses") and not module.startswith(
                "datalab_sdk."
            ):
                break
            stacklevel += 1
            frame = frame.f_back
    finally:
        del frame
    warnings.warn(message, category, stacklevel=stacklevel)


@dataclass
class ProcessingOptions:
    """Options that most processing endpoints accept.

    Every option maps to the API form field with the same name. The SDK
    sends a field only when its value is not None.
    """

    # Common options
    max_pages: Optional[int] = None
    skip_cache: bool = False
    page_range: Optional[str] = None

    def to_form_data(self) -> Dict[str, Any]:
        """Convert to form data format for API requests"""
        form_data = {}

        # Add non-None values
        for key, value in self.__dict__.items():
            if value is not None:
                if isinstance(value, bool):
                    form_data[key] = (None, value)
                elif isinstance(value, (dict, list)):
                    form_data[key] = (None, json.dumps(value, indent=2))
                else:
                    form_data[key] = (None, value)

        return form_data


# Keys of the convert `additional_config` JSON that ConvertOptions exposes as
# typed boolean fields. The API accepts these keys inside additional_config.
_ADDITIONAL_CONFIG_FLAGS = (
    "keep_spreadsheet_formatting",
    "keep_pageheader_in_output",
    "keep_pagefooter_in_output",
)


@dataclass
class ConvertOptions(ProcessingOptions):
    """Options for document conversion via the /convert endpoint.

    Note: the SDK default for `mode` is "fast". The API default is
    "balanced". Set `mode` explicitly to choose the mode.
    """

    paginate: bool = False
    disable_image_extraction: bool = False
    disable_image_captions: bool = False
    fence_synthetic_captions: bool = False
    additional_config: Optional[Dict[str, Any]] = None
    save_checkpoint: bool = False
    output_format: str = (
        "markdown"  # markdown, json, html, chunks (comma-separated for multiple)
    )
    mode: str = "fast"  # lite, fast, balanced, accurate
    keep_spreadsheet_formatting: bool = False  # sent inside additional_config
    webhook_url: Optional[str] = None
    # Comma-separated list of extra features: 'track_changes',
    # 'chart_understanding', 'table_cell_bboxes', 'list_item_bboxes',
    # 'extract_links', 'extract_bookmarks', 'infographic', 'new_block_types'
    extras: Optional[str] = None
    add_block_ids: bool = False  # add block IDs to HTML output
    include_markdown_in_chunks: bool = (
        False  # include markdown field in chunks/JSON output
    )
    token_efficient_markdown: bool = False  # optimize markdown for LLM token usage
    # Merge tables, paragraphs and lists that continue across pages.
    # The API bills a compute surcharge for this option.
    merge_cross_page: bool = False
    # Predict per-word bounding boxes with confidence scores (HTML output).
    word_bboxes: bool = False
    # Return compact HTML instead of indented HTML.
    disable_html_prettify: bool = False
    # Transcribe text character for character, with no normalization.
    exact_transcription: bool = False
    keep_pageheader_in_output: bool = False  # sent inside additional_config
    keep_pagefooter_in_output: bool = False  # sent inside additional_config
    # Residency region override, for example "us" or "eu". When you set it,
    # send the document as file_url (or a datalab:// file reference).
    processing_location: Optional[str] = None

    def to_form_data(self) -> Dict[str, Any]:
        """Convert to form data format for API requests"""
        form_data = super().to_form_data()

        # The typed additional_config flags go inside additional_config,
        # not at the top level.
        for flag in _ADDITIONAL_CONFIG_FLAGS:
            form_data.pop(flag, None)

        additional_config_dict = {}
        if self.additional_config:
            additional_config_dict.update(self.additional_config)
        for flag in _ADDITIONAL_CONFIG_FLAGS:
            if getattr(self, flag):
                additional_config_dict[flag] = True

        if additional_config_dict:
            form_data["additional_config"] = (None, json.dumps(additional_config_dict))

        return form_data


@dataclass
class ExtractOptions(ProcessingOptions):
    """Options for structured data extraction via the /extract endpoint.

    Parsing on /extract is managed automatically ("fast" in the US and for
    fast/turbo extraction; "accurate" for EU balanced/accurate on the legacy
    pipeline; or reuses the parse from `checkpoint_id`). `mode` is deprecated
    and ignored.
    """

    page_schema: str = (
        ""  # JSON schema with 'properties' key. Mutually exclusive with schema_id.
    )
    schema_id: Optional[str] = (
        None  # ID of a saved extraction schema (e.g. sch_k8Hx9mP2nQ4v). Mutually exclusive with page_schema.
    )
    schema_version: Optional[int] = (
        None  # Version of the schema. Only valid with schema_id.
    )
    checkpoint_id: Optional[str] = (
        None  # From previous /convert with save_checkpoint=true
    )
    # Deprecated: parsing on /extract is managed automatically. Setting `mode`
    # emits a DeprecationWarning and is ignored (not sent to the API).
    mode: Optional[str] = None
    # Extraction mode: fast, balanced, accurate ("turbo" is accepted as a
    # legacy alias for "fast"). None lets the API choose (default: balanced).
    extraction_mode: Optional[str] = None
    # Citation granularity: "block" (the API default) returns block ids;
    # "phrase" (open beta) returns the words, offsets, match score and box of
    # each value.
    citation_granularity: Optional[str] = None
    output_format: str = "markdown"  # markdown, json, html, chunks
    save_checkpoint: bool = False
    webhook_url: Optional[str] = None
    processing_location: Optional[str] = None  # residency region, e.g. "eu"

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "mode" and value is not None:
            _warn_outside_sdk(
                "ExtractOptions.mode is deprecated and ignored: parsing on "
                "/extract is managed automatically (fast in the US; accurate "
                "for EU balanced/accurate). Use a Convert -> Extract pipeline "
                "or pass a checkpoint_id from convert() to control the parse.",
                DeprecationWarning,
            )
        super().__setattr__(name, value)

    def to_form_data(self) -> Dict[str, Any]:
        """Convert to form data format for API requests"""
        form_data = super().to_form_data()
        form_data.pop("mode", None)
        # When using schema_id, suppress the empty default page_schema
        if self.schema_id and not self.page_schema:
            form_data.pop("page_schema", None)
        return form_data


@dataclass
class SegmentOptions(ProcessingOptions):
    """Options for document segmentation via the /segment endpoint"""

    # Required. JSON object with 'segments', and optional
    # 'segmentation_strategy', 'granularity' and 'prompt' keys.
    segmentation_schema: str = ""
    checkpoint_id: Optional[str] = (
        None  # From previous /convert with save_checkpoint=true
    )
    mode: str = "fast"  # fast, balanced, accurate
    save_checkpoint: bool = False
    webhook_url: Optional[str] = None
    processing_location: Optional[str] = None  # residency region, e.g. "eu"


@dataclass
class CustomProcessorOptions(ProcessingOptions):
    """Options for running a custom processor via /custom-processor.

    Deprecated: use AgentOptions with processor="cp_XXXXX" and run_agent().
    """

    pipeline_id: str = ""  # Required - custom processor ID (cp_XXXXX format)
    version: Optional[int] = (
        None  # Specify processor version to run (default: active version)
    )
    mode: str = "fast"  # fast, balanced, accurate
    output_format: str = "markdown"  # markdown, json, html, chunks
    paginate: bool = (
        False  # Separate pages with horizontal rules containing page numbers
    )
    add_block_ids: bool = False  # Add data-block-id attributes to HTML elements
    include_markdown_in_chunks: bool = (
        False  # Include markdown field in chunks/JSON output
    )
    disable_image_extraction: bool = False  # Disable image extraction from the document
    disable_image_captions: bool = (
        False  # Disable synthetic image captions/descriptions
    )
    webhook_url: Optional[str] = None
    disable_html_prettify: bool = False  # Return compact HTML
    exact_transcription: bool = False  # Transcribe text character for character
    processing_location: Optional[str] = None  # residency region, e.g. "eu"

    @property
    def processor_id(self) -> str:
        """Alias for pipeline_id (the API wire format uses pipeline_id)"""
        return self.pipeline_id

    @processor_id.setter
    def processor_id(self, value: str):
        self.pipeline_id = value


# Backward-compatible alias
CustomPipelineOptions = CustomProcessorOptions


@dataclass
class TrackChangesOptions(ProcessingOptions):
    """Options for the /track-changes endpoint (DOCX or PDF input)"""

    output_format: str = "markdown,html,chunks"  # comma-separated
    paginate: bool = False
    webhook_url: Optional[str] = None
    processing_location: Optional[str] = None  # residency region, e.g. "eu"


@dataclass
class OCROptions(ProcessingOptions):
    """Options for the deprecated /ocr endpoint"""

    processing_location: Optional[str] = None  # residency region, e.g. "eu"


@dataclass
class RedactOptions:
    """Options for whole-document redaction via /redact.

    A custom spec replaces matching fields of the preset. Provide goal, rules,
    and keep to override all three fields. Redaction does not support
    page_range/max_pages.
    """

    preset: Optional[str] = "personal_information"
    redaction_spec: Optional[Union[Dict[str, Any], str]] = None
    skip_cache: bool = False
    processing_location: Optional[str] = None

    def to_form_data(self) -> Dict[str, Any]:
        return ProcessingOptions.to_form_data(self)


@dataclass
class FormFillingOptions(ProcessingOptions):
    """Options for form filling via the /fill endpoint.

    The /fill endpoint does not accept max_pages. Use page_range instead.
    """

    field_data: Dict[str, Dict[str, str]] = field(default_factory=dict)
    context: Optional[str] = None  # Optional context to guide form filling
    confidence_threshold: float = 0.5  # No effect: the API accepts and ignores it
    processing_location: Optional[str] = None  # residency region, e.g. "eu"

    def to_form_data(self) -> Dict[str, Any]:
        """Convert to form data format for API requests"""
        if self.max_pages is not None:
            warnings.warn(
                "The /fill endpoint ignores max_pages. Use page_range instead.",
                UserWarning,
                stacklevel=3,
            )

        # Start with parent's form data
        form_data = super().to_form_data()
        form_data.pop("max_pages", None)

        # field_data must be JSON string
        form_data["field_data"] = (None, json.dumps(self.field_data))

        # Add context if provided
        if self.context is not None:
            form_data["context"] = (None, self.context)

        # Add confidence_threshold
        form_data["confidence_threshold"] = (None, str(self.confidence_threshold))

        return form_data


@dataclass
class FormFieldsOptions(ProcessingOptions):
    """Options for finding fillable fields via the /form-fields endpoint"""

    webhook_url: Optional[str] = None
    processing_location: Optional[str] = None  # residency region, e.g. "eu"
    # Also read the page text (fast mode OCR, in parallel) and put each field into
    # it. Slower, and billed as a fast parse plus form fields.
    include_text: bool = False


@dataclass
class AgentOptions:
    """Open-beta options for running a published agent processor via /agent.

    `processor` is required. It is a processor ID such as "cp_abc123", or an
    ID pinned to a version such as "cp_abc123@2.0". The SDK sends an option
    only when its value is not None, so the API defaults apply otherwise.
    """

    processor: str = ""
    # Verification effort before the run may finish: fast, balanced, accurate.
    # The API default is "fast".
    verification_effort: Optional[str] = None
    # Return the images of the run inline as base64.
    return_images: bool = False
    # "balanced" checks and corrects the output in more depth. "fast" returns
    # sooner at a lower cost. The API default is "balanced".
    mode: Optional[str] = None
    skip_cache: bool = False
    webhook_url: Optional[str] = None
    processing_location: Optional[str] = None  # residency region, e.g. "eu"

    def to_form_data(self) -> Dict[str, Any]:
        """Convert to form data format for API requests"""
        return ProcessingOptions.to_form_data(self)


@dataclass
class ConversionResult(_ResultDict):
    """Result from document conversion"""

    _BASE64_FIELDS = ("images",)
    _BLOCK_TREE_FIELDS = ("json", "chunks")

    success: bool
    output_format: str
    markdown: Optional[str] = None
    html: Optional[str] = None
    json: Optional[Dict[str, Any]] = None
    chunks: Optional[Dict[str, Any]] = None
    extraction_schema_json: Optional[str] = None
    segmentation_results: Optional[Dict[str, Any]] = None
    images: Optional[Dict[str, str]] = None
    metadata: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    error_in: Optional[Literal["VALIDATION", "INFERENCE", "OTHER"]] = None
    page_count: Optional[int] = None
    status: str = "complete"
    checkpoint_id: Optional[str] = None
    versions: Optional[Union[Dict[str, Any], str]] = None
    parse_quality_score: Optional[float] = None
    runtime: Optional[float] = None
    cost_breakdown: Optional[Dict[str, Any]] = None
    request_id: Optional[str] = None
    # Signed URL of the full result. The SDK downloads it for you.
    result_url: Optional[str] = None
    expires_in: Optional[int] = None
    # Deprecated: background extraction confidence scoring is retired.
    # Always None on new requests; historical runs may still populate these.
    extraction_score_average: Optional[float] = None
    extraction_scoring_status: Optional[str] = None
    extraction_mode: Optional[str] = None
    segmentation_schema: Optional[str] = None
    # True when the run reused a checkpoint of the same file.
    checkpoint_reused: Optional[bool] = None
    progress_percent: Optional[int] = None

    def extracted_data(
        self, schema: Optional[Union[Dict[str, Any], str]] = None
    ) -> Dict[str, Any]:
        """Return extracted values stripped of Extract-added ``*_citations`` and ``*_meta``."""
        return _extracted_data(self.extraction_schema_json, schema=schema)

    def extracted_fields(
        self, schema: Optional[Union[Dict[str, Any], str]] = None
    ) -> List[ExtractedField]:
        """Return one :class:`ExtractedField` per leaf with confidence and resolved citation boxes."""
        blocks = _index_blocks(self.json) or _index_blocks(self.chunks)
        return _extracted_fields_with_blocks(
            self.extraction_schema_json,
            blocks,
            schema=schema,
        )

    def save_output(
        self, output_path: Union[str, Path], save_images: bool = True
    ) -> None:
        """Save the conversion output to files"""
        output_path = Path(output_path)

        # Save main content
        if self.markdown:
            with open(output_file(output_path, ".md"), "w", encoding="utf-8") as f:
                f.write(self.markdown)

        if self.html:
            with open(output_file(output_path, ".html"), "w", encoding="utf-8") as f:
                f.write(self.html)

        if self.json:
            with open(output_file(output_path, ".json"), "w", encoding="utf-8") as f:
                json.dump(self.json, f, indent=2)

        if self.chunks:
            with open(
                output_file(output_path, ".chunks.json"), "w", encoding="utf-8"
            ) as f:
                json.dump(self.chunks, f, indent=2)

        if self.extraction_schema_json:
            with open(
                output_file(output_path, "_extraction_results.json"),
                "w",
                encoding="utf-8",
            ) as f:
                f.write(self.extraction_schema_json)

        # Save images if present
        if save_images and self.images:
            images_dir = output_path.parent
            images_dir.mkdir(exist_ok=True)

            for filename, base64_data in self.images.items():
                image_path = images_dir / filename
                with open(image_path, "wb") as f:
                    f.write(base64.b64decode(base64_data))

        # Save metadata if present
        if self.metadata:
            with open(
                output_file(output_path, ".metadata.json"), "w", encoding="utf-8"
            ) as f:
                json.dump(self.metadata, f, indent=2)


@dataclass
class UploadedFileMetadata:
    """Metadata for an uploaded file"""

    file_id: int
    original_filename: str
    content_type: str
    reference: str
    upload_status: str  # "pending", "completed", "failed"
    file_size: Optional[int] = None
    created: Optional[str] = None
    error: Optional[str] = None


@dataclass
class OCRResult(_ResultDict):
    """Result from OCR processing"""

    success: bool
    pages: List[Dict[str, Any]]
    error: Optional[str] = None
    page_count: Optional[int] = None
    status: str = "complete"
    versions: Optional[Union[Dict[str, Any], str]] = None
    cost_breakdown: Optional[Dict[str, Any]] = None
    request_id: Optional[str] = None
    progress_percent: Optional[int] = None

    def get_text(self, page_num: Optional[int] = None) -> str:
        """Extract text from OCR results"""
        if page_num is not None:
            # Get text from specific page
            page = next((p for p in self.pages if p.get("page") == page_num), None)
            if page:
                return "\n".join([line["text"] for line in page.get("text_lines", [])])
            return ""
        else:
            # Get all text
            all_text = []
            for page in self.pages:
                page_text = "\n".join(
                    [line["text"] for line in page.get("text_lines", [])]
                )
                all_text.append(page_text)
            return "\n\n".join(all_text)

    def save_output(self, output_path: Union[str, Path]) -> None:
        """Save the OCR output to a text file"""
        output_path = Path(output_path)

        # Save as text file
        with open(output_file(output_path, ".txt"), "w", encoding="utf-8") as f:
            json.dump(self.pages, f, indent=2)

        # Save detailed OCR data as JSON
        with open(output_file(output_path, ".ocr.json"), "w", encoding="utf-8") as f:
            json.dump(
                {
                    "success": self.success,
                    "pages": self.pages,
                    "error": self.error,
                    "page_count": self.page_count,
                    "status": self.status,
                },
                f,
                indent=2,
            )


@dataclass
class RedactResult(_ResultDict):
    """Redacted PDF and verification report.

    A completed request can return success=False and an available PDF.
    Inspect verdict and failing_checks before using or sharing the PDF.
    """

    _BASE64_FIELDS = ("output_base64",)

    status: str
    success: Optional[bool] = None
    error: Optional[str] = None
    verdict: Optional[str] = None
    withheld: Optional[bool] = None
    output_base64: Optional[str] = None
    targets_removed_count: Optional[int] = None
    targets_not_found_count: Optional[int] = None
    failing_checks: Optional[List[Dict[str, Any]]] = None
    boxes_applied: Optional[int] = None
    pages_rewritten: Optional[List[int]] = None
    text_layer_skipped: Optional[List[int]] = None
    runtime: Optional[float] = None
    page_count: Optional[int] = None
    cost_breakdown: Optional[Dict[str, Any]] = None
    versions: Optional[Union[Dict[str, Any], str]] = None
    request_id: Optional[str] = None
    result_url: Optional[str] = None
    expires_in: Optional[int] = None
    progress_percent: Optional[int] = None

    def save_output(self, output_path: Union[str, Path]) -> None:
        """Save the available PDF, including one that failed verification."""
        if not self.output_base64:
            raise ValueError("No output data available to save")
        output_file(Path(output_path), ".pdf").write_bytes(
            base64.b64decode(self.output_base64)
        )


@dataclass
class FormFillingResult(_ResultDict):
    """Result from form filling"""

    _BASE64_FIELDS = ("output_base64",)

    status: str
    success: Optional[bool] = None
    error: Optional[str] = None
    error_in: Optional[Literal["VALIDATION", "INFERENCE", "OTHER"]] = None
    output_format: Optional[str] = None  # "pdf" or "png"
    output_base64: Optional[str] = None  # Base64-encoded filled form
    fields_filled: Optional[List[str]] = (
        None  # List of field keys that were successfully filled
    )
    fields_not_found: Optional[List[str]] = (
        None  # List of field keys that couldn't be matched
    )
    runtime: Optional[float] = None
    page_count: Optional[int] = None
    cost_breakdown: Optional[Dict[str, Any]] = None
    versions: Optional[Union[Dict[str, Any], str]] = None
    request_id: Optional[str] = None
    result_url: Optional[str] = None
    expires_in: Optional[int] = None
    progress_percent: Optional[int] = None

    def save_output(self, output_path: Union[str, Path]) -> None:
        """Save the filled form to a file"""
        output_path = Path(output_path)

        if not self.output_base64:
            raise ValueError("No output data available to save")

        # Determine file extension based on output_format
        if self.output_format == "png":
            output_path = output_file(output_path, ".png")
        elif self.output_format == "pdf":
            output_path = output_file(output_path, ".pdf")
        else:
            # Default to PDF if format is unknown
            output_path = output_file(output_path, ".pdf")

        # Decode and save base64 data
        with open(output_path, "wb") as f:
            f.write(base64.b64decode(self.output_base64))

        # Save metadata if available
        metadata = {
            "status": self.status,
            "success": self.success,
            "error": self.error,
            "output_format": self.output_format,
            "fields_filled": self.fields_filled,
            "fields_not_found": self.fields_not_found,
            "runtime": self.runtime,
            "page_count": self.page_count,
            "cost_breakdown": self.cost_breakdown,
            "versions": self.versions,
        }

        with open(
            output_file(output_path, ".metadata.json"), "w", encoding="utf-8"
        ) as f:
            json.dump(metadata, f, indent=2)


@dataclass
class CreateDocumentResult(_ResultDict):
    """Result from document creation (/create-document endpoint)"""

    _BASE64_FIELDS = ("output_base64",)

    status: str
    success: Optional[bool] = None
    error: Optional[str] = None
    output_format: Optional[str] = None  # "docx"
    output_base64: Optional[str] = None  # Base64-encoded document
    runtime: Optional[float] = None
    page_count: Optional[int] = None
    cost_breakdown: Optional[Dict[str, Any]] = None
    versions: Optional[Union[Dict[str, Any], str]] = None
    request_id: Optional[str] = None
    result_url: Optional[str] = None
    expires_in: Optional[int] = None
    progress_percent: Optional[int] = None

    def save_output(self, output_path: Union[str, Path]) -> None:
        """Save the created document to a file"""
        output_path = Path(output_path)

        if not self.output_base64:
            raise ValueError("No output data available to save")

        output_path = output_file(output_path, ".docx")

        with open(output_path, "wb") as f:
            f.write(base64.b64decode(self.output_base64))


@dataclass
class AgentResult(_ResultDict):
    """Result from an open-beta published agent processor run (/agent endpoint)"""

    _BASE64_FIELDS = ("images", "accessible_pdf")
    _BLOCK_TREE_FIELDS = ("json", "chunks")

    status: str
    success: Optional[bool] = None
    error: Optional[str] = None
    output_shape: Optional[str] = None  # parse, json, wcag, jats, segment
    finished: Optional[bool] = None
    turns: Optional[int] = None
    markdown: Optional[str] = None
    html: Optional[str] = None
    json: Optional[Union[Dict[str, Any], str]] = None
    chunks: Optional[Union[Dict[str, Any], str]] = None
    extraction_schema_json: Optional[Union[Dict[str, Any], str]] = None
    segments: Optional[List[Dict[str, Any]]] = None
    metadata: Optional[Dict[str, Any]] = None
    verdict: Optional[str] = None
    jats_xml: Optional[str] = None
    accessible_pdf: Optional[str] = None  # base64 PDF for the 'wcag' shape
    images: Optional[Dict[str, str]] = None
    verifier_metrics: Optional[List[Dict[str, Any]]] = None
    page_count: Optional[int] = None
    cost_breakdown: Optional[Dict[str, Any]] = None
    parse_quality_score: Optional[float] = None
    runtime: Optional[float] = None
    versions: Optional[Union[Dict[str, Any], str]] = None
    request_id: Optional[str] = None
    result_url: Optional[str] = None
    expires_in: Optional[int] = None
    progress_percent: Optional[int] = None

    def extracted_data(
        self, schema: Optional[Union[Dict[str, Any], str]] = None
    ) -> Dict[str, Any]:
        """Return extracted values stripped of Extract-added ``*_citations`` and ``*_meta``."""
        return _extracted_data(self.extraction_schema_json, schema=schema)

    def extracted_fields(
        self, schema: Optional[Union[Dict[str, Any], str]] = None
    ) -> List[ExtractedField]:
        """Return one :class:`ExtractedField` per leaf with confidence and resolved citation boxes."""
        blocks = _index_blocks(self.json) or _index_blocks(self.chunks)
        return _extracted_fields_with_blocks(
            self.extraction_schema_json,
            blocks,
            schema=schema,
        )

    def save_output(
        self, output_path: Union[str, Path], save_images: bool = True
    ) -> None:
        """Save the agent outputs to files next to output_path"""
        output_path = Path(output_path)

        if self.markdown:
            output_file(output_path, ".md").write_text(self.markdown, encoding="utf-8")
        if self.html:
            output_file(output_path, ".html").write_text(self.html, encoding="utf-8")
        for value, suffix in (
            (self.json, ".json"),
            (self.chunks, ".chunks.json"),
            (self.extraction_schema_json, ".extraction.json"),
            (self.segments, ".segments.json"),
        ):
            if value:
                text = value if isinstance(value, str) else json.dumps(value, indent=2)
                output_file(output_path, suffix).write_text(text, encoding="utf-8")
        if self.jats_xml:
            output_file(output_path, ".xml").write_text(self.jats_xml, encoding="utf-8")
        if self.accessible_pdf:
            output_file(output_path, ".pdf").write_bytes(
                base64.b64decode(self.accessible_pdf)
            )
        if save_images and self.images:
            for filename, base64_data in self.images.items():
                (output_path.parent / filename).write_bytes(
                    base64.b64decode(base64_data)
                )
        if self.metadata:
            output_file(output_path, ".metadata.json").write_text(
                json.dumps(self.metadata, indent=2), encoding="utf-8"
            )


@dataclass
class FormFieldsResult(_ResultDict):
    """Result from fillable field detection (/form-fields endpoint)

    Each page is a dict with 'page', 'fields' and 'error' keys. Each field
    has 'field_type', 'bbox' ([x0, y0, x1, y1] as page fractions), 'label'
    (the printed label) and 'name' (a short descriptive name, empty when the
    printed label is enough).

    With FormFieldsOptions(include_text=True), each page also has 'text' (the
    page text with every field marked where a reader meets it) and 'json' is
    the fast mode parse JSON with an <input data-field-index> tag in the HTML
    of each block that holds a field. 'text_error' is set when the page text
    could not be read; the fields are still returned.
    """

    _BLOCK_TREE_FIELDS = ("json",)

    status: str
    success: Optional[bool] = None
    error: Optional[str] = None
    pages: Optional[List[Dict[str, Any]]] = None
    json: Optional[Dict[str, Any]] = None
    text_error: Optional[str] = None
    page_count: Optional[int] = None
    cost_breakdown: Optional[Dict[str, Any]] = None
    runtime: Optional[float] = None
    versions: Optional[Union[Dict[str, Any], str]] = None
    request_id: Optional[str] = None
    result_url: Optional[str] = None
    expires_in: Optional[int] = None
    progress_percent: Optional[int] = None

    def save_output(self, output_path: Union[str, Path]) -> None:
        """Save the detected fields to a JSON file"""
        output_path = Path(output_path)
        output_file(output_path, ".form_fields.json").write_text(
            json.dumps(
                {
                    "status": self.status,
                    "success": self.success,
                    "error": self.error,
                    "pages": self.pages,
                    "json": self.json,
                    "text_error": self.text_error,
                    "page_count": self.page_count,
                },
                indent=2,
            ),
            encoding="utf-8",
        )


@dataclass
class ExtractionSchemaSuggestions:
    """Result from schema generation (/marker/extraction/gen_schemas).

    `suggestions` has 'simple_schema', 'moderate_schema' and
    'complex_schema' keys. Each value is a JSON schema string.
    """

    status: str
    success: Optional[bool] = None
    error: Optional[str] = None
    suggestions: Optional[Dict[str, Optional[str]]] = None
    page_count: Optional[int] = None
    request_id: Optional[str] = None


@dataclass
class FileResult(_ResultDict):
    """Lightweight result returned when stream_response_to is used.
    The full JSON response is written directly to disk at output_path, and
    the parsed result is never built in memory. While a poll response
    streams, the SDK decodes each JSON string value whole, so peak memory is
    at least the size of the largest text field, such as markdown. A result
    from a signed result_url is copied to disk without parsing.

    The page_count, parse_quality_score, versions, runtime and
    cost_breakdown fields come from the poll response, and are None when it
    does not send them. request_id comes from the poll response, or else
    from the submit response. For a result from a signed result_url, the
    poll response has no versions, and cost or runtime can be unset on an
    early poll. The saved file can contain versions and runtime, but not
    cost."""

    success: bool
    status: str
    output_path: Path
    error: Optional[str] = None
    progress_percent: Optional[int] = None
    request_id: Optional[str] = None
    page_count: Optional[int] = None
    parse_quality_score: Optional[float] = None
    versions: Optional[Union[Dict[str, Any], str]] = None
    runtime: Optional[float] = None
    cost_breakdown: Optional[Dict[str, Any]] = None


@dataclass
class SubmittedRequest:
    """A document request the API accepted, returned by the submit_* methods.

    The request runs on the server and is charged. Pass check_url to
    check_status() to see whether it has finished, then to get_result() to
    download the result. All fields are plain values, so the object can be
    stored or sent to another process with dataclasses.asdict().

    Attributes:
        request_id: The request's ID.
        check_url: The URL that returns the request's status and result.
        checkpoint_reused: True when the API reused a checkpoint from an
            earlier run of the same file. Only the submission response says
            this, so get_result() results do not.
    """

    request_id: str
    check_url: str
    checkpoint_reused: Optional[bool] = None


@dataclass
class RequestStatus:
    """The state of a document request at one check, from check_status().

    It never holds the result: call get_result() once done is True.

    Attributes:
        request_id: The request's ID.
        check_url: The URL that was checked.
        status: The status the API reported, for example "processing" or
            "complete".
        success: Once done, whether the request succeeded. The API reports
            most processing failures as a finished request with
            success=False. None while the request runs, and None when an
            API version without status-only responses sent a large result
            first; then check result.success after get_result().
        error: Once done, the error message of a request that failed.
        progress_percent: The estimated progress (0-100), when the API sends it.
    """

    request_id: str
    check_url: str
    status: str
    success: Optional[bool] = None
    error: Optional[str] = None
    progress_percent: Optional[int] = None

    @property
    def done(self) -> bool:
        """True once the request has finished, whether or not it succeeded."""
        return self.status == "complete"


# --- Extraction Schema models ---


@dataclass
class ExtractionSchema:
    """Represents a saved extraction schema for structured extraction"""

    schema_id: str
    name: str
    schema_json: Dict[str, Any]
    id: Optional[int] = None
    description: Optional[str] = None
    version: int = 1
    version_history: Optional[List[Dict[str, Any]]] = None
    archived: bool = False
    created: Optional[str] = None
    updated: Optional[str] = None


# --- Pipeline models ---


@dataclass
class PipelineProcessor:
    """Configuration for a single processor (Step) within a pipeline.

    A branching pipeline gives a Step an ``id`` and says what another Step reads with
    ``input``: ``{"step": "<id>"}`` (or ``"file"``) and optionally ``"segment": "<name>"``,
    to run the Step on the pages of every Segment of that name a segment Step found.
    Without ``input`` a Step reads the Step before it (the first Step, the File).
    """

    type: str  # convert, extract, segment, fill, redact, check, custom
    settings: Dict[str, Any] = field(default_factory=dict)
    custom_processor_id: Optional[str] = None  # For custom steps (cp_XXXXX)
    # Stable Step id: lowercase letters, digits and underscores, starting with a letter.
    id: Optional[str] = None
    # What the Step reads: {"step": "<id>" or "file", "segment": "<name>" (optional)}.
    input: Optional[Dict[str, str]] = None

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for API requests"""
        data: Dict[str, Any] = {
            "type": self.type,
            "settings": self.settings,
        }
        if self.custom_processor_id is not None:
            data["custom_processor_id"] = self.custom_processor_id
        if self.id is not None:
            data["id"] = self.id
        if self.input is not None:
            data["input"] = dict(self.input)
        return data


@dataclass
class PipelineConfig:
    """Represents a pipeline definition"""

    pipeline_id: str  # pl_XXXXX
    steps: List[Dict[str, Any]]
    name: Optional[str] = None
    is_saved: bool = False
    archived: bool = False
    active_version: int = 0
    id: Optional[int] = None
    created: Optional[str] = None
    updated: Optional[str] = None
    # True when create_pipeline(reuse_draft=True) reused an existing draft.
    reused: bool = False
    # True when the draft steps differ from the active published version.
    draft_differs: bool = False
    # A branching pipeline: one entry per end Step (a Step no Step reads), with its
    # step_id, kind, Segment route and JSON schema. None for a chain of Steps.
    outputs: Optional[List[Dict[str, Any]]] = None


@dataclass
class PipelineVersion:
    """Immutable version snapshot of a pipeline"""

    version: int
    steps: List[Dict[str, Any]]
    description: Optional[str] = None
    id: Optional[int] = None
    created: Optional[str] = None
    # As PipelineConfig.outputs, for this version's Steps.
    outputs: Optional[List[Dict[str, Any]]] = None


@dataclass
class PipelineExecutionStepResult(_ResultDict):
    """Status of a single step within a pipeline execution"""

    step_index: int
    step_type: str
    status: str  # pending, dispatched, running, completed, failed
    lookup_key: Optional[str] = None
    result_url: Optional[str] = None
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    error_message: Optional[str] = None
    checkpoint_id: Optional[str] = None
    source_step_type: Optional[str] = None  # for eval steps: the step it scores
    checkpoint_reused: Optional[bool] = None
    progress_percent: Optional[int] = None
    # A branching pipeline: the Step's id. None for a chain of Steps.
    step_id: Optional[str] = None


@dataclass
class PipelineExecutionOutput(_ResultDict):
    """One output of a branching pipeline's execution: an end Step and how it did on
    this file. Read its data with get_step_result(execution_id, step_index)."""

    step_id: str
    step_index: int
    step_type: str
    status: str  # pending, running, completed, skipped, failed
    kind: Optional[str] = None  # document, extraction, segments, redacted_file, ...
    # The Segment names on the way from the file, root first.
    route: List[str] = field(default_factory=list)
    reason: Optional[str] = None  # why the Step was skipped or failed
    result_url: Optional[str] = None
    pages: Optional[int] = None  # the pages the Step worked on, once billed


@dataclass
class PipelineExecution(_ResultDict):
    """Result from pipeline execution"""

    execution_id: str  # pex_XXXXX
    pipeline_id: str  # pl_XXXXX
    pipeline_version: int
    status: (
        str  # pending, running, completed, completed_with_errors, needs_review, failed
    )
    steps: List[PipelineExecutionStepResult] = field(default_factory=list)
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    created: Optional[str] = None
    config_snapshot: Optional[Dict[str, Any]] = None
    input_config: Optional[Dict[str, Any]] = None
    rate_breakdown: Optional[Dict[str, Any]] = None
    progress_percent: Optional[int] = None
    # A branching pipeline: each end Step's output by Step id, in Step order. None for a
    # chain of Steps.
    outputs: Optional[Dict[str, PipelineExecutionOutput]] = None
    # A branching pipeline: Steps that failed, and Steps that did not run, by Step id,
    # with why. A completed execution can have failed Steps: another branch completed.
    failed_steps: Optional[Dict[str, str]] = None
    skipped_steps: Optional[Dict[str, str]] = None


# --- Custom Processor models ---


@dataclass
class CustomProcessor:
    """Represents a custom processor (formerly custom pipeline)"""

    processor_id: str  # cp_XXXXX
    status: str  # processing, completed, failed
    name: Optional[str] = None
    success: Optional[bool] = None
    active_version: int = 0
    max_version: int = 0
    iteration_in_progress: bool = False
    pipeline_id: Optional[str] = None  # auto-created workspace pipeline (pl_XXXXX)
    created_at: Optional[str] = None
    completed_at: Optional[str] = None
    error_message: Optional[str] = None
    request_description: Optional[str] = None
    is_template: bool = False


@dataclass
class CustomProcessorVersion:
    """Version information for a custom processor"""

    version: int
    request_description: str = ""
    created_at: Optional[str] = None
    runtime: Optional[float] = None
    is_active: bool = False


# --- Comparison models (open beta; the API may change) ---
# SDK 0.10.0 named them Eval*. The Eval* names at the end stay as aliases.


@dataclass
class ComparisonVariant:
    """One variant that a comparison runs and compares, with its own settings.

    `steps` maps a step type ("convert" or "extract") to the settings that
    this variant merges into that step's settings, for example
    {"convert": {"output_mode": "accurate"}}. Open beta: the API may change.
    """

    name: str
    steps: Dict[str, Dict[str, Any]] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Convert to a dict for the create_comparison request body"""
        return {"name": self.name, "steps": self.steps}


@dataclass
class ComparisonDocumentResult(_ResultDict):
    """One document's result for one variant of a comparison (open beta).

    `share` is this variant's share of the decided places (won / decided) on
    this document. None until the comparison ends, or when nothing was
    decided.
    """

    file_name: str
    status: str  # processing, completed, failed
    file_id: Optional[int] = None
    lookup_key: Optional[str] = None
    request_id: Optional[int] = None
    share: Optional[float] = None
    won: int = 0
    decided: int = 0
    undecided: Optional[int] = 0


@dataclass
class ComparisonFile(_ResultDict):
    """One file of a comparison, with its comparison status (open beta)."""

    file_id: int
    file_name: str
    comparison: str = (
        "pending"  # pending, starting, running, completed, failed, skipped
    )
    comparison_error: Optional[str] = None


@dataclass
class ComparisonVariantResult(_ResultDict):
    """One variant's settings and result in a comparison (open beta; the API may change).

    `share` is this variant's share of the decided places (won / decided)
    over the documents compared so far. It is relative to the other
    variants in the same comparison, not an absolute quality score.
    """

    name: str
    steps: Dict[str, Dict[str, Any]]
    status: str  # running, completed, failed
    share: Optional[float] = None
    won: int = 0
    decided: int = 0
    documents_compared: int = 0
    documents_total: int = 0
    # Tables that continue across a page break, kept as one table. Zero total
    # when the variants do not differ in merge_cross_page, or no table crosses a break.
    page_breaks_passed: int = 0
    page_breaks_total: int = 0
    # The scored Convert settings this variant ran with: output_mode and merge_cross_page.
    convert_settings: Dict[str, Any] = field(default_factory=dict)
    # The scored Extract settings of the variant (extraction_mode), for a comparison of Extract.
    extract_settings: Dict[str, Any] = field(default_factory=dict)
    # Places where the variants differ but no reading was decided. None when unknown.
    undecided: Optional[int] = 0
    # The list price per 1,000 pages quoted when the variant's requests started
    # (before any discount), in cents.
    rate_per_1000_pages_cents: Optional[float] = None
    seconds_per_page: Optional[float] = None
    # Per-document results. Only present on get_comparison(), not on create_comparison() or
    # list_comparisons().
    documents: Optional[List[ComparisonDocumentResult]] = None


@dataclass
class Comparison(_ResultDict):
    """Status and results of a comparison of pipeline variants (open beta; the API may change)."""

    comparison_id: int
    pipeline_id: str
    status: str  # running, completed, failed
    variants: List[ComparisonVariantResult] = field(default_factory=list)
    pipeline_name: Optional[str] = None
    pipeline_version: Optional[int] = None
    # "convert" (the pages) or "extract" (the fields of the pipeline's Extract step)
    compared_step: str = "convert"
    collection_id: Optional[int] = None
    file_ids: Optional[List[int]] = None
    # The files of the comparison, with names and comparison status. Only on get_comparison().
    files: Optional[List[ComparisonFile]] = None
    created: Optional[str] = None

    @property
    def eval_id(self) -> int:
        """Deprecated: the SDK 0.10.0 name of comparison_id."""
        return self.comparison_id


@dataclass
class ComparisonList(_ResultDict):
    """A page of the team's comparisons, newest first (open beta; the API may change)."""

    comparisons: List[Comparison] = field(default_factory=list)
    total: int = 0

    @property
    def evals(self) -> List[Comparison]:
        """Deprecated: the SDK 0.10.0 name of comparisons."""
        return self.comparisons


@dataclass
class ComparisonDifference(_ResultDict):
    """One place where a comparison's variants read a document differently (open beta).

    `verdict` is "decided", "none", "unclear" or "ignored". `decided_by` is
    "text_layer", "judge", or "" when not decided. For a table difference,
    `question` holds the question about the cell in place of before/after.
    For a comparison of Extract, `description` is the schema's description of the
    field that `question` names.
    """

    page: int
    before: str
    after: str
    readings: List[str] = field(default_factory=list)
    winners: List[int] = field(default_factory=list)
    verdict: str = "none"
    decided_by: str = ""
    weight: float = 0.0
    question: str = ""
    boxes: List[List[float]] = field(default_factory=list)
    description: str = ""


@dataclass
class ComparisonField(_ResultDict):
    """A comparison of Extract: one compared field and each variant's value, equal or not (open beta).

    `values` follows ComparisonDifferences.variant_names. An empty string means no value.
    """

    path: str
    description: str = ""
    values: List[str] = field(default_factory=list)


@dataclass
class ComparisonDifferences(_ResultDict):
    """Where a comparison's variants read one document differently (open beta; the API may change)."""

    file_id: int
    variant_names: List[str] = field(default_factory=list)
    differences: List[ComparisonDifference] = field(default_factory=list)
    # A comparison of Extract: every compared field with each variant's value. Empty for Convert.
    fields: List[ComparisonField] = field(default_factory=list)


# Deprecated aliases: the names of SDK 0.10.0. Use the Comparison* names.
Eval = Comparison
EvalVariant = ComparisonVariant
EvalVariantResult = ComparisonVariantResult
EvalDocumentResult = ComparisonDocumentResult
EvalFile = ComparisonFile
EvalList = ComparisonList
EvalDifference = ComparisonDifference
EvalDifferences = ComparisonDifferences
EvalField = ComparisonField
