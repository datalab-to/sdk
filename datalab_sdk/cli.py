#!/usr/bin/env python3
"""
Datalab SDK Command Line Interface
"""

import os
import sys
import asyncio
from pathlib import Path
from typing import Optional, List
import click
from tqdm import tqdm

from datalab_sdk.client import AsyncDatalabClient, DatalabClient
from datalab_sdk._output_names import output_file
from datalab_sdk.mimetypes import SUPPORTED_EXTENSIONS
from datalab_sdk.models import (
    OCROptions,
    ConvertOptions,
    ExtractOptions,
    SegmentOptions,
    CustomPipelineOptions,
    TrackChangesOptions,
    FormFillingOptions,
    FormFieldsOptions,
    AgentOptions,
    ProcessingOptions,
    Comparison,
    ComparisonVariant,
)
from datalab_sdk._output_layout import OUTPUT_MARKER, OutputLayout
from datalab_sdk.auth import resolve_api_key
from datalab_sdk.exceptions import DatalabError
from datalab_sdk.settings import settings
import json


OUTPUT_FORMATS = ("markdown", "html", "json", "chunks")


def _validate_output_formats(allowed):
    """Make a click callback that checks a comma-separated format list"""

    def callback(ctx, param, value):
        if value is None:
            return value
        formats = [f.strip() for f in value.split(",") if f.strip()]
        invalid = [f for f in formats if f not in allowed]
        if invalid or not formats:
            raise click.BadParameter(
                f"Each format must be one of: {', '.join(allowed)}. "
                "Separate formats with commas."
            )
        return ",".join(formats)

    return callback


def _load_json_option(value: Optional[str], name: str):
    """Load a JSON option from a file path or from an inline JSON string"""
    if value is None:
        return None
    path = Path(value)
    try:
        if path.exists() and path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))
        return json.loads(value)
    except json.JSONDecodeError as e:
        raise click.BadParameter(f"{name} is not valid JSON: {e}")


def _schema_option_text(value: Optional[str]) -> Optional[str]:
    """Return a schema as a JSON string. The value is a path or inline JSON."""
    if value is None:
        return None
    path = Path(value)
    if path.exists() and path.is_file():
        return path.read_text(encoding="utf-8")
    return value


# Common CLI options
def common_options(func):
    """Common options for all commands"""
    func = click.option("--api_key", required=False, help="Datalab API key")(func)
    func = click.option(
        "--output_dir",
        "-o",
        required=False,
        type=click.Path(),
        help="Output directory (default: ./output). Each input saves to its "
        "own folder, such as a/report/ for a/report.pdf.",
    )(func)
    func = click.option(
        "--max_pages", type=int, help="Maximum number of pages to process"
    )(func)
    func = click.option(
        "--extensions", help="Comma-separated list of file extensions (for directories)"
    )(func)
    func = click.option(
        "--max_concurrent", default=5, type=int, help="Maximum concurrent requests"
    )(func)
    func = click.option(
        "--base_url", default=settings.DATALAB_HOST, help="API base URL"
    )(func)
    func = click.option(
        "--page_range", help='Page range to process (e.g., "0-2" or "0,1,2")'
    )(func)
    func = click.option(
        "--skip_cache", is_flag=True, help="Skip the cache when running inference"
    )(func)
    func = click.option(
        "--max_polls", default=300, type=int, help="Maximum number of polling attempts"
    )(func)
    func = click.option(
        "--poll_interval", default=1, type=int, help="Polling interval in seconds"
    )(func)
    return func


def webhook_option(func):
    return click.option(
        "--webhook_url", help="Webhook URL that the API calls when a request is done"
    )(func)


def marker_options(func):
    """Options specific to convert command"""
    func = click.option(
        "--format",
        "output_format",
        default="markdown",
        callback=_validate_output_formats(OUTPUT_FORMATS),
        help="Output format: markdown, html, json or chunks. Separate several with commas.",
    )(func)
    func = click.option(
        "--paginate", is_flag=True, help="Add page delimiters to output"
    )(func)
    func = click.option(
        "--disable_image_extraction", is_flag=True, help="Disable extraction of images"
    )(func)
    func = click.option(
        "--disable_image_captions",
        is_flag=True,
        help="Disable synthetic image captions/descriptions in output",
    )(func)
    func = click.option(
        "--add_block_ids", is_flag=True, help="Add block IDs to HTML output"
    )(func)
    func = click.option(
        "--mode",
        type=click.Choice(["lite", "fast", "balanced", "accurate"]),
        default="fast",
        help="Processing mode (the SDK default is fast)",
    )(func)
    return func


def convert_extra_options(func):
    """Convert options that the API added after the first CLI release"""
    flags = [
        (
            "--merge_cross_page",
            "Merge tables, paragraphs and lists split across pages (billed as a surcharge)",
        ),
        ("--word_bboxes", "Predict per-word bounding boxes (HTML output)"),
        ("--disable_html_prettify", "Return compact HTML"),
        ("--exact_transcription", "Transcribe text exactly as printed"),
        (
            "--fence_synthetic_captions",
            "Wrap synthetic image captions in comment markers",
        ),
        ("--token_efficient_markdown", "Use compact markdown for LLMs"),
        ("--include_markdown_in_chunks", "Add markdown to each chunk or JSON block"),
        ("--keep_spreadsheet_formatting", "Keep spreadsheet formatting"),
        ("--keep_pageheader_in_output", "Keep page headers in markdown and HTML"),
        ("--keep_pagefooter_in_output", "Keep page footers in markdown and HTML"),
        ("--save_checkpoint", "Save a checkpoint for later extract or segment calls"),
    ]
    for name, help_text in flags:
        func = click.option(name, is_flag=True, help=help_text)(func)
    func = click.option(
        "--extras",
        help="Comma-separated extras, e.g. track_changes,chart_understanding,"
        "table_cell_bboxes,list_item_bboxes,extract_links,extract_bookmarks,"
        "infographic,new_block_types",
    )(func)
    func = click.option(
        "--additional_config", help="Additional config as JSON or a path to a JSON file"
    )(func)
    func = webhook_option(func)
    return func


# The output root when --output_dir is not given, under the working directory.
DEFAULT_OUTPUT_DIR = "output"


def find_files_in_directory(
    directory: Path, extensions: Optional[List[str]] = None
) -> List[Path]:
    """Find all supported files in a directory.

    The scan skips folders that the CLI saved output to (they hold
    OUTPUT_MARKER), so a later run doesn't process an earlier run's output.
    """
    if extensions is None:
        extensions = SUPPORTED_EXTENSIONS

    files = []
    for dirpath, dirnames, filenames in os.walk(directory):
        current = Path(dirpath)
        if OUTPUT_MARKER in filenames:
            dirnames[:] = []
            continue
        dirnames.sort()
        for name in sorted(filenames):
            file_path = current / name
            if file_path.suffix.lower() in extensions and file_path.is_file():
                files.append(file_path)

    return files


async def process_files_async(
    files: List[Path],
    layout: OutputLayout,
    method: str,
    options: Optional[ProcessingOptions] = None,
    max_concurrent: int = 5,
    api_key: str | None = None,
    base_url: str | None = None,
    max_polls: int = 300,
    poll_interval: int = 1,
) -> List[dict]:
    """Process files asynchronously. Each file saves to its folder in `layout`,
    which the caller has entered."""
    semaphore = asyncio.Semaphore(max_concurrent)

    async def call_api(client, file_path, output_path):
        """Make API call - client handles retries for rate limits"""
        api_method = getattr(client, method)
        # For extract/segment with checkpoint_id, don't pass file_path
        has_checkpoint = (
            options is not None
            and hasattr(options, "checkpoint_id")
            and options.checkpoint_id is not None
        )
        if has_checkpoint:
            return await api_method(
                options=options,
                save_output=output_path,
                max_polls=max_polls,
                poll_interval=poll_interval,
            )
        return await api_method(
            file_path,
            options=options,
            save_output=output_path,
            max_polls=max_polls,
            poll_interval=poll_interval,
        )

    async def process_single_file(file_path: Path) -> dict:
        async with semaphore:
            output_path = layout.output_path(file_path)
            # The folder can hold an earlier run's results: only new writes count.
            before = layout.snapshot(file_path)
            try:
                async with AsyncDatalabClient(
                    api_key=api_key, base_url=base_url
                ) as client:
                    result = await call_api(client, file_path, output_path)

                return {
                    "file_path": str(file_path),
                    "output_path": str(output_path),
                    "success": result.success,
                    "error": result.error,
                    "page_count": result.page_count,
                    "saved": layout.wrote_output(file_path, before),
                }
            except Exception as e:
                return {
                    "file_path": str(file_path),
                    "output_path": None,
                    "success": False,
                    "error": str(e),
                    "page_count": None,
                    # A save can fail after writing some of the results.
                    "saved": layout.wrote_output(file_path, before),
                }

    # Process all files concurrently with progress bar
    tasks = [asyncio.create_task(process_single_file(file_path)) for file_path in files]
    results = []

    with tqdm(total=len(tasks), desc="Processing", unit="file") as pbar:
        for coro in asyncio.as_completed(tasks):
            result = await coro
            results.append(result)
            # Update progress bar description with current file
            filename = Path(result["file_path"]).name
            status = "✓" if result["success"] else "✗"
            pbar.set_postfix_str(f"{status} {filename[:30]}")
            pbar.update(1)

    return results


def setup_output_directory(output_dir: Optional[str]) -> Path:
    """Return the output directory. Each input's folder is created under it
    before its request is submitted, so a run that saves nothing makes nothing."""
    if output_dir is None:
        output_dir = DEFAULT_OUTPUT_DIR
    return Path(output_dir)


def parse_extensions(extensions: Optional[str]) -> Optional[List[str]]:
    """Parse file extensions from comma-separated string"""
    if not extensions:
        return None

    file_extensions = [ext.strip() for ext in extensions.split(",")]
    return [ext if ext.startswith(".") else f".{ext}" for ext in file_extensions]


def get_files_to_process(
    path: Path, file_extensions: Optional[List[str]]
) -> List[Path]:
    """Get list of files to process"""
    if path.is_file():
        # Single file processing
        if file_extensions and path.suffix.lower() not in file_extensions:
            click.echo(f"Skipping {path}: unsupported file type", err=True)
            sys.exit(1)
        return [path]
    else:
        # Directory processing
        return find_files_in_directory(path, file_extensions)


def show_results(results: List[dict], operation: str, output_dir: Path) -> int:
    """Print a summary of the results, and return the number of failed files.

    The summary names the output folder only when this run wrote a result to
    it, which a failed file can do when its save fails partway.
    """
    successful = sum(1 for r in results if r["success"])
    saved = any(r["saved"] for r in results)
    failed = len(results) - successful

    click.echo(f"\n{operation} Summary:")
    click.echo(f"   Successfully processed: {successful} files")
    if failed > 0:
        click.echo(f"   Failed: {failed} files")

        # Show failed files
        click.echo("\n   Failed files:")
        for result in results:
            if not result["success"]:
                click.echo(f"      - {result['file_path']}: {result['error']}")

    if saved:
        click.echo(f"\nOutput saved to: {output_dir.absolute()}")
    else:
        click.echo("\nNo output was saved.")
    return failed


def process_documents(
    path: str,
    method: str,
    api_key: Optional[str],
    output_dir: Optional[str],
    max_pages: Optional[int],
    extensions: Optional[str],
    max_concurrent: int,
    base_url: str,
    page_range: Optional[str],
    skip_cache: bool,
    max_polls: int,
    poll_interval: int,
    # Convert-specific options
    output_format: Optional[str] = None,
    paginate: bool = False,
    disable_image_extraction: bool = False,
    disable_image_captions: bool = False,
    add_block_ids: bool = False,
    mode: Optional[str] = "fast",
    # Extract-specific
    page_schema: Optional[str] = None,
    checkpoint_id: Optional[str] = None,
    # Segment-specific
    segmentation_schema: Optional[str] = None,
    # Custom pipeline-specific
    pipeline_id: Optional[str] = None,
    # Options object override
    options_override: Optional[ProcessingOptions] = None,
):
    """Unified document processing function"""
    try:
        # Validate inputs
        if base_url is None:
            base_url = settings.DATALAB_HOST
        api_key = resolve_api_key(api_key, base_url)

        file_extensions = parse_extensions(extensions)

        # Get files to process
        path = Path(path)
        to_process = get_files_to_process(path, file_extensions)

        if not to_process:
            click.echo(f"No supported files found in {path}", err=True)
            sys.exit(1)
        output_dir_path = setup_output_directory(output_dir)
        input_root = path if path.is_dir() else path.parent
        layout = OutputLayout.plan(to_process, input_root, output_dir_path)

        click.echo(f"Found {len(to_process)} files to process")
        click.echo(f"Saving results to: {output_dir_path.absolute()}")

        # Create processing options based on method
        if options_override:
            options = options_override
        elif method == "convert":
            options = ConvertOptions(
                output_format=output_format or "markdown",
                max_pages=max_pages,
                paginate=paginate,
                disable_image_extraction=disable_image_extraction,
                disable_image_captions=disable_image_captions,
                page_range=page_range,
                skip_cache=skip_cache,
                add_block_ids=add_block_ids,
                mode=mode or "fast",
            )
        elif method == "extract":
            options = ExtractOptions(
                page_schema=page_schema or "",
                checkpoint_id=checkpoint_id,
                output_format=output_format or "markdown",
                max_pages=max_pages,
                page_range=page_range,
                skip_cache=skip_cache,
            )
        elif method == "segment":
            options = SegmentOptions(
                segmentation_schema=segmentation_schema or "",
                checkpoint_id=checkpoint_id,
                mode=mode or "fast",
                max_pages=max_pages,
                page_range=page_range,
                skip_cache=skip_cache,
            )
        elif method in ("run_custom_pipeline", "_run_custom_processor"):
            method = "_run_custom_processor"
            options = CustomPipelineOptions(
                pipeline_id=pipeline_id or "",
                mode=mode or "fast",
                output_format=output_format or "markdown",
                max_pages=max_pages,
                page_range=page_range,
                skip_cache=skip_cache,
            )
        elif method == "track_changes":
            options = TrackChangesOptions(
                output_format=output_format or "markdown,html,chunks",
                paginate=paginate,
                max_pages=max_pages,
                page_range=page_range,
                skip_cache=skip_cache,
            )
        else:  # method == "ocr"
            options = OCROptions(
                max_pages=max_pages,
                page_range=page_range,
                skip_cache=skip_cache,
            )

        with layout:
            results = asyncio.run(
                process_files_async(
                    to_process,
                    layout,
                    method,
                    options=options,
                    max_concurrent=max_concurrent,
                    api_key=api_key,
                    base_url=base_url,
                    max_polls=max_polls,
                    poll_interval=poll_interval,
                )
            )

        # Show results
        operation_names = {
            "convert": "Conversion",
            "extract": "Extraction",
            "segment": "Segmentation",
            "_run_custom_processor": "Custom Pipeline",
            "track_changes": "Track Changes",
            "fill": "Form Filling",
            "form_fields": "Form Fields",
            "run_agent": "Agent (Beta)",
            "ocr": "OCR",
        }
        operation = operation_names.get(method, method.title())
        failed = show_results(results, operation, output_dir_path)
        if failed:
            sys.exit(1)

    except DatalabError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@click.group()
@click.version_option(version=settings.VERSION)
def cli():
    pass


@click.command()
@click.option(
    "--host",
    default=None,
    help="API host (default: DATALAB_HOST or https://www.datalab.to)",
)
@click.option(
    "--no-browser",
    is_flag=True,
    help="Print the sign-in URL instead of opening a browser",
)
def login(host: Optional[str], no_browser: bool):
    """Sign in from this terminal and save an API key (device code)."""
    from datalab_sdk.auth import device_login, save_api_key

    host = (host or settings.DATALAB_HOST).rstrip("/")

    def show(code: dict):
        click.echo("To sign in, open this page and approve the code:")
        click.echo(f"  {code['verification_uri_complete']}")
        click.echo(f"  Code: {code['user_code']}")
        click.echo("Then type the 6-digit code that we email you.")
        click.echo("Waiting for approval...")

    try:
        result = device_login(host=host, open_browser=not no_browser, on_code=show)
    except DatalabError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)
    path = save_api_key(result["api_key"], host, result.get("team_name"))
    click.echo(f"Signed in to team {result.get('team_name')}. API key saved to {path}.")
    click.echo(
        "DATALAB_API_KEY in your environment still takes priority over the saved key."
    )


@click.command()
def logout():
    """Delete the API key that `datalab login` saved. The key itself stays valid until you revoke it."""
    from datalab_sdk.auth import config_path, delete_saved_api_key

    if delete_saved_api_key():
        click.echo(
            f"Removed {config_path()}. Revoke the key at https://www.datalab.to/app/keys if you no longer need it."
        )
    else:
        click.echo("No saved API key.")


@click.command()
@click.argument("path", type=click.Path(exists=True))
@common_options
@marker_options
@convert_extra_options
def convert(
    path: str,
    api_key: str,
    output_dir: str,
    max_pages: Optional[int],
    extensions: Optional[str],
    max_concurrent: int,
    base_url: str,
    page_range: Optional[str],
    skip_cache: bool,
    max_polls: int,
    poll_interval: int,
    output_format: str,
    paginate: bool,
    disable_image_extraction: bool,
    disable_image_captions: bool,
    add_block_ids: bool,
    mode: str,
    merge_cross_page: bool,
    word_bboxes: bool,
    disable_html_prettify: bool,
    exact_transcription: bool,
    fence_synthetic_captions: bool,
    token_efficient_markdown: bool,
    include_markdown_in_chunks: bool,
    keep_spreadsheet_formatting: bool,
    keep_pageheader_in_output: bool,
    keep_pagefooter_in_output: bool,
    save_checkpoint: bool,
    extras: Optional[str],
    additional_config: Optional[str],
    webhook_url: Optional[str],
):
    """Convert documents to markdown, HTML, JSON, or chunks"""
    options = ConvertOptions(
        output_format=output_format or "markdown",
        max_pages=max_pages,
        page_range=page_range,
        skip_cache=skip_cache,
        paginate=paginate,
        disable_image_extraction=disable_image_extraction,
        disable_image_captions=disable_image_captions,
        add_block_ids=add_block_ids,
        mode=mode,
        merge_cross_page=merge_cross_page,
        word_bboxes=word_bboxes,
        disable_html_prettify=disable_html_prettify,
        exact_transcription=exact_transcription,
        fence_synthetic_captions=fence_synthetic_captions,
        token_efficient_markdown=token_efficient_markdown,
        include_markdown_in_chunks=include_markdown_in_chunks,
        keep_spreadsheet_formatting=keep_spreadsheet_formatting,
        keep_pageheader_in_output=keep_pageheader_in_output,
        keep_pagefooter_in_output=keep_pagefooter_in_output,
        save_checkpoint=save_checkpoint,
        extras=extras,
        additional_config=_load_json_option(additional_config, "--additional_config"),
        webhook_url=webhook_url,
    )
    process_documents(
        path=path,
        method="convert",
        api_key=api_key,
        output_dir=output_dir,
        max_pages=max_pages,
        extensions=extensions,
        max_concurrent=max_concurrent,
        base_url=base_url,
        page_range=page_range,
        skip_cache=skip_cache,
        max_polls=max_polls,
        poll_interval=poll_interval,
        options_override=options,
    )


@click.command()
@click.argument("path", type=click.Path(exists=True))
@click.option(
    "--page_schema",
    help="JSON schema for extraction (must contain 'properties'), inline or a path to a JSON file. "
    "Give --page_schema or --schema_id.",
)
@click.option("--schema_id", help="ID of a saved extraction schema (sch_XXXXX)")
@click.option(
    "--schema_version", type=int, help="Version of the saved schema (with --schema_id)"
)
@click.option(
    "--checkpoint_id", help="Checkpoint ID from a previous convert (skips re-parsing)"
)
@click.option(
    "--format",
    "output_format",
    default="markdown",
    callback=_validate_output_formats(OUTPUT_FORMATS),
    help="Output format of the parsed text: markdown, html, json or chunks",
)
@click.option(
    "--mode",
    type=click.Choice(["fast", "balanced", "accurate"]),
    default=None,
    hidden=True,
    help="[Deprecated] Ignored: parsing on /extract is managed automatically.",
)
@click.option(
    "--extraction_mode",
    type=click.Choice(["turbo", "fast", "balanced", "accurate"]),
    default=None,
    help="Extraction mode (the API default is balanced)",
)
@click.option(
    "--citation_granularity",
    type=click.Choice(["block", "phrase"]),
    default=None,
    help="Citation detail: block ids (the API default) or the exact phrase of each value (open beta)",
)
@click.option(
    "--save_checkpoint", is_flag=True, help="Save a checkpoint for later calls"
)
@webhook_option
@common_options
def extract(
    path: str,
    page_schema: Optional[str],
    schema_id: Optional[str],
    schema_version: Optional[int],
    checkpoint_id: Optional[str],
    output_format: str,
    mode: Optional[str],
    extraction_mode: Optional[str],
    citation_granularity: Optional[str],
    save_checkpoint: bool,
    webhook_url: Optional[str],
    api_key: str,
    output_dir: str,
    max_pages: Optional[int],
    extensions: Optional[str],
    max_concurrent: int,
    base_url: str,
    page_range: Optional[str],
    skip_cache: bool,
    max_polls: int,
    poll_interval: int,
):
    """Extract structured data from documents using a JSON schema"""
    if bool(page_schema) == bool(schema_id):
        raise click.UsageError("Give exactly one of --page_schema or --schema_id.")
    if mode is not None:
        click.echo(
            "Warning: --mode is deprecated and ignored on `datalab extract` "
            "(parsing on /extract is managed automatically).",
            err=True,
        )
    options = ExtractOptions(
        page_schema=_schema_option_text(page_schema) or "",
        schema_id=schema_id,
        schema_version=schema_version,
        checkpoint_id=checkpoint_id,
        output_format=output_format or "markdown",
        extraction_mode=extraction_mode,
        citation_granularity=citation_granularity,
        save_checkpoint=save_checkpoint,
        webhook_url=webhook_url,
        max_pages=max_pages,
        page_range=page_range,
        skip_cache=skip_cache,
    )
    process_documents(
        path=path,
        method="extract",
        api_key=api_key,
        output_dir=output_dir,
        max_pages=max_pages,
        extensions=extensions,
        max_concurrent=max_concurrent,
        base_url=base_url,
        page_range=page_range,
        skip_cache=skip_cache,
        max_polls=max_polls,
        poll_interval=poll_interval,
        options_override=options,
    )


@click.command()
@click.argument("path", type=click.Path(exists=True))
@click.option(
    "--segmentation_schema",
    required=True,
    help="Segmentation schema as JSON, inline or a path to a JSON file",
)
@click.option(
    "--checkpoint_id", help="Checkpoint ID from a previous convert (skips re-parsing)"
)
@click.option(
    "--mode",
    type=click.Choice(["fast", "balanced", "accurate"]),
    default="fast",
    help="Processing mode",
)
@click.option(
    "--save_checkpoint", is_flag=True, help="Save a checkpoint for later calls"
)
@webhook_option
@common_options
def segment(
    path: str,
    segmentation_schema: str,
    checkpoint_id: Optional[str],
    mode: str,
    save_checkpoint: bool,
    webhook_url: Optional[str],
    api_key: str,
    output_dir: str,
    max_pages: Optional[int],
    extensions: Optional[str],
    max_concurrent: int,
    base_url: str,
    page_range: Optional[str],
    skip_cache: bool,
    max_polls: int,
    poll_interval: int,
):
    """Segment documents into sections using a schema"""
    options = SegmentOptions(
        segmentation_schema=_schema_option_text(segmentation_schema) or "",
        checkpoint_id=checkpoint_id,
        mode=mode,
        save_checkpoint=save_checkpoint,
        webhook_url=webhook_url,
        max_pages=max_pages,
        page_range=page_range,
        skip_cache=skip_cache,
    )
    process_documents(
        path=path,
        method="segment",
        api_key=api_key,
        output_dir=output_dir,
        max_pages=max_pages,
        extensions=extensions,
        max_concurrent=max_concurrent,
        base_url=base_url,
        page_range=page_range,
        skip_cache=skip_cache,
        max_polls=max_polls,
        poll_interval=poll_interval,
        options_override=options,
    )


@click.command("custom-pipeline")
@click.argument("path", type=click.Path(exists=True))
@click.option(
    "--pipeline_id",
    required=True,
    help="Custom pipeline ID to execute (cp_XXXXX format)",
)
@click.option(
    "--format",
    "output_format",
    default="markdown",
    callback=_validate_output_formats(OUTPUT_FORMATS),
    help="Output format",
)
@click.option(
    "--mode",
    type=click.Choice(["fast", "balanced", "accurate"]),
    default="fast",
    help="Processing mode",
)
@common_options
def custom_pipeline(
    path: str,
    pipeline_id: str,
    output_format: str,
    mode: str,
    api_key: str,
    output_dir: str,
    max_pages: Optional[int],
    extensions: Optional[str],
    max_concurrent: int,
    base_url: str,
    page_range: Optional[str],
    skip_cache: bool,
    max_polls: int,
    poll_interval: int,
):
    """[Deprecated; sunset 2026-10-31 passed] Run a custom pipeline. Use datalab agent --processor cp_XXXXX instead."""
    click.echo(
        "Warning: custom-pipeline is deprecated, and its sunset date (2026-10-31) "
        "has passed, so it can stop working without further notice. "
        "Use datalab agent --processor cp_XXXXX instead.",
        err=True,
    )
    process_documents(
        path=path,
        method="_run_custom_processor",
        api_key=api_key,
        output_dir=output_dir,
        max_pages=max_pages,
        extensions=extensions,
        max_concurrent=max_concurrent,
        base_url=base_url,
        page_range=page_range,
        skip_cache=skip_cache,
        max_polls=max_polls,
        poll_interval=poll_interval,
        output_format=output_format,
        mode=mode,
        pipeline_id=pipeline_id,
    )


@click.command("track-changes")
@click.argument("path", type=click.Path(exists=True))
@click.option(
    "--format",
    "output_format",
    default="markdown,html,chunks",
    callback=_validate_output_formats(("markdown", "html", "chunks")),
    help="Comma-separated output formats (markdown, html, chunks)",
)
@click.option("--paginate", is_flag=True, help="Separate output by page")
@webhook_option
@common_options
def track_changes(
    path: str,
    output_format: str,
    paginate: bool,
    webhook_url: Optional[str],
    api_key: str,
    output_dir: str,
    max_pages: Optional[int],
    extensions: Optional[str],
    max_concurrent: int,
    base_url: str,
    page_range: Optional[str],
    skip_cache: bool,
    max_polls: int,
    poll_interval: int,
):
    """Extract tracked changes and comments from DOCX or PDF documents"""
    options = TrackChangesOptions(
        output_format=output_format,
        paginate=paginate,
        webhook_url=webhook_url,
        max_pages=max_pages,
        page_range=page_range,
        skip_cache=skip_cache,
    )
    process_documents(
        path=path,
        method="track_changes",
        api_key=api_key,
        output_dir=output_dir,
        max_pages=max_pages,
        extensions=extensions,
        max_concurrent=max_concurrent,
        base_url=base_url,
        page_range=page_range,
        skip_cache=skip_cache,
        max_polls=max_polls,
        poll_interval=poll_interval,
        options_override=options,
    )


@click.command()
@click.argument("path", type=click.Path(exists=True))
@click.option(
    "--field_data",
    required=True,
    help='Field data as JSON or a path to a JSON file: {"key": {"value": "...", "description": "..."}}',
)
@click.option("--context", help="Optional context to guide form filling")
@common_options
def fill(
    path: str,
    field_data: str,
    context: Optional[str],
    api_key: str,
    output_dir: str,
    max_pages: Optional[int],
    extensions: Optional[str],
    max_concurrent: int,
    base_url: str,
    page_range: Optional[str],
    skip_cache: bool,
    max_polls: int,
    poll_interval: int,
):
    """Fill PDF or image forms with field data"""
    if max_pages is not None:
        raise click.UsageError("fill does not accept --max_pages. Use --page_range.")
    options = FormFillingOptions(
        field_data=_load_json_option(field_data, "--field_data"),
        context=context,
        page_range=page_range,
        skip_cache=skip_cache,
    )
    process_documents(
        path=path,
        method="fill",
        api_key=api_key,
        output_dir=output_dir,
        max_pages=None,
        extensions=extensions,
        max_concurrent=max_concurrent,
        base_url=base_url,
        page_range=page_range,
        skip_cache=skip_cache,
        max_polls=max_polls,
        poll_interval=poll_interval,
        options_override=options,
    )


@click.command("form-fields")
@click.argument("path", type=click.Path(exists=True))
@click.option(
    "--include_text",
    is_flag=True,
    help="Also read the page text and mark each field in it (slower)",
)
@webhook_option
@common_options
def form_fields(
    path: str,
    include_text: bool,
    webhook_url: Optional[str],
    api_key: str,
    output_dir: str,
    max_pages: Optional[int],
    extensions: Optional[str],
    max_concurrent: int,
    base_url: str,
    page_range: Optional[str],
    skip_cache: bool,
    max_polls: int,
    poll_interval: int,
):
    """Find the fillable fields in PDFs or images"""
    options = FormFieldsOptions(
        webhook_url=webhook_url,
        max_pages=max_pages,
        page_range=page_range,
        skip_cache=skip_cache,
        include_text=include_text,
    )
    process_documents(
        path=path,
        method="form_fields",
        api_key=api_key,
        output_dir=output_dir,
        max_pages=max_pages,
        extensions=extensions,
        max_concurrent=max_concurrent,
        base_url=base_url,
        page_range=page_range,
        skip_cache=skip_cache,
        max_polls=max_polls,
        poll_interval=poll_interval,
        options_override=options,
    )


@click.command()
@click.argument("path", type=click.Path(exists=True))
@click.option(
    "--processor",
    required=True,
    help="Published agent processor, e.g. cp_abc123 or cp_abc123@2.0",
)
@click.option(
    "--verification_effort",
    type=click.Choice(["fast", "balanced", "accurate"]),
    default=None,
    help="Verification effort (the API default is fast)",
)
@click.option(
    "--mode",
    type=click.Choice(["fast", "balanced"]),
    default=None,
    help="Run mode (the API default is balanced)",
)
@click.option("--return_images", is_flag=True, help="Return images inline")
@click.option("--skip_cache", is_flag=True, help="Skip the cache")
@webhook_option
@click.option("--api_key", required=False, help="Datalab API key")
@click.option(
    "--output_dir",
    "-o",
    required=False,
    type=click.Path(),
    help="Output directory (default: ./output). Each input saves to its "
    "own folder, such as a/report/ for a/report.pdf.",
)
@click.option(
    "--extensions", help="Comma-separated list of file extensions (for directories)"
)
@click.option(
    "--max_concurrent", default=5, type=int, help="Maximum concurrent requests"
)
@click.option("--base_url", default=settings.DATALAB_HOST, help="API base URL")
@click.option(
    "--max_polls", default=300, type=int, help="Maximum number of polling attempts"
)
@click.option(
    "--poll_interval", default=1, type=int, help="Polling interval in seconds"
)
def agent(
    path: str,
    processor: str,
    verification_effort: Optional[str],
    mode: Optional[str],
    return_images: bool,
    skip_cache: bool,
    webhook_url: Optional[str],
    api_key: Optional[str],
    output_dir: Optional[str],
    extensions: Optional[str],
    max_concurrent: int,
    base_url: str,
    max_polls: int,
    poll_interval: int,
):
    """[Beta] Run a published agent processor on documents"""
    options = AgentOptions(
        processor=processor,
        verification_effort=verification_effort,
        mode=mode,
        return_images=return_images,
        skip_cache=skip_cache,
        webhook_url=webhook_url,
    )
    process_documents(
        path=path,
        method="run_agent",
        api_key=api_key,
        output_dir=output_dir,
        max_pages=None,
        extensions=extensions,
        max_concurrent=max_concurrent,
        base_url=base_url,
        page_range=None,
        skip_cache=skip_cache,
        max_polls=max_polls,
        poll_interval=poll_interval,
        options_override=options,
    )


@click.command("create-document")
@click.option(
    "--markdown",
    "markdown_input",
    required=True,
    help="Markdown content or path to markdown file",
)
@click.option(
    "--output",
    "-o",
    "output_path",
    required=True,
    type=click.Path(),
    help="Output file path for the DOCX",
)
@click.option("--api_key", required=False, help="Datalab API key")
@click.option("--base_url", default=settings.DATALAB_HOST, help="API base URL")
def create_document(
    markdown_input: str,
    output_path: str,
    api_key: Optional[str],
    base_url: str,
):
    """Create a DOCX document from markdown"""
    try:
        # Check if markdown_input is a file path
        md_path = Path(markdown_input)
        if md_path.exists() and md_path.is_file():
            markdown_content = md_path.read_text(encoding="utf-8")
        else:
            markdown_content = markdown_input

        client = DatalabClient(api_key=api_key, base_url=base_url)
        result = client.create_document(
            markdown=markdown_content,
            save_output=output_path,
        )

        if result.success:
            click.echo(
                f"Document created successfully: {output_file(Path(output_path), '.docx')}"
            )
        else:
            click.echo(f"Document creation failed: {result.error}", err=True)
            sys.exit(1)

    except DatalabError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


# Compare commands (open beta; the API may change). `datalab eval` is the
# deprecated 0.10.0 name of the same commands.

_LEGACY_EVAL_META = "datalab_legacy_eval"


def _legacy_eval() -> bool:
    """True when the command runs as the deprecated `datalab eval`."""
    return bool(click.get_current_context().meta.get(_LEGACY_EVAL_META))


def _echo_json(result) -> None:
    """Print a result as JSON. Under `datalab eval`, use the 0.10.0 keys."""
    data = result.to_dict()
    if _legacy_eval():
        if "comparison_id" in data:
            data = {"eval_id": data.pop("comparison_id"), **data}
        if "comparisons" in data:
            data["evals"] = [
                {"eval_id": c.pop("comparison_id"), **c}
                for c in data.pop("comparisons")
            ]
    click.echo(json.dumps(data, indent=2))


def _print_comparison_summary(comparison: Comparison) -> None:
    click.echo(
        f"Comparison {comparison.comparison_id}: {comparison.status} "
        f"(pipeline {comparison.pipeline_id}, compares {comparison.compared_step})"
    )
    for variant in comparison.variants:
        share = f"{variant.share * 100:.0f}%" if variant.share is not None else "n/a"
        rate = (
            f"${variant.rate_per_1000_pages_cents / 100:.2f}/1000 pages"
            if variant.rate_per_1000_pages_cents is not None
            else "n/a"
        )
        speed = (
            f"{variant.seconds_per_page:.2f}s/page"
            if variant.seconds_per_page is not None
            else "n/a"
        )
        click.echo(
            f"  {variant.name}: share={share} decided={variant.decided} won={variant.won} "
            f"rate={rate} speed={speed}"
        )
    files = comparison.files or []
    for file in files:
        detail = f": {file.comparison_error}" if file.comparison_error else ""
        click.echo(
            f"  File {file.file_id}: {file.file_name} ({file.comparison}){detail}"
        )
    if any(file.comparison == "completed" for file in files):
        click.echo(
            "See where the variants differ on a completed file: "
            f"datalab compare differences {comparison.comparison_id} FILE_ID"
        )


compare_option_api_key = click.option(
    "--api_key", required=False, help="Datalab API key"
)
compare_option_base_url = click.option(
    "--base_url", default=settings.DATALAB_HOST, help="API base URL"
)
compare_option_json = click.option(
    "--json", "json_output", is_flag=True, help="Print the raw result as JSON"
)


@click.group("compare")
def compare_group():
    """[Open beta] Compare pipeline variants, head to head."""
    pass


@click.group("eval", hidden=True)
@click.pass_context
def eval_group(ctx):
    """Deprecated: use `datalab compare`."""
    ctx.meta[_LEGACY_EVAL_META] = True
    click.echo(
        "Note: `datalab eval` is deprecated. Use `datalab compare` instead.",
        err=True,
    )


@click.command("run")
@click.argument("paths", nargs=-1, type=click.Path(exists=True))
@click.option(
    "--pipeline",
    "pipeline_id",
    required=True,
    help="Pipeline ID to compare (pl_XXXXX)",
)
@click.option(
    "--collection_id",
    type=int,
    help="Collection ID to compare, instead of FILE paths",
)
@click.option(
    "--variant-json",
    "variants_json",
    help='Variants as JSON or a path to a JSON file: [{"name": "Accurate", '
    '"steps": {"convert": {"output_mode": "accurate"}}}, ...]. Omit to '
    "compare the default Fast/Balanced/Accurate modes.",
)
@click.option(
    "--version", type=int, help="Pipeline version to run (0=draft, omit=active)"
)
@click.option(
    "--wait",
    is_flag=True,
    help="Poll until the comparison finishes and print a summary",
)
@click.option(
    "--poll_interval", default=10, type=int, help="Seconds between polls with --wait"
)
@click.option(
    "--timeout", default=7200, type=int, help="Maximum seconds to wait with --wait"
)
@compare_option_json
@compare_option_api_key
@compare_option_base_url
def compare_run(
    paths,
    pipeline_id: str,
    collection_id: Optional[int],
    variants_json: Optional[str],
    version: Optional[int],
    wait: bool,
    poll_interval: int,
    timeout: int,
    json_output: bool,
    api_key: Optional[str],
    base_url: str,
):
    """[Open beta] Compare pipeline variants on FILE paths or a collection."""
    try:
        if bool(paths) == bool(collection_id):
            raise click.UsageError(
                "Give either FILE paths or --collection_id, not both."
            )
        variants = None
        if variants_json is not None:
            data = _load_json_option(variants_json, "--variant-json")
            variants = [
                ComparisonVariant(name=v["name"], steps=v.get("steps", {}))
                for v in data
            ]

        client = DatalabClient(api_key=api_key, base_url=base_url)
        file_ids = None
        if paths:
            uploaded = client.upload_files(list(paths))
            if not isinstance(uploaded, list):
                uploaded = [uploaded]
            file_ids = [u.file_id for u in uploaded]

        comparison = client.create_comparison(
            pipeline_id,
            file_ids=file_ids,
            collection_id=collection_id,
            variants=variants,
            version=version,
        )
        if wait:
            comparison = client.wait_for_comparison(
                comparison.comparison_id, poll_interval=poll_interval, timeout=timeout
            )
            if json_output:
                _echo_json(comparison)
            else:
                _print_comparison_summary(comparison)
            failed_files = [
                f for f in comparison.files or [] if f.comparison == "failed"
            ]
            if comparison.status == "failed":
                click.echo(f"Comparison {comparison.comparison_id} failed.", err=True)
                sys.exit(1)
            if failed_files:
                click.echo(
                    f"Comparison {comparison.comparison_id}: {len(failed_files)} of "
                    f"{len(comparison.files)} files failed.",
                    err=True,
                )
                sys.exit(1)
        elif json_output:
            _echo_json(comparison)
        else:
            click.echo(
                f"Comparison {comparison.comparison_id} started ({comparison.status})."
            )
            click.echo(f"Check it with: datalab compare get {comparison.comparison_id}")
    except DatalabError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@click.command("get")
@click.argument("comparison_id", type=int)
@compare_option_json
@compare_option_api_key
@compare_option_base_url
def compare_get(
    comparison_id: int, json_output: bool, api_key: Optional[str], base_url: str
):
    """[Open beta] Get a comparison's status and each variant's result."""
    try:
        client = DatalabClient(api_key=api_key, base_url=base_url)
        comparison = client.get_comparison(comparison_id)
        if json_output:
            _echo_json(comparison)
        else:
            _print_comparison_summary(comparison)
    except DatalabError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@click.command("list")
@click.option("--pipeline_id", help="Only comparisons of this pipeline")
@click.option("--collection_id", type=int, help="Only comparisons of this collection")
@click.option("--limit", default=20, type=int, help="Maximum number to return")
@click.option("--offset", default=0, type=int, help="Offset for pagination")
@compare_option_json
@compare_option_api_key
@compare_option_base_url
def compare_list(
    pipeline_id: Optional[str],
    collection_id: Optional[int],
    limit: int,
    offset: int,
    json_output: bool,
    api_key: Optional[str],
    base_url: str,
):
    """[Open beta] List the team's comparisons, newest first."""
    try:
        client = DatalabClient(api_key=api_key, base_url=base_url)
        result = client.list_comparisons(
            pipeline_id=pipeline_id,
            collection_id=collection_id,
            limit=limit,
            offset=offset,
        )
        if json_output:
            _echo_json(result)
        else:
            click.echo(f"{result.total} comparison(s):")
            for comparison in result.comparisons:
                click.echo(
                    f"  {comparison.comparison_id}: {comparison.status} (pipeline {comparison.pipeline_id})"
                )
    except DatalabError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@click.command("differences")
@click.argument("comparison_id", type=int)
@click.argument("file_id", type=int)
@compare_option_json
@compare_option_api_key
@compare_option_base_url
def compare_differences(
    comparison_id: int,
    file_id: int,
    json_output: bool,
    api_key: Optional[str],
    base_url: str,
):
    """[Open beta] Show where a comparison's variants read one document differently."""
    try:
        client = DatalabClient(api_key=api_key, base_url=base_url)
        result = client.get_comparison_differences(comparison_id, file_id)
        if json_output:
            _echo_json(result)
        else:
            click.echo(
                f"File {result.file_id}: variants {', '.join(result.variant_names)}"
            )
            for d in result.differences:
                label = d.question or d.before[:40]
                click.echo(
                    f"  page {d.page} [{d.verdict}] {label!r} -> winners {d.winners}"
                )
    except DatalabError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


for _command in (compare_run, compare_get, compare_list, compare_differences):
    compare_group.add_command(_command)
    eval_group.add_command(_command)


# Add commands to CLI group
cli.add_command(login)
cli.add_command(logout)
cli.add_command(convert)
cli.add_command(extract)
cli.add_command(segment)
cli.add_command(custom_pipeline)
cli.add_command(track_changes)
cli.add_command(fill)
cli.add_command(form_fields)
cli.add_command(agent)
cli.add_command(create_document)
cli.add_command(compare_group)
cli.add_command(eval_group)

if __name__ == "__main__":
    cli()
