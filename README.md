# Datalab SDK

A Python SDK for the [Datalab API](https://www.datalab.to/?utm_source=gh-sdk) - it turns documents into verifiable knowledge your agents act on. Datalab is the team behind [Chandra](https://github.com/datalab-to/chandra), [marker](https://github.com/datalab-to/marker), [surya](https://github.com/datalab-to/surya), and [lift](https://github.com/datalab-to/lift).

See the full documentation at [https://docs.datalab.to](https://docs.datalab.to).

## Installation

```bash
pip install datalab-python-sdk
```

## Quick Start

### Authentication

[Sign up](https://www.datalab.to/auth/sign_up?utm_source=gh-sdk), then get your API key from [https://www.datalab.to/app/keys](https://www.datalab.to/app/keys):

```bash
export DATALAB_API_KEY="your_api_key_here"
```

Or sign in from a terminal, which also works for coding agents:

```bash
datalab login
```

It shows a code and a link. Open the link, sign in or sign up, approve the code, and type the 6-digit code that we email you. The SDK saves the key to `~/.config/datalab/config.json`, readable only by your user. The client and the `datalab` CLI use it when no key is passed and `DATALAB_API_KEY` is not set, and send it only to the host you signed in to. `datalab logout` deletes it.

### Basic Usage

```python
from datalab_sdk import DatalabClient

client = DatalabClient() # use env var from above, or pass api_key="your_api_key_here"

# Convert PDF to markdown
result = client.convert("document.pdf")
print(result.markdown)
```

`AsyncDatalabClient` has the same methods as `DatalabClient`, as coroutines.

## Progress callbacks

With SDK 0.8.0 or later, pass `on_progress` to processing calls:

```python
result = client.convert(
    "document.pdf",
    on_progress=lambda percent: print(f"Processing: {percent}%"),
)
```

The same argument works with `extract`, `segment`, `run_agent`, `track_changes`,
`create_document`, `ocr`, `fill`, and `form_fields`, including `stream_response_to`.
`run_pipeline` and `get_pipeline_execution` also support it; set `max_polls`
above 1 to keep polling a pipeline. Result models expose `progress_percent`
when the API supplies it.

Callbacks receive increasing integer percentages from existing polls, skipping
missing values and duplicates. Percentages may pause or jump and are not an ETA.
A callback receives 100 only after successful completion and any signed-result
download. Check the returned status and success to determine the outcome.
`AsyncDatalabClient` also accepts async callbacks, which it awaits. Keep callbacks
short: they run inline, and their exceptions propagate to your call. Callback
errors stop local polling; they do not cancel the server request. No extra API
requests are made, and polling intervals are unchanged.

## Conversion options

```python
from datalab_sdk import ConvertOptions

options = ConvertOptions(
    mode="balanced",               # lite, fast, balanced, accurate (SDK default: fast)
    output_format="markdown,html", # markdown, html, json, chunks (comma-separated)
    page_range="0-4",
    extras="chart_understanding,table_cell_bboxes",
    merge_cross_page=True,         # merge tables, paragraphs and lists split across pages
    word_bboxes=True,              # per-word bounding boxes in the HTML output
    save_checkpoint=True,          # reuse the parse in extract() or segment()
)
result = client.convert("document.pdf", options=options)
```

Other options include `paginate`, `add_block_ids`, `disable_html_prettify`, `exact_transcription`, `token_efficient_markdown`, `include_markdown_in_chunks`, `disable_image_extraction`, `disable_image_captions`, `fence_synthetic_captions`, `keep_spreadsheet_formatting`, `keep_pageheader_in_output`, `keep_pagefooter_in_output`, `additional_config`, `webhook_url`, `skip_cache` and `processing_location`. The [API reference](https://docs.datalab.to/api-reference/convert-document) describes each option.

## Structured extraction

```python
from datalab_sdk import ExtractOptions

result = client.extract(
    "invoice.pdf",
    options=ExtractOptions(
        page_schema='{"properties": {"total": {"type": "number"}}}',  # or schema_id="sch_..."
        extraction_mode="balanced",  # fast, balanced, accurate
        output_format="json",        # include block boxes for citations
    ),
)

# Clean extracted values (without *_citations / *_meta sidecars)
print(result.extracted_data())

# Every extracted leaf with its confidence score and resolved citation boxes (SDK 0.18.0+)
for field in result.extracted_fields():
    print(field.path, field.value, field.confidence, [c.bbox for c in field.citations])
```

Standalone `extracted_data()` and `extracted_fields()` functions are also exported from `datalab_sdk` for pipeline step dicts and raw API responses.

Parsing on `/extract` is managed automatically (`fast` parsing in the US and for `fast`/`turbo`; `accurate` parsing for EU `balanced`/`accurate` on the legacy pipeline; or reuses the parse from `checkpoint_id`). To control the parse mode directly, use a Convert -> Extract pipeline or pass a `checkpoint_id` from `convert()`.

**Open beta (SDK 0.9.2):** set `citation_granularity="phrase"` in
`ExtractOptions` for matching words, offsets and match scores. A citation includes
a box only when the phrase can be located; some citations keep only block/page
references. Phrase citations cost nothing extra. See the
[phrase citation guide](https://docs.datalab.to/docs/recipes/structured-extraction/api-overview#phrase-level-citations).

## Redaction

**Open beta (SDK 0.9.0):** the redaction API may change.

```python
from datalab_sdk import RedactOptions

result = client.redact(
    "document.pdf",
    options=RedactOptions(preset="personal_information"),
)
# A PDF can be returned even when verification fails. Review these first.
print(result.verdict, result.failing_checks)
if result.success and result.verdict == "PASS" and not result.withheld and result.output_base64:
    result.save_output("redacted.pdf")
```

`get_redaction_presets()` returns the built-in preset IDs and specifications.
Use `redaction_spec` to supply a custom spec. Redaction processes the whole
PDF or image; page subsets are not supported. Completed requests are charged
even if verification fails. `save_output` on `redact()` saves any available
PDF, including one with failed verification. Redaction returns a typed result;
`stream_response_to` is not supported for this helper.

## Other endpoints

| Method | Endpoint |
| --- | --- |
| `run_agent()` | **Beta:** run an existing published processor (`AgentOptions(processor="cp_...")`, or built-in `jats` / `wcag`) |
| `segment()` | Split a document into sections (`SegmentOptions`) |
| `fill()` | Fill a PDF or image form (`FormFillingOptions`) |
| `form_fields()` | Find the fillable fields in a PDF or image |
| `track_changes()` | Read tracked changes and comments from DOCX or PDF |
| `create_document()` | Make a DOCX from markdown with track changes markup |
| `delete_result()` | Result deletion, by `result.request_id` |
| `upload_files()`, `list_files()`, ... | File storage. Pass the returned `datalab://file-...` reference as `file_url` |
| `create_extraction_schema()`, ... | Saved extraction schemas |
| `create_pipeline()`, `run_pipeline()`, ... | [Pipelines](https://docs.datalab.to/docs/welcome/sdk/pipelines) |

`run_custom_processor()` and `ocr()` call deprecated API endpoints. Use `run_agent()` and `convert()` instead.

The published `jats` processor returns JATS XML; `wcag` returns an Accessible PDF.
Inspect `finished`, `verdict` and `verifier_metrics` before using either artifact.
[Fixed processor examples](https://docs.datalab.to/docs/recipes/document-agent/jats-and-accessible-pdf)
show the result fields and version pinning.

Published-agent execution is in open beta; the API may change. Processor design and raw-prompt execution are not included.

## Inputs, polling and errors

- Send a local file with `file_path`, or a URL or a `datalab://file-...` reference with `file_url`. When you set `processing_location`, send the document as `file_url`.
- Processing methods poll until the result is ready. The first 8 seconds poll every 0.3 seconds. Set `max_polls` and `poll_interval` to change the limit (default: 300 polls, 1 second apart). Use `stream_response_to` to write a large result straight to disk. It returns a `FileResult` with the status, `output_path` and, when the poll response sends them, `request_id`, `page_count`, `parse_quality_score`, `versions`, `runtime` and `cost_breakdown`.
- The SDK retries a submission that gets HTTP 429 or 503, and polls or result downloads that get 408, 429, 5xx or a connection error, including one that happens while a result streams. It tries each request at most 10 times, and waits for the `Retry-After` header when the API sends one. `timeout` applies to each request, including the whole download of a result. A finished result that times out while it downloads from a signed `result_url`, or streams with `stream_response_to`, is not retried.
- Timeouts raise `DatalabTimeoutError`. `DatalabPollingTimeoutError` means the polling budget ran out and the request is still running; `DatalabTransferTimeoutError` means the request finished but its result timed out while it downloaded, so raise `timeout` before you fetch it again. An error that a document-processing method raises after the API accepted the request has `request_id` and `check_url`. Pass `check_url` to `get_result()` to fetch the result without submitting the document again. For `run_pipeline()`, `request_id` holds the execution ID for `get_pipeline_execution()`.

  ```python
  from datalab_sdk import DatalabClient, DatalabPollingTimeoutError

  client = DatalabClient()
  try:
      result = client.convert("big.pdf", max_polls=60)
  except DatalabPollingTimeoutError as e:
      result = client.get_result(e.check_url, max_polls=600)
  ```
- To wait somewhere else, for example in a scheduler, submit with `submit_convert()`, `submit_extract()`, `submit_segment()` or another `submit_*` method (SDK 0.16.0+). It returns a `SubmittedRequest` with `request_id` and `check_url` and does not poll. `check_status(check_url)` checks once whether the request has finished, without returning the result, and does not retry. When `done` is True, `get_result(check_url)` downloads the result; check `result.success`.

  ```python
  submitted = client.submit_convert("big.pdf")
  # ... later, from any process
  status = client.check_status(submitted.check_url)
  if status.done:
      result = client.get_result(submitted.check_url)
  ```
- API errors raise `DatalabAPIError` (with `status_code` and `response_data`) or one of its subclasses: `DatalabAuthenticationError` (401, 403), `DatalabPaymentRequiredError` (402), `DatalabNotFoundError` (404), `DatalabRateLimitError` (429) and `DatalabServerError` (5xx). `DatalabProcessingError` means the API reported that the request failed before it completed, and `DatalabResponseError` means `check_status()` could not read the response. Every `DatalabError` has `retryable`, which says whether making the same call again later may succeed and is safe: a submission is retryable only after HTTP 429 or 503, because after other errors the API may already have accepted it. Invalid arguments raise `DatalabValidationError`, which is also a `ValueError`.

With SDK 0.9.0, `upload_files(paths, max_concurrency=5)` streams
files from disk and limits the number of active uploads. Results retain the
input order. Use `AsyncDatalabClient` inside an existing async event loop.

## CLI Usage

The SDK includes a command-line interface:

```bash
# Convert a document or a directory of documents
datalab convert document.pdf --mode balanced --format markdown,html

# Extract with a saved schema
datalab extract invoice.pdf --schema_id sch_XXXXX --extraction_mode fast

# Other commands
datalab agent --help
datalab segment --help
datalab fill --help
datalab form-fields --help
datalab track-changes --help
datalab create-document --help
```

## Community

Join the [Datalab Slack community](https://www.datalab.to/community?utm_source=gh-sdk&utm_medium=readme) to ask questions, share what you're building and hear about new releases.

## Contributing

Issues and bug reports are welcome here. We develop the SDK in a private repository and mirror each release to this one, so we do not merge pull requests here. To suggest a change, open an issue that describes it; you can link a pull request or branch to show it. We port accepted changes and credit you in the changelog. See [CONTRIBUTING.md](https://github.com/datalab-to/sdk/blob/master/CONTRIBUTING.md).

## License

MIT License
