# Changelog

The newest release is at the top. Each export to this repository uses the
top section as its commit message. Head each section
`## <version> - <YYYY-MM-DD>`, with the date the release reached PyPI (UTC).

## 0.19.1 - 2026-12-18

Fixed:

- A successful response that is not JSON, such as a sign-in page's HTML after
  a redirect, raises `DatalabResponseError` (a `DatalabAPIError`) that names
  the host and content type, instead of a bare JSON parse error. Error
  statuses still raise the error for their status. `datalab login` raises a
  `DatalabAPIError` with the same message for any reply that is not JSON.

## 0.19.0 - 2026-12-14

Added:

- Branching pipelines. `PipelineProcessor` takes `id` and `input`
  (`{"step": "<id>" or "file", "segment": "<name>"}`), so a Step can read any
  earlier Step, or run on the pages of one Segment name a segment Step found.
  `check` is a new Step type that tests what the Step before it hands on.
- `PipelineConfig.outputs` and `PipelineVersion.outputs`: one entry per end
  Step of a branching pipeline, with its Segment route and JSON schema. None
  for a chain of Steps.
- `PipelineExecution.outputs` (a `PipelineExecutionOutput` per end Step, by
  Step id: status, route, reason, pages), `failed_steps`, `skipped_steps`, and
  `PipelineExecutionStepResult.step_id`. All are None for a chain of Steps.
- `validate_pipeline_steps()` checks Steps without saving them: problems,
  outputs, and the Step types that fit each place a Step can be added.
  `get_pipeline_step_types()` lists every Step type with its settings schema.

## 0.18.0 - 2026-12-14

Added:

- Extraction citation and confidence helpers: `result.extracted_data()` and
  `result.extracted_fields()` on `ConversionResult` and `AgentResult`, plus
  matching standalone functions `extracted_data()` and `extracted_fields()`
  (and `ExtractedField`, `Citation`) for pipeline step dicts and raw API
  responses. `extracted_data()` returns clean schema values with Extract-added
  `*_citations` and `*_meta` sidecars removed; `extracted_fields()` pairs every
  extracted leaf with its `<field>_meta` confidence score and resolved citation
  bounding boxes (supporting block-level citations via `output_format="json"` /
  `"chunks"` and phrase-level citations).

## 0.17.1 - 2026-12-08

Deprecated:

- `ExtractOptions.mode` and `datalab extract --mode` are deprecated and
  ignored. Parsing on `/api/v1/extract` is managed automatically (`fast` in the
  US and for `fast`/`turbo`; `accurate` for EU `balanced`/`accurate` on the
  legacy pipeline; or reuses the parse from `checkpoint_id`). Setting
  `ExtractOptions.mode` emits a `DeprecationWarning` and is omitted from the
  request; passing `--mode` to `datalab extract` prints a warning to stderr and
  is ignored. Use a `Convert -> Extract` pipeline or pass a `checkpoint_id` from
  `convert()` to control the parse mode directly.

## 0.17.0 - 2026-12-04

Added:

- `user_agent_suffix` on `DatalabClient` and `AsyncDatalabClient`, for an
  integration built on the SDK, such as `"my-app/1.2.0"`. Requests, including
  signed result downloads, send the User-Agent
  `datalab-python-sdk/<version> <suffix>`. The suffix must be printable
  ASCII on one line.
- `to_dict()` on the processing results (`ConversionResult`, `AgentResult`,
  `RedactResult`, `FormFillingResult`, `CreateDocumentResult`,
  `FormFieldsResult`, `OCRResult`), `FileResult`, `PipelineExecution` and
  the comparison results (open beta; the API may change). It returns a
  JSON-safe dict: nested results become dicts, and NaN or infinite numbers
  become None.
  `to_dict(exclude_base64=True)` leaves out the base64 data (the `images`,
  `output_base64` and `accessible_pdf` fields, and each block's images in
  `json` and `chunks`), for a compact copy to store or pass on.

Fixed:

- When the upload of one file to storage, or its confirmation, fails, the
  SDK tries to delete the file record the upload created, then raises the
  error. If the API does not confirm the delete, the error's
  `undeleted_file_id` is the record's ID: check it and delete it with
  `delete_file()`. When `upload_files()` gets several files and one fails,
  the SDK does not delete: the error's `undeleted_file_id` is the failed
  file's record, and the other files' records stay, including uploads that
  were cancelled; `list_files()` shows them.
  `retryable` is now `True` for a storage upload that lost its connection or
  got HTTP 408, 429 or a 5xx. An upload that did not finish within the
  client's `timeout` is not retryable: raise `timeout`. A failed confirmation
  keeps the API's status code.
- `datalab compare ... --json` prints `null` instead of `NaN`.

## 0.16.0 - 2026-12-03

Added:

- Submit a document request without waiting for it, then check on it
  later. `submit_convert()`, `submit_extract()`, `submit_segment()`,
  `submit_agent()`, `submit_track_changes()`, `submit_create_document()`,
  `submit_fill()`, `submit_form_fields()` and `submit_redact()` take the
  same arguments as the blocking methods, check them the same way, and
  return a `SubmittedRequest` with `request_id`, `check_url` and
  `checkpoint_reused`. They do not poll.
- `check_status()` checks once whether a submitted request has finished
  and returns a `RequestStatus` with `done`, `success`, `error` and
  `progress_percent`; `error` is None for a success. It never returns the
  result: call `get_result()` once `done` is True. It asks the API to leave the result out and reads
  at most about 1 MB of a response. When an API version sends a larger
  finished result anyway, `success` and `error` are None; check
  `result.success` after `get_result()`. Check `success` first, because most
  processing failures finish with `success=False`. It makes one status
  request and does not retry it; an error it raises has `request_id` and
  `check_url`.
- Use these calls when something else waits between checks, such as a
  scheduler or a job queue. They work like `run_pipeline()` and
  `get_pipeline_execution()` do for pipelines. `submit_agent()` is open
  beta and `submit_redact()` is beta, like `run_agent()` and `redact()`.
- `DatalabProcessingError` and `DatalabResponseError`, both subclasses of
  `DatalabAPIError`. The first means the API reported that the request
  failed before it completed, for example an expired on-prem request; the
  second means `check_status()` could not read the status response. From
  `check_status()` both carry the response's HTTP `status_code`, so they
  are not mistaken for connection errors.
- `DatalabError.retryable`: True when making the same call again later may
  succeed and is safe. For `check_status()` and `get_result()`, that is a
  timeout, a dropped connection, HTTP 408 or 429, or a 5xx; the SDK's own
  poll retries use the same rule. For a submission, it is only HTTP 429 or
  503: after any other error the API may have accepted the request, and
  sending it again could charge for it twice. `check_status()` does not
  retry, so check again when its error's `retryable` is True.

Changed:

- When a poll reports `success=False` before the request is complete, the
  processing methods raise `DatalabProcessingError` instead of a plain
  `DatalabAPIError`. Code that catches `DatalabAPIError` still catches it.
- A streamed poll (`stream_response_to`) whose response has no `status`
  raises `DatalabResponseError` with the HTTP status, at once. It raised a
  `DatalabAPIError` with no `status_code`, which the SDK retried as a
  connection error.
- A poll of a request that the team's page quota rejected (HTTP 429)
  raises `DatalabProcessingError` at once. The SDK retried it as a rate
  limit, though the request had already failed.
- Polls no longer retry a transport error that would happen again, such
  as an invalid URL, a redirect to another scheme, or a certificate
  failure. Dropped connections and cut-off bodies are still retried.

## 0.15.0 - 2026-12-01

Removed:

- The workflow methods (`create_workflow`, `get_workflow`, `list_workflows`,
  `delete_workflow`, `execute_workflow`, `get_execution_status`,
  `get_step_types`), their models (`Workflow`, `WorkflowStep`,
  `WorkflowExecution`, `InputConfig`) and the workflow CLI commands,
  including `visualize-workflow`. The API removed the Workflows API, so these
  methods already failed with a 404. Use pipelines.

Deprecated:

- The custom processor management methods (`list_custom_processors`,
  `get_custom_processor_status`, `list_custom_processor_versions`,
  `set_active_processor_version`, `archive_custom_processor`) warn. Their
  `/api/v1/custom_processors` routes are deprecated, and the sunset date
  (October 31, 2026) has passed, so they can stop responding without
  further notice. `run_custom_processor()` and `run_custom_pipeline()`
  already warned. Run processors with `run_agent()` and
  `AgentOptions(processor="cp_XXXXX")`.

Fixed:

- `save_output()` keeps every dot in the name you pass, so
  `save_output("output/v1.2.report")` writes `v1.2.report.md`. Before, it
  wrote `v1.2.md`. A path that ends in an extension `save_output()` writes or
  a document type the API reads, such as `report.md` or `scan.jpg`, still has
  that one extension replaced, as before. The CLI keeps the whole stem of an
  input: `v1.2.report.pdf` saves `v1.2.report.md`, and `report.json.pdf`
  saves `report.json.md` (before, `v1.2.md` and `report.md`).
- `datalab compare get` and `compare run --wait` list each file's ID and
  status. When a file completed, they print the `compare differences`
  command that takes the ID.
- The `file_id` docstrings of `get_file_metadata()`,
  `get_file_download_url()` and `delete_file()` no longer say a hashid works:
  the API takes the integer `file_id`.
- The `custom-pipeline` CLI help and warning give the passed sunset date.

## 0.14.0 - 2026-11-24

Behavior changes:

- The CLI exits with status 1 when any file fails, and `compare run --wait`
  exits with status 1 when the comparison or any of its files fails. Before,
  both exited 0, so scripts and CI couldn't tell. The summary names the
  output directory only when a file was saved, says `No output was saved.`
  when none was, and a run that saves nothing leaves no empty output
  directory.
- The key saved by `datalab login` is only sent to the host it was saved
  for: the same scheme, host and port. A client or CLI command with another
  `base_url`, including `https://datalab.to` for a key saved for
  `https://www.datalab.to`, no longer uses it, and the error names the saved
  host and `datalab login --host`. Before, the client sent the saved key to
  any `base_url`.
- An empty `api_key` (or `--api_key ""`) raises an error instead of being
  sent. An empty or blank `DATALAB_API_KEY` counts as unset, and whitespace
  around a key, such as a newline from a `.env` file, is removed.
- The CLI saves results to `./output/` when `--output_dir` is not given,
  instead of the working directory. Scripts that read results from the
  working directory, such as `./report/report.md` after
  `datalab convert report.pdf`, now find them at `./output/report/report.md`.
  Pass `--output_dir .` to keep the old location. The CLI prints the full
  output path when a run starts and in its summary.
- The CLI's output folders mirror the input directory: `a/report.pdf`
  saves to `<output_dir>/a/report/report.md`. Before, every input saved to
  `<output_dir>/<stem>/`, so `a/report.pdf` and `b/report.pdf` overwrote
  each other. With the same `--output_dir`, a single file keeps its old
  path.

Fixed:

- `import datalab_sdk` no longer raises a `DeprecationWarning` with
  tenacity 9.2 or later, so it works under
  `python -W error::DeprecationWarning`. Retries keep the same backoff.
- An error from the sync `DatalabClient` is no longer chained to
  `RuntimeError: There is no current event loop`. This happened whenever no
  event loop was set: in every script on Python 3.14, and on earlier
  versions in a worker thread or after an earlier `asyncio.run()`.
- The sync `DatalabClient` works under `-W error::DeprecationWarning` on
  Python 3.12 and 3.13. Before, every call failed with "There is no current
  event loop".
- A CLI directory scan skips folders that the CLI saved results to: each
  has a `.datalab-output` file. Before, a second run in the same folder
  processed and billed the first run's HTML and images as new inputs.
  Results saved by 0.13.0 and earlier have no such file, so move or delete
  them before you scan a folder that holds them.
- The CLI checks every output folder before it submits anything. It stops
  when two inputs would save to the same folder (such as `report.pdf` and
  `report.docx` side by side, or names that differ only in case on a file
  system that ignores case), when one input's folder would be inside
  another's (such as `report.pdf` next to a `report/` folder of documents),
  when a folder already exists and is not a CLI output folder, or when a
  folder holds another input's results from an earlier run. The error for
  inputs with the same name suggests `--extensions` to process one type.
- Every `datalab` CLI command uses the key saved by `datalab login`. Before,
  `convert`, `create-document`, `compare` and the other processing commands
  asked for `--api_key` or `DATALAB_API_KEY`. The SDK and the CLI now pick a
  key the same way: `api_key`, then `DATALAB_API_KEY`, then the saved key.

## 0.13.0 - 2026-11-23

New:

- `get_result()` fetches the result of a request that was already
  submitted, without submitting the document again. Pass the check URL, or a
  request ID and its `endpoint`. It returns the same result type as the
  method that submitted the request, and accepts `save_output`,
  `stream_response_to`, `max_polls`, `poll_interval` and `on_progress`.
- An error that a document-processing method or `get_result()` raises after
  the API accepted the request has `request_id` and `check_url`. Before, a
  timeout or failure gave no way to find the running request, which kept
  running and was charged. For `run_pipeline()`, `request_id` holds the
  execution ID; resume with `get_pipeline_execution()`.
- `DatalabPollingTimeoutError`: the polling budget ran out and the request
  is still running. It has the `status` and `progress_percent` of the last
  poll.
- `DatalabTransferTimeoutError`: the request finished, but its result timed
  out while it downloaded.

Both subclass `DatalabTimeoutError`, so existing `except` clauses still
catch them.

Fixed:

- With `stream_response_to`, a signed `result_url` download that timed out
  was retried with the poll, up to 10 polls and 10 downloads, even with
  `max_polls=1`. With the default timeout, that could take about an hour
  before an error. It now raises `DatalabTransferTimeoutError` at once, as
  the call without `stream_response_to` does.

## 0.12.0 - 2026-11-19

New:

- `FileResult`, the result of a call with `stream_response_to`, now has
  `request_id`, `page_count`, `parse_quality_score`, `versions`, `runtime`,
  and `cost_breakdown`. They come from the poll response and are `None` when
  it does not send them; `request_id` falls back to the submit response. For
  a result from a signed `result_url`, the poll response has no `versions`,
  and `runtime` or cost can be unset on an early poll. The saved file can
  contain `versions` and `runtime`.

Fixed:

- With `stream_response_to`, a result from a signed `result_url` (for example
  with `processing_location`) lost the cost, page count and quality score,
  because the download does not contain them. `FileResult` now returns them
  from the poll response. The download is still copied to disk without
  parsing.
- With `stream_response_to`, a connection that dropped while the result
  streamed ended the call without a retry. The SDK now retries the poll as it
  does for other poll errors; it does not submit the document again. An error
  response whose body is cut off or stalls keeps its HTTP status, so a 404
  still fails at once.
- With `stream_response_to`, a timeout while the result streamed surfaced as
  a raw `asyncio.CancelledError`. It now raises `DatalabTimeoutError`. As
  before, it is not retried: `timeout` limits the whole request, so a result
  too large to transfer within it would time out again.
- Without `stream_response_to`, a failed download of a signed `result_url` is
  now retried on a connection error or HTTP 408, 429 or 5xx, and honors
  `Retry-After`. A timeout, or an expired URL (HTTP 403), still fails at once.

## 0.11.0 - 2026-11-18

Comparisons (open beta):

- Evals are now Comparisons. Use `create_comparison()`, `get_comparison()`,
  `list_comparisons()`, `get_comparison_differences()`, and
  `wait_for_comparison()` on both clients. They call the new
  `/api/v1/comparisons` routes. The comparison API may change.
- New models: `Comparison`, `ComparisonVariant`, `ComparisonVariantResult`,
  `ComparisonDocumentResult`, `ComparisonFile`, `ComparisonList`,
  `ComparisonDifference`, `ComparisonDifferences`, and `ComparisonField`.
  `Comparison.comparison_id` replaces `eval_id`, and
  `ComparisonList.comparisons` replaces `evals`.
- New CLI commands: `datalab compare run`, `datalab compare get`,
  `datalab compare list`, and `datalab compare differences`.

Deprecated:

- The 0.10.0 names still work. `create_eval()`, `get_eval()`, `list_evals()`,
  `get_eval_differences()`, and `wait_for_eval()` call the comparison methods
  and raise a `DeprecationWarning`. The `Eval*` model names are aliases of the
  `Comparison*` models. `Comparison.eval_id` and `ComparisonList.evals` are
  read-only aliases. `datalab eval` runs the `datalab compare` commands, prints
  a note, and keeps the 0.10.0 keys in its `--json` output. A future version
  will remove these names.

## 0.10.0 - 2026-11-13

New:

- **Open beta:** Evals on both clients and the CLI. `create_eval()` runs 2 to
  4 variants of a pipeline on the same files or collection and compares them;
  `get_eval()`, `list_evals()`, and `get_eval_differences()` read the status,
  results, and per-document differences; `wait_for_eval()` polls until the
  Eval completes or fails. New models: `Eval`, `EvalVariant`,
  `EvalVariantResult`, `EvalDocumentResult`, `EvalFile`, `EvalDifference`, and
  `EvalDifferences`. New CLI commands: `datalab eval run`, `datalab eval get`,
  `datalab eval list`, and `datalab eval differences`. The Eval API may
  change.

## 0.9.2 - 2026-11-10

New:

- **Open beta:** `ExtractOptions(citation_granularity="phrase")` and the
  `extract --citation_granularity phrase` CLI flag. Each citation then gives
  the exact words of the value in its block, their offset and length, a match
  score, and a box in page pixels when the phrase has its own box. The default
  stays block IDs. The citation format may change.

## 0.9.1 - 2026-11-06

Changed:

- Result polls check every 0.3 seconds for the first 8 seconds of a request,
  then every `poll_interval`. Most single-page results are ready within a few
  seconds, so they arrive sooner. The polling budget is unchanged: the waits
  between polls add up to `max_polls * poll_interval` seconds. A
  `poll_interval` above 1 second turns the fast phase off.

## 0.9.0 - 2026-11-05

New:

- **Open beta:** `redact()` and `get_redaction_presets()` on both clients,
  with `RedactOptions` and `RedactResult`. Results preserve the verification
  verdict and failed checks, including when a completed run returns an
  available PDF with failed verification. Regional signed results use the same
  verified result contract. Use save_output to save the PDF; streaming redaction
  results is not supported. The redaction API may change.
- `upload_files(..., max_concurrency=5)` bounds active uploads, streams
  files from disk, and reuses storage connections within a batch. Results
  retain input order. Uploads respect the configured request timeout.

Fixed:

- `run_pipeline()` and `get_pipeline_execution()` stop polling when an
  execution ends as `needs_review` (its output is ready, but a blocking Check
  failed or it reached its cost limit) and report it to `on_progress` as
  complete. Before, they polled until `max_polls` ran out.
- Synchronous calls propagate an operation's `RuntimeError` without attempting
  to rerun its coroutine. Calling the synchronous client inside an active event
  loop now directs callers to `AsyncDatalabClient`.

## 0.8.0 - 2026-10-30

New:

- Optional `on_progress` callbacks on synchronous and asynchronous document
  processing helpers and pipeline polling. Callbacks receive increasing overall
  percentages from existing polls; async callbacks are also supported. Missing
  percentages are skipped, and 100 is reported only after successful completion
  and any signed-result download. Callback exceptions propagate to the caller.
- Optional `progress_percent` on processing results, streamed `FileResult`,
  pipeline executions and execution steps. Percentages are estimates, may be
  unavailable, and are not an ETA or a replacement for status and success.
- Existing polling intervals and request counts are unchanged.

## 0.7.1 - 2026-10-28

Fixed:

- Device login now identifies requests with the SDK user-agent, matching document
  requests. This prevents the default Python user-agent from being rejected by
  Cloudflare before the device-code API is reached.

## 0.7.0 - 2026-10-28

New:

- `datalab login`: sign in from a terminal or a coding agent with a device
  code. Approve it in the browser, type the emailed 6-digit code, and the SDK
  saves an API key to `~/.config/datalab/config.json` (mode 0600).
  `datalab logout` deletes it.
- The clients use the saved key when no `api_key` is passed and
  `DATALAB_API_KEY` is not set.

## 0.6.0 - 2026-10-27

Breaking changes:

- The SDK requires Python 3.11 or later. Python 3.10 reached end of life in
  October 2026.
- `ExtractOptions.mode` now defaults to `None`. The SDK sends `mode` only when
  you set it, so the API picks the parse mode from `extraction_mode`. To keep
  the old behavior, set `mode="fast"`.
- App-only evaluation controls are no longer accepted by SDK calls.

New:

- **Open beta:** `run_agent()` and the `agent` CLI command run existing
  published processors. Processor design is not included.
- `form_fields()`, `generate_extraction_schemas()` and `delete_result()`,
  each with a sync version on `DatalabClient`.
- Convert options: `merge_cross_page`, `word_bboxes`, `disable_html_prettify`,
  `exact_transcription`, `keep_pageheader_in_output` and
  `keep_pagefooter_in_output`.
- `processing_location` on the extract, segment, custom processor, track
  changes, OCR, fill, document and upload calls.
- `run_pipeline()` sends `checkpoint_id` and `processing_location`.
  `create_pipeline()` accepts `reuse_draft`.
- CLI commands `fill` and `form-fields`, and CLI flags for the new
  convert and extract options.

Fixes:

- API errors keep the message from the API and map HTTP errors to exception
  classes.
- The SDK downloads signed result URLs and keeps result fields that it
  dropped before.
- The User-Agent header and `datalab --version` show the installed version.
- The CLI `--skip_cache` option is a flag. `--format` accepts a
  comma-separated list.

Deprecated:

- The workflow methods, because the API no longer serves workflows. Use
  pipelines.
- `run_custom_processor()`. Use `run_agent()`.

## 0.5.0 - 2026-04-06

- Breaking: `PipelineStep` is renamed `PipelineProcessor`, and
  `CustomPipelineOptions` is renamed `CustomProcessorOptions` (the old name
  still works). Adds the pipelines and custom processors APIs, saved extraction
  schemas (`schema_id`) and `stream_response_to`.

## 0.4.0 - 2026-03-19

- Adds `stream_response_to`, which streams API responses straight to disk.

## 0.3.0 - 2026-02-27

- Breaking: `ConvertOptions` no longer takes `page_schema`,
  `segmentation_schema` or `pipeline_id`, `mode` defaults to `"fast"`, and
  `convert()` calls `/api/v1/convert`. Adds `extract()`, `segment()` and other
  dedicated methods.

## 0.2.3 - 2026-02-20

- Adds `pipeline_id` to the conversion options.

## 0.2.2 - 2026-02-03

- Adds `fence_synthetic_captions`, `extras` and `include_markdown_in_chunks`
  options.

## 0.2.1 - 2026-01-09

- `datalab convert` shows progress and retries failed requests, and polling
  retries are fixed.

## 0.2.0 - 2025-12-16

- Adds form filling, and removes or deprecates some lightly used options.

## 0.1.15 - 2025-12-15

- Supports more spreadsheet types (such as ODS), `keep_spreadsheet_formatting`
  and `add_block_ids`, and more workflow endpoints.

## 0.1.14 - 2025-12-05

- Adds `webhook_url` and `extras`, and unpins dependencies.

## 0.1.13 - 2025-11-03

- Adds file upload.

## 0.1.12 - 2025-10-30

- Improves workflow execution responses.

## 0.1.11 - 2025-10-29

- Adds step types to the CLI.

## 0.1.10 - 2025-10-29

- Fixes URLs and updates an example.

## 0.1.9 - 2025-10-29

- Adds workflows: create and run them, poll for completion and get results.

## 0.1.8 - 2025-09-22

- The CLI can save chunks output.

## 0.1.7 - 2025-09-22

- Adds `--max_polls` and `--poll_interval` to the CLI.

## 0.1.6 - 2025-09-17

- Supports the `mode` option (`fast`, `balanced` or `accurate`) and handles API
  failures and retries better.

## 0.1.5 - 2025-08-21

- Supports `file_url` instead of an uploaded file, and returns
  `extraction_schema_json` for structured extraction.

## 0.1.4 - 2025-07-15

- The CLI saves output into folders.

## 0.1.3 - 2025-07-15

- Fixes internal asyncio calls.

## 0.1.2 - 2025-07-15

- Separate options for conversion and OCR.

## 0.1.1 - 2025-07-14

- Fixes option handling and some OCR errors.

## 0.1.0 - 2025-07-14

- First release.
