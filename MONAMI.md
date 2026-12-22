# Mon Ami dbt engine fork

Base: dbt-labs/dbt main (`cceafabd0`).
Python wheel version: `2.0.11+monami.2`. The engine reports `dbt-oss 2.0.11`.

BigQuery relation discovery now uses the existing target-qualified
`INFORMATION_SCHEMA.TABLES` query directly. The released driver's
`GetObjects(Tables)` enumerates schemas and fetches each table's metadata
serially, although the caller only needs names and types. See upstream
[issue 16318](https://github.com/dbt-labs/dbt/issues/16318).

No model SQL, relation-cache semantics, column discovery, or other adapter
is changed. Missing datasets and permission failures still propagate through
the existing query/error handling. Dataset existence checks are a separate
path and remain unchanged (upstream issue 16297).

BigQuery errors can quote row values (`Bad int64 value: <value>`), and dbt
copies them to the console, `dbt.log`, `run_results.json` and telemetry.
`crates/dbt-adapter-engine/src/redact` removes that text from every failed
BigQuery statement before it is recorded. It keeps messages known to be about
the SQL or schema, and redacts everything it doesn't recognise. The error still
has its type, its position when BigQuery gives one, and the link to the job,
which shows the full message to people with access. When syncing, keep the
`redact_row_values` calls in `adapter_engine.rs` and `run_adhoc.rs`, and check
that a new BigQuery driver version still formats errors as `redact/bigquery.rs`
documents.

Run the manually dispatched **Mon Ami dbt wheels** workflow on the desired
commit. It runs focused Rust tests, builds CPython 3.10+ ABI3 wheels for
macOS ARM64 and Linux x86_64/ARM64, and smoke-tests installation. Release
artifacts must be published under a new immutable version; do not replace
assets referenced by a downstream `uv.lock`.

Upstream closed issue 16318 by bumping the BigQuery ADBC driver to
`0.21.0.dev+dbt0.21.21`, but upstream `list_relations` still calls
`GetObjects(Tables)` first and falls back to `INFORMATION_SCHEMA.TABLES`
only on errors or cross-project misses. When syncing, keep the fork's
direct query and drop upstream's `verify_adbc_listing` /
`list_relations_via_adbc` path.

The wheel crate is `crates/dbt-wheel-oss` (upstream renamed it from
`dbt-sa-python`). Its `pyproject.toml` pins the `+monami.N` version in
place of upstream's dynamic version.

Remove the downstream override once an upstream version passes the same
single-model network benchmark without the per-object metadata sweep.

Local macOS builds may fail with `ld: library 'System' not found`; set
`SDKROOT=$(xcrun --show-sdk-path)`.
