//! Removes row values from warehouse errors before they are logged or returned.

use dbt_adapter_core::AdapterType;

mod bigquery;

/// Returns `err` with the parts of its message that may quote row values removed.
///
/// Call this on every error of a statement execution, before the message reaches
/// telemetry, logs or an [`AdapterError`](crate::errors::AdapterError). Everything
/// but the message is kept.
pub fn redact_row_values(
    adapter_type: AdapterType,
    err: adbc_core::error::Error,
) -> adbc_core::error::Error {
    match adapter_type {
        AdapterType::Bigquery => bigquery::redact_row_values(err),
        _ => err,
    }
}
